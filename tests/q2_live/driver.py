import csv
import hashlib
import json
import os
import socket
import sys
import threading
import time
from collections import Counter
from datetime import datetime
from pathlib import Path

import pika

from common.middleware import MessageMiddlewareExchangeRabbitMQ, MessageMiddlewareQueueRabbitMQ, declare_control_queues
from common.protocol import external, internal
from common.protocol.articles import Article
from common.publisher import ReconnectingPublisher
from completion_notifier import CompletionNotifier
from results import Results


def main():
    phase = sys.argv[1]
    output = Path('/test_artifacts') / phase
    output.mkdir(exist_ok=True)
    classifier_amount = int(os.environ['CLASSIFIER_AMOUNT'])
    downloader_amount = int(os.environ['IMAGE_DOWNLOADER_AMOUNT'])
    connection = pika.BlockingConnection(pika.ConnectionParameters(host='rabbitmq', heartbeat=60))
    channel = connection.channel()
    channel.confirm_delivery()
    channel.queue_declare(queue='clasificacion', durable=True)
    exchange = 'control_image_downloader'
    declare_control_queues('rabbitmq', exchange, downloader_amount)
    notifier = CompletionNotifier(0, {
        f'{exchange}.{i}': ReconnectingPublisher(
            lambda i=i: MessageMiddlewareExchangeRabbitMQ('rabbitmq', exchange, [f'{exchange}.{i}']))
        for i in range(downloader_amount)})
    gateway = Results(lambda: MessageMiddlewareQueueRabbitMQ('rabbitmq', 'resultados.0'),
                      {1: classifier_amount, 2: classifier_amount, 3: 1, 4: 1, 5: 1}, notifier,
                      downloader_amount=downloader_amount)
    clients, sockets, threads, completed, failures = {}, [], [], {}, []
    started = time.monotonic()

    def receive(client, sock):
        try:
            while True:
                kind, value = external.receive_message(sock)
                if kind == external.MsgType.RESULTS and value['query'] == 2:
                    for name, url, values in value['rows']:
                        data = bytes(values)
                        digest = hashlib.sha256(data).hexdigest()
                        (output / f'{digest}.bin').write_bytes(data)
                        clients[client]['actual'].append([name, url, digest, len(data)])
                elif kind == external.MsgType.QUERY_DONE and value['query'] == 2:
                    completed[client].set()
                    return
                elif kind == external.MsgType.ERROR:
                    raise AssertionError(value)
        except Exception as error:
            failures.append(str(error))
            completed[client].set()

    try:
        gateway.start()
        for subset in ('client_0', 'client_1'):
            client = f'{phase}_{subset}'
            directory = Path('/repo/datasets') / subset
            rows = json.loads((directory / 'articles.json').read_text())
            articles = []
            for row in rows:
                for key in ('date_created', 'date_modified'):
                    if row[key] is not None:
                        row[key] = datetime.fromisoformat(row[key])
                if row['sections'] is not None:
                    row['sections'] = json.dumps(row['sections'], ensure_ascii=False)
                articles.append(Article(*(row[key] for key in Article._fields)))
            with (directory / 'expected/q2.csv').open(newline='') as file:
                image_rows = list(csv.DictReader(file))
            clients[client] = dict(subset=subset, input_rows=len(articles), actual=[],
                                   expected=[(row['name'], row['url']) for row in image_rows],
                                   image_urls={row['url']: row['image_url'] for row in image_rows})
            left, right = socket.socketpair()
            sockets.extend((left, right))
            gateway.register(client, left)
            completed[client] = threading.Event()
            reader = threading.Thread(target=receive, args=(client, right))
            threads.append(reader)
            reader.start()
            batches = [articles[index:index + 2] for index in range(0, len(articles), 2)]
            gateway.finish_input(client, len(batches))
            for index, batch in enumerate(batches):
                channel.basic_publish('', 'clasificacion', internal.encode_articles(client, 0, batch, f'b{index}'),
                                      pika.BasicProperties(delivery_mode=2), mandatory=True)
            channel.basic_publish('', 'clasificacion', internal.encode_eof(
                client, 0, 'gateway_0', len(batches), len(batches), len(batches), msg_id='gateway_0:eof'),
                pika.BasicProperties(delivery_mode=2), mandatory=True)
        deadline = started + int(os.environ.get('Q2_TEST_TIMEOUT_SECONDS', '900'))
        while not all(event.is_set() for event in completed.values()) and time.monotonic() < deadline:
            connection.sleep(0.1)
        passed = not failures
        for client, state in clients.items():
            expected = Counter(tuple(row) for row in state['expected'])
            actual = Counter(tuple(row[:2]) for row in state['actual'])
            session = gateway._sessions[client]
            with session.lock:
                state['complete'] = 2 in session.finished_queries and not session.failed
            state['missing'] = list((expected - actual).elements())
            state['extra'] = list((actual - expected).elements())
            state['passed'] = state['complete'] and expected == actual
            passed = passed and state['passed']
            (output / f"{state['subset']}-q2.jsonl").write_text(''.join(json.dumps(row, ensure_ascii=False) + '\n'
                                                                    for row in state['actual']))
        report = dict(phase=phase, passed=passed, elapsed_seconds=time.monotonic() - started,
                      clients=clients, failures=failures)
        (output / 'report.json').write_text(json.dumps(report, ensure_ascii=False, indent=2))
        print(json.dumps(report, ensure_ascii=False, indent=2), flush=True)
        return 0 if passed else 1
    finally:
        gateway.close()
        for sock in sockets:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            sock.close()
        for thread in threads:
            thread.join(5)
        connection.close()


if __name__ == '__main__':
    sys.exit(main())
