"""Isolated real-RabbitMQ/process recovery checks for the Q2 streaming path."""
import argparse
from collections import Counter
import hashlib
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pika

from common.election import UdpTransport
from common.middleware import declare_control_queues, declare_q2_marker_routes
from common.protocol import cache_protocol, internal, q2_stream
from nodes.image_cache.cache_state import CacheStorage
from monitor import Monitor
from receiver import ResultReceiver
from results import Results
from tests.q2_fakes import image_request, source_control

ROOT = Path(__file__).resolve().parent.parent
BLOCK = (b'q2-streamed-original-image\n' * 3000)[:65536]


def pieces(size):
    while size:
        piece = BLOCK[:min(size, len(BLOCK))]
        yield piece
        size -= len(piece)


def free_port(kind=socket.SOCK_STREAM):
    with socket.socket(socket.AF_INET, kind) as probe:
        probe.bind(('127.0.0.1', 0))
        return probe.getsockname()[1]


def check_marker_partial_rejection(connection):
    """A confirmed body plus an observed END is insufficient for final publication."""
    prefix = 'q2-reject-' + uuid.uuid4().hex
    results_queue, cache_queue, exchange = (prefix + suffix for suffix in ('-results', '-cache', '-markers'))
    routing_key = 'results.0'
    channel = connection.channel()
    declared = []
    try:
        channel.confirm_delivery()
        # Use isolated raw declarations so the queue's test-only overflow
        # arguments do not conflict with production topology declarations.
        channel.exchange_declare(exchange, exchange_type='direct', durable=True)
        channel.queue_declare(results_queue, durable=True,
                              arguments={'x-max-length': 1, 'x-overflow': 'reject-publish'})
        declared.append(results_queue)
        channel.queue_declare(cache_queue, durable=True)
        declared.append(cache_queue)
        for queue_name in declared:
            channel.queue_bind(queue_name, exchange, routing_key)
        descriptor = q2_stream.make_descriptor(prefix, 0, 'b0:b:i0', 0, 'image', 'article',
                                               size=1, sha256=hashlib.sha256(b'x').hexdigest())
        begin = q2_stream.encode_frame('BEGIN', descriptor)
        chunk = q2_stream.encode_frame('CHUNK', descriptor, b'x', 0)
        end = q2_stream.encode_frame('END', descriptor)
        properties = pika.BasicProperties(delivery_mode=2)
        channel.basic_publish('', results_queue, begin, properties, mandatory=True)
        assert channel.basic_get(results_queue, auto_ack=True)[2] == begin
        # BEGIN has been staged by the gateway; the confirmed CHUNK fills its
        # one-message queue. END will be rejected there but accepted by cache.
        channel.basic_publish('', results_queue, chunk, properties, mandatory=True)
        try:
            channel.basic_publish(exchange, routing_key, end, properties, mandatory=True)
        except pika.exceptions.NackError:
            pass
        else:
            raise AssertionError('END was confirmed despite a rejecting result destination')
        delivery, _, copied_end = channel.basic_get(cache_queue, auto_ack=False)
        assert delivery is not None and copied_end == end, 'Cache did not receive its END copy'
        with tempfile.TemporaryDirectory() as directory:
            CacheStorage.initialize(directory)
            storage = CacheStorage(directory)
            assert storage.acquire()
            try:
                state = storage.recover()
                request = cache_protocol.request('SET', 'JOB', prefix, 'b0:b:i0', 0, action='REGISTER',
                                                 job=dict(name='image', article_url='article', image_url='https://image'))
                state.register(request)
                state.observe(q2_stream.decode_frame(copied_end)[1], gateway_ids={0})
                channel.basic_ack(delivery.delivery_tag)
                recovered = storage.recover().status(request)
                assert recovered['publication_state'] == 'BODY_PUBLISHED', recovered
                assert recovered['evidence'] == q2_stream.publication_evidence(descriptor)
            finally:
                storage.release()
        assert channel.basic_get(results_queue, auto_ack=True)[2] == chunk
        assert channel.basic_get(results_queue, auto_ack=True)[0] is None, 'Rejected END reached results'
    finally:
        if channel.is_open:
            for queue_name in declared:
                channel.queue_delete(queue_name)
            channel.exchange_delete(exchange)
            channel.close()


class Scenario:
    def __init__(self, host, connection, label, *, size=131089, jobs=1):
        self.host, self.connection, self.label = host, connection, label
        self.channel = connection.channel()
        self.channel.confirm_delivery()
        self.prefix = 'q2-' + uuid.uuid4().hex
        self.client, self.jobs = self.prefix, jobs
        self.temporary = tempfile.TemporaryDirectory()
        self.directory = Path(self.temporary.name)
        self.volume = self.directory / 'cache'
        CacheStorage.initialize(self.volume)
        self.input_queue, self.cache_queue = self.prefix + '-images', self.prefix + '-cache'
        self.controls, self.marker = self.prefix + '-controls', self.prefix + '-markers'
        self.results_prefix = self.prefix + '-results'
        self.results_queue = self.results_prefix + '.0'
        for queue_name in (self.input_queue, self.cache_queue, self.results_queue):
            self.channel.queue_declare(queue_name, durable=True)
        declare_control_queues(host, self.controls, 1)
        declare_q2_marker_routes(host, [0], exchange_name=self.marker,
                                results_prefix=self.results_prefix, cache_queue=self.cache_queue)
        self.heartbeat_port = free_port(socket.SOCK_DGRAM)
        self.election_port = free_port(socket.SOCK_DGRAM)
        self.transfer_port = free_port()
        self.processes, self.current = [], {}
        self.http_calls, self.observed = [], Counter()
        self.size = size
        digest = hashlib.sha256()
        for piece in pieces(size):
            digest.update(piece)
        self.digest = digest.hexdigest()
        scenario = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_GET(self):
                scenario.http_calls.append(self.path)
                self.send_response(200)
                self.send_header('Content-Type', 'image/png')
                self.send_header('Content-Length', str(scenario.size))
                self.end_headers()
                try:
                    for piece in pieces(scenario.size):
                        self.wfile.write(piece)
                except (OSError, ConnectionError):
                    pass

        self.server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        self.http_thread = threading.Thread(target=self.server.serve_forever)
        self.http_thread.start()
        self.url = f'http://127.0.0.1:{self.server.server_port}/image'
        self.gateway = Results(lambda: None, {query: 1 for query in range(1, 6)},
                               spool_directory=str(self.directory / 'gateway'))
        self.left, self.right = socket.socketpair()
        self.session = self.gateway.register(self.client, self.left)
        self.gateway.finish_input(self.client, 1)
        self.receiver = ResultReceiver(self.right, self.directory / 'client', lambda: None)
        self.receiver.start()
        self.send(self.results_queue, internal.encode_q2_manifest(self.client, 0, 'b0:b', jobs))
        self.send(self.results_queue, source_control(self.client))

    def environment(self, node, phase):
        return dict(os.environ,
                    PYTHONPATH=os.pathsep.join((str(ROOT / 'tests/q2_recovery'), str(ROOT / 'src'),
                                               str(ROOT / 'src/nodes/image_downloader'))),
                    RABBITMQ_HOST=self.host, CONTROL_EXCHANGE=self.controls,
                    RESULTS_QUEUE_PREFIX=self.results_prefix, IMAGES_QUEUE=self.input_queue,
                    Q2_CACHE_REQUEST_QUEUE=self.cache_queue, Q2_RESULT_MARKER_EXCHANGE=self.marker,
                    CACHE_DATA_DIR=str(self.volume), CACHE_REQUIRE_MOUNT='0',
                    IMAGE_CACHE_ID=node.rsplit('_', 1)[-1] if node.startswith('image_cache_') else '0',
                    IMAGE_CACHE_AMOUNT='2', IMAGE_DOWNLOADER_ID='0', IMAGE_DOWNLOADER_AMOUNT='1',
                    DATA_DIR=str(self.directory / 'downloader'), GATEWAY_IDS='0',
                    HEARTBEAT_NAME=node, HEARTBEAT_PORT=str(self.heartbeat_port),
                    CACHE_ELECTION_PORT=str(self.election_port),
                    IMAGE_TRANSFER_PORT=str(self.transfer_port), IMAGE_TRANSFER_IDLE_SECONDS='5',
                    CACHE_RPC_TIMEOUT_SECONDS='1', PING_INTERVAL_SECONDS='0.1',
                    MISSED_PINGS='3', ELECTION_TIMEOUT_SECONDS='0.2',
                    HTTP_CONNECT_TIMEOUT_SECONDS='2', HTTP_READ_IDLE_TIMEOUT_SECONDS='5',
                    CACHE_WATCHDOG_SECONDS='60', DOWNLOAD_INTERVAL_SECONDS='0',
                    PUBLISHER_IDLE_SECONDS='2', IMAGE_CHUNK_BYTES='65536',
                    Q2_TEST_NODE=node, Q2_CRASH_PHASE=phase,
                    Q2_CRASH_MARKER=str(self.directory / (node + '.barrier')),
                    Q2_CRASH_TRACE=str(self.directory / (node + '.trace')))

    def start(self, node, phase=''):
        (self.directory / (node + '.barrier')).unlink(missing_ok=True)
        arguments = ([sys.executable, '-m', 'nodes.image_cache.main'] if node.startswith('image_cache_')
                     else [sys.executable, str(ROOT / 'src/nodes/image_downloader/main.py')])
        with (self.directory / (node + '.log')).open('ab') as output:
            process = subprocess.Popen(arguments, env=self.environment(node, phase), stdout=output, stderr=output)
        self.processes.append(process)
        self.current[node] = process
        return process

    def start_group(self, *, cache_phase='', downloader_phase=''):
        self.start('image_cache_0')
        self.start('image_cache_1', cache_phase)
        self.wait(lambda: self.healthy('image_cache_1'), timeout=20)
        self.start('image_downloader_0', downloader_phase)

    def healthy(self, node):
        address = '127.0.0.' + str(2 + int(node.rsplit('_', 1)[1]))
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as probe:
            probe.settimeout(0.05)
            probe.sendto(f'PING {node}:recovery-check'.encode(), (address, self.heartbeat_port))
            try:
                return probe.recvfrom(1024)[0] == f'PONG {node}:recovery-check ok'.encode()
            except socket.timeout:
                return False

    def send(self, queue_name, body):
        self.channel.basic_publish('', queue_name, body, pika.BasicProperties(delivery_mode=2), mandatory=True)

    def submit(self, position=0):
        self.send(self.input_queue, image_request(self.client, positions=(position,), part=position, url=self.url))

    def pump(self):
        method, _, body = self.channel.basic_get(self.results_queue, auto_ack=False)
        if method is None:
            self.connection.sleep(0.01)
            return
        if q2_stream.is_frame(body):
            kind, descriptor, _, _ = q2_stream.decode_frame(body)
            self.observed[(descriptor['job_id'], kind)] += 1
        self.gateway._on_message(body, lambda: self.channel.basic_ack(method.delivery_tag),
                                 lambda: self.channel.basic_nack(method.delivery_tag, requeue=True))
        assert not self.session.failed, 'Gateway rejected output'
        if self.receiver.error is not None:
            raise self.receiver.error

    def wait(self, predicate, timeout=30):
        deadline = time.monotonic() + timeout
        while not predicate():
            self.pump()
            for process in self.processes:
                if process.poll() not in (None, 0, -signal.SIGKILL):
                    raise AssertionError(f'Worker exited with {process.returncode}: {self.label}')
            if time.monotonic() >= deadline:
                raise TimeoutError(f'{self.label}: condition not reached')

    def trace(self, node):
        path = self.directory / (node + '.trace')
        if not path.exists():
            return []
        lines = path.read_text().splitlines()
        result = []
        for line in lines:
            try:
                result.append(json.loads(line))
            except json.JSONDecodeError:
                pass  # a concurrently appended last line is checked next time
        return result

    def committed(self, record, job='b0:b:i0'):
        return any(item.get('record') == record and item.get('job_id') == job
                   for node in ('image_cache_0', 'image_cache_1', 'image_downloader_0')
                   for item in self.trace(node))

    def published_chunks(self):
        return sum(item.get('event') == 'publish' and item.get('kind') == 'CHUNK'
                   for item in self.trace('image_downloader_0'))

    def kill(self, node):
        process = self.current[node]
        process.kill()
        assert process.wait(timeout=5) == -signal.SIGKILL

    def complete(self, rows=None):
        rows = self.jobs if rows is None else rows
        self.wait(lambda: self.receiver.rows[2] == rows, timeout=180 if self.size > 64 * 1024 * 1024 else 30)
        self.wait(lambda: self.committed('CACHE_PUBLICATION_CONFIRMED', f'b0:b:i{rows - 1}'))
        if rows == self.jobs:
            self.wait(lambda: 2 in self.receiver.finished_queries)
        path = self.directory / 'client/images' / (self.digest + '.png')
        digest = hashlib.sha256()
        with path.open('rb') as source:
            while chunk := source.read(65536):
                digest.update(chunk)
        assert path.stat().st_size == self.size and digest.hexdigest() == self.digest
        assert len(self.http_calls) == 1, ('Unexpected Wikimedia re-fetch', self.http_calls)
        assert not list((self.directory / 'client/images').glob('*.part'))
        return path

    def cache_crash(self, phase):
        self.start_group(cache_phase=phase)
        self.submit()
        self.wait(lambda: (self.directory / 'image_cache_1.barrier').exists())
        self.kill('image_cache_1')
        self.complete()
        assert self.healthy('image_cache_0'), 'Successor did not take ownership'

    def hit_crash(self):
        self.start_group()
        self.submit()
        self.complete(rows=1)
        self.current['image_cache_1'].terminate()
        assert self.current['image_cache_1'].wait(timeout=10) == 0
        self.start('image_cache_1', 'cache_get_stream')
        self.wait(lambda: self.healthy('image_cache_1'))
        self.submit(1)
        self.wait(lambda: (self.directory / 'image_cache_1.barrier').exists())
        self.kill('image_cache_1')
        self.complete()

    def marker_crash(self):
        self.start_group(downloader_phase='before_OUTPUT_PUBLISHED')
        self.submit()
        self.wait(lambda: (self.directory / 'image_downloader_0.barrier').exists()
                  and self.committed('BODY_PUBLISHED'))
        chunks = self.published_chunks()
        assert chunks > 0
        self.kill('image_downloader_0')
        self.start('image_downloader_0')
        self.complete()
        assert self.published_chunks() == chunks, 'Body was resent despite durable marker evidence'
        assert sum(item.get('kind') == 'END' for item in self.trace('image_downloader_0')) == 2

    def stopped_leader(self):
        self.start_group()
        self.submit()
        self.complete(rows=1)
        victim = self.current['image_cache_1']
        victim.send_signal(signal.SIGSTOP)
        contender = CacheStorage(self.volume)
        assert not contender.acquire(), 'SIGSTOP must not release the storage lock'
        self.submit(1)
        restarted = threading.Event()
        transport = UdpTransport(self.heartbeat_port, host='127.0.0.20',
                                 resolve=lambda name: '127.0.0.3')

        def restart(name):
            if victim.poll() is None:
                self.kill('image_cache_1')
                restarted.set()

        monitor = Monitor(0, ['monitor_0'], ['image_cache_1'], transport, restart,
                          ping_interval=0.1, missed_pings=3, grace_seconds=0, election_timeout=0.2)
        thread = threading.Thread(target=monitor.run)
        thread.start()
        try:
            self.wait(restarted.is_set)
            self.complete()
        finally:
            monitor.stop()
            thread.join(3)
            transport.close()

    def close(self):
        for process in self.processes:
            if process.poll() is None:
                process.kill()
                process.wait(timeout=5)
        self.gateway.close()
        self.left.close()
        self.right.close()
        self.receiver.join(5)
        self.server.shutdown()
        self.server.server_close()
        self.http_thread.join(3)
        for queue_name in (self.input_queue, self.cache_queue, self.results_queue, self.controls + '.0'):
            self.channel.queue_delete(queue_name)
        for exchange in (self.controls, self.marker):
            self.channel.exchange_delete(exchange)
        self.channel.close()
        self.temporary.cleanup()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--skip-large', action='store_true')
    parser.add_argument('--marker-only', action='store_true', help='check partial END routing rejection only')
    arguments = parser.parse_args()
    host = os.environ['RABBITMQ_TEST_HOST']
    connection = pika.BlockingConnection(pika.ConnectionParameters(host=host, heartbeat=60,
                                                                    blocked_connection_timeout=30))
    cases = [
        ('cache SET interrupted', {}, lambda scenario: scenario.cache_crash('cache_set_stream')),
        ('cache rename before commit', {}, lambda scenario: scenario.cache_crash('before_BLOB_COMMITTED')),
        ('cache commit before reply', {}, lambda scenario: scenario.cache_crash('after_BLOB_COMMITTED')),
        ('cache HIT interrupted', {'jobs': 2}, lambda scenario: scenario.hit_crash()),
        ('body marker END-only recovery', {}, lambda scenario: scenario.marker_crash()),
        ('SIGSTOP supervisor releases lock', {'jobs': 2}, lambda scenario: scenario.stopped_leader()),
    ]
    if not arguments.skip_large:
        cases.append(('image larger than 64 MiB', {'size': 66 * 1024 * 1024 + 17},
                      lambda scenario: (scenario.start_group(), scenario.submit(), scenario.complete())))
    try:
        check_marker_partial_rejection(connection)
        print('PASS END destination rejected: publisher=NACK cache=BODY_PUBLISHED', flush=True)
        if arguments.marker_only:
            return
        for label, options, run in cases:
            scenario = Scenario(host, connection, label, **options)
            try:
                run(scenario)
                print(f'PASS {label}: HTTP={len(scenario.http_calls)} rows={scenario.receiver.rows[2]}', flush=True)
            except Exception:
                for path in scenario.directory.glob('*.log'):
                    print(path.name + '\n' + path.read_text(), flush=True)
                raise
            finally:
                scenario.close()
    finally:
        connection.close()


if __name__ == '__main__':
    main()
