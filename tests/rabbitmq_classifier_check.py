import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from classifier import Classifier
from common.eof.q1_tracker import Q1Tracker
from common.middleware import MessageMiddlewareExchangeRabbitMQ, MessageMiddlewareQueueRabbitMQ
from common.protocol import internal
from common.storage import JsonlRecoveryLog
from tests.test_classifier import article, gateway_eof


def check_classifier(host, prefix, channel):
    root = Path(__file__).resolve().parent.parent
    exchange = prefix + "-classifier-control"
    data, text, bio, results = [prefix + "-" + name for name in ("input", "text", "bio", "results")]
    result_queue = results + ".0"
    for name in (data, text, bio, result_queue):
        channel.queue_declare(queue=name, durable=True)
    processes = []
    publishers = []
    with tempfile.TemporaryDirectory() as directory, tempfile.TemporaryFile() as output:
        log = JsonlRecoveryLog(directory)
        batch = internal.encode_articles("restart-client", 0, [article(0, "en")], "b0")
        seed = Classifier(0, None, None, {}, None, None, None, log)
        seed.recover()
        seed._on_message(batch, lambda: None, lambda: None)
        client_file = next(Path(directory).glob("*.jsonl"))
        env = dict(os.environ, PYTHONPATH=str(root / "src"), CLASSIFIER_ID="0", CLASSIFIER_AMOUNT="1",
                   RABBITMQ_HOST=host, CLASSIFICATION_QUEUE=data, CONTROL_EXCHANGE=exchange,
                   TEXT_QUEUE=text, BIO_QUEUE=bio, RESULTS_QUEUE_PREFIX=results,
                   PUBLISHER_IDLE_SECONDS="2", HEARTBEAT_PORT="0", DATA_DIR=directory,
                   OUTBOX_MAX_PENDING_BYTES="1024")

        def start():
            process = subprocess.Popen([sys.executable, str(root / "src/nodes/classifier/main.py")],
                                       env=env, stdout=output, stderr=output)
            processes.append(process)
            return process

        def next_result():
            deadline = time.monotonic() + 20
            while time.monotonic() < deadline:
                method, _, body = channel.basic_get(queue=result_queue, auto_ack=True)
                if method:
                    return internal.decode(body)
                if processes[-1].poll() is not None:
                    raise AssertionError("Classifier exited before producing its result")
                time.sleep(0.02)
            raise AssertionError("Classifier did not produce a result")

        try:
            process = start()
            kind, value = next_result()
            assert kind == internal.MsgType.RESULTS and value["msg_id"] == "b0:q1", (kind, value)
            tracker = Q1Tracker(1)
            tracker.add_message("restart-client", value["msg_id"])
            process.kill()
            process.wait(timeout=10)
            publisher = MessageMiddlewareQueueRabbitMQ(host, data)
            publishers.append(publisher)
            publisher.send(batch)  
            publisher.send(gateway_eof("restart-client", 1))
            process = start()
            while True:
                kind, value = next_result()
                if kind == internal.MsgType.RESULTS:
                    tracker.add_message("restart-client", value["msg_id"])
                elif kind == internal.MsgType.EOF:
                    tracker.add_eof(value)
                    break
                else:
                    raise AssertionError((kind, value))
            assert tracker.is_complete("restart-client")
            assert client_file.exists(), "Initial EOF deleted the journal"
            control = MessageMiddlewareExchangeRabbitMQ(host, exchange, [exchange + ".0"])
            publishers.append(control)
            control.send(internal.encode_client_done("restart-client", 0))
            deadline = time.monotonic() + 10
            while client_file.exists() and time.monotonic() < deadline:
                time.sleep(0.02)
            assert not client_file.exists(), "CLIENT_DONE did not clean the drained journal"
            process.terminate()
            assert process.wait(timeout=10) == 0
            assert list(JsonlRecoveryLog(directory).recover()) == [("restart-client", None)]
            print("PASS: classifier main, replay without inputs, SIGKILL/restart, redelivery, EOF and terminal cleanup", flush=True)
        except Exception:
            output.seek(0)
            print(output.read().decode(errors="replace"), flush=True)
            raise
        finally:
            for process in processes:
                if process.poll() is None:
                    process.kill()
                    process.wait(timeout=10)
            for publisher in publishers:
                publisher.close()
            for name in (data, text, bio, result_queue, exchange + ".0"):
                channel.queue_delete(queue=name)
            channel.exchange_delete(exchange=exchange)
