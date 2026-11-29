"""Production main.py recovery against a real broker; run with run_text_processor_check."""
import os
import signal
import subprocess
import sys
import tempfile
import time
import uuid
from pathlib import Path

import pika

from common.eof.id_tracker import IdTracker
from common.protocol import internal
from common.storage import JsonlRecoveryLog

# Hooks live only in this test process, not in the worker implementation.
WORKER = r'''
import os
import signal
from pathlib import Path
from text_processor import TextProcessor
from common.protocol import internal
from common.publisher.output_queue import OutputQueue

def crash():
    Path(os.environ["CRASH_MARKER"]).touch()
    os.kill(os.getpid(), signal.SIGKILL)

if os.environ.get("CRASH_STAGE") == "ack":
    receive = TextProcessor._receive
    def injected(self, source, message, ack):
        kind, value = internal.decode(message)
        receive(self, source, message, crash if source == "data" and kind == internal.MsgType.TEXTS else ack)
    TextProcessor._receive = injected
elif os.environ.get("CRASH_STAGE") == "confirm":
    confirm = OutputQueue.confirm
    def injected(self, client_id, message_id, destination):
        if message_id.startswith("b0:t:w"):
            crash()
        return confirm(self, client_id, message_id, destination)
    OutputQueue.confirm = injected

import main
raise SystemExit(main.main())
'''


def wait_for(predicate, processes, log, description, timeout=30):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        if any(process.poll() is not None for process in processes):
            log.seek(0)
            raise AssertionError(f"Worker exited during {description}: {log.read().decode(errors='replace')}")
        time.sleep(0.02)
    log.seek(0)
    raise AssertionError(f"Timed out during {description}: {log.read().decode(errors='replace')}")


def check(host, stage):
    root = Path(__file__).resolve().parent.parent
    replicas = 2 if stage == "ack" else 1
    prefix = "text-recovery-" + uuid.uuid4().hex
    data, exchange = prefix + "-data", prefix + "-control"
    destinations = [prefix + "-words.0", prefix + "-average.0", prefix + "-comparison.0"]
    processes = []
    connection = pika.BlockingConnection(pika.ConnectionParameters(host=host))
    channel = connection.channel()
    for name in (data, *destinations):
        channel.queue_declare(queue=name, durable=True)
    trackers = {name: IdTracker({f"text_processor_{i}" for i in range(replicas)}, source="text_processor")
                for name in destinations}
    bodies = {name: {} for name in destinations}
    deliveries = {name: [] for name in destinations}
    with tempfile.TemporaryDirectory() as directory, tempfile.TemporaryFile() as log:
        marker = Path(directory) / "crashed"
        env = dict(os.environ, PYTHONPATH=os.pathsep.join([str(root / "src"), str(root / "src/nodes/text_processor")]),
                   RABBITMQ_HOST=host, TEXT_PROCESSOR_AMOUNT=str(replicas), CLASSIFIER_AMOUNT="1",
                   WORD_COUNTER_AMOUNT="1", AVERAGE_AMOUNT="1", COMPARATOR_AMOUNT="1", TEXT_QUEUE=data,
                   CONTROL_EXCHANGE=exchange, WORDS_QUEUE_PREFIX=prefix + "-words",
                   AVERAGE_QUEUE_PREFIX=prefix + "-average", COMPARISON_QUEUE_PREFIX=prefix + "-comparison",
                   MAX_BATCH_ROWS="100", MAX_BATCH_BYTES="10000", OUTBOX_MAX_PENDING_BYTES="1024",
                   HEARTBEAT_PORT="0", CRASH_MARKER=str(marker))

        def start(index, crash_stage=""):
            worker_env = dict(env, TEXT_PROCESSOR_ID=str(index), DATA_DIR=str(Path(directory) / f"tp{index}"),
                              CRASH_STAGE=crash_stage)
            process = subprocess.Popen([sys.executable, "-c", WORKER], cwd=root / "src/nodes/text_processor",
                                       env=worker_env, stdout=log, stderr=log)
            processes.append(process)
            return process

        def publish(message):
            channel.basic_publish(exchange="", routing_key=data, body=message,
                                  properties=pika.BasicProperties(delivery_mode=2))

        def collect():
            for name in destinations:
                while True:
                    method, _, body = channel.basic_get(queue=name, auto_ack=True)
                    if method is None:
                        break
                    kind, value = internal.decode(body)
                    msg_id = value["msg_id"]
                    deliveries[name].append(msg_id)
                    if msg_id in bodies[name]:
                        assert bodies[name][msg_id] == body, (name, msg_id, "payload changed")
                    bodies[name][msg_id] = body
                    if kind == internal.MsgType.EOF:
                        trackers[name].add_eof(value)
                    elif kind == internal.MsgType.LATE_EOF:
                        trackers[name].add_late_eof(value)
                    else:
                        trackers[name].add_message("live", msg_id)
            return all(tracker.is_complete("live") for tracker in trackers.values())

        try:
            batch = internal.encode_texts("live", 0, [
                internal.Text("old", "The sun moon", True, "en"),
                internal.Text("new", "sun moon star", False, "fr"),
            ], "b0:t")
            publish(batch)
            publish(internal.encode_eof("live", 0, "classifier_0", 1, 1, 1,
                                       msg_id="classifier_0:eof:texto", processed_ids=["b0"], sent_ids=["b0:t"]))
            first = start(0, stage)
            wait_for(marker.exists, [], log, f"crash before {stage}")
            assert first.wait(timeout=10) == -signal.SIGKILL
            active = []
            if replicas == 2:
                peer = start(1)
                active.append(peer)
                # The peer must commit the redelivery before the original restarts.
                def peer_committed():
                    collect()
                    return all(any(msg_id.startswith("text_processor_1:eof:") for msg_id in messages)
                               for messages in bodies.values())
                wait_for(peer_committed, active, log, "cross-replica redelivery")
            active.append(start(0))
            wait_for(collect, active, log, "recovered data and all EOFs")
            for name in destinations:
                assert trackers[name].received("live") == 1, (name, bodies[name])
            assert deliveries[destinations[0]].count("b0:t:w0.0") == 2, deliveries
            # All committed outputs have reached their destinations before shutdown.
            for process in active:
                process.terminate()
            for process in active:
                assert process.wait(timeout=10) == 0
            for index in range(replicas):
                journal = list(JsonlRecoveryLog(Path(directory) / f"tp{index}").recover())
                assert journal and all(record is not None for _, record in journal), "EOF retired recovery state"
            print(f"PASS: SIGKILL before {stage}, replay, identical payloads, ID completion" +
                  (", redelivery to another replica and offline durable controls" if replicas == 2 else " without new input"),
                  flush=True)
        finally:
            for process in processes:
                if process.poll() is None:
                    process.kill()
                    process.wait(timeout=10)
            for name in (data, *destinations, *(f"{exchange}.{i}" for i in range(replicas))):
                channel.queue_delete(queue=name)
            channel.exchange_delete(exchange=exchange)
            connection.close()


if __name__ == "__main__":
    broker = os.environ["RABBITMQ_TEST_HOST"]
    check(broker, "ack")
    check(broker, "confirm")
