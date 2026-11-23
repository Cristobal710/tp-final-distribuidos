import json
import os
import socket
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pika

from common.middleware import MessageMiddlewareExchangeRabbitMQ, declare_control_queues
from common.protocol import external, internal
from common.publisher import ReconnectingPublisher
from common.storage import JsonlRecoveryLog
from completion_notifier import CompletionNotifier
from results import Results
from tests.q2_fakes import image_request, noop, source_control

ROOT = Path(__file__).resolve().parent.parent


class Scenario:
    def __init__(self, host, connection, node, phase, *, skip=False, mid_http=False):
        self.host, self.connection = host, connection
        self.channel = connection.channel()
        self.channel.confirm_delivery()
        self.prefix = "q2-" + uuid.uuid4().hex
        self.client = self.prefix
        self.temporary = tempfile.TemporaryDirectory()
        self.directory = Path(self.temporary.name)
        self.node, self.phase = node, phase
        self.processes = []
        self.heartbeat_ports = {}
        self.inputs = dict(filter_biography=self.prefix + "-bio", image_downloader=self.prefix + "-images")
        self.exchanges = {group: self.prefix + "-" + group for group in self.inputs}
        self.results_prefix = self.prefix + "-results"
        for queue in (*self.inputs.values(), self.results_prefix + ".0"):
            self.channel.queue_declare(queue=queue, durable=True)
        for exchange in self.exchanges.values():
            declare_control_queues(host, exchange, 1)
        routes = {f"{exchange}.0": ReconnectingPublisher(
            lambda exchange=exchange: MessageMiddlewareExchangeRabbitMQ(host, exchange, [exchange + ".0"]))
            for exchange in self.exchanges.values()}
        self.notifier = CompletionNotifier(0, routes, retry_seconds=0.05,
                                           downloader_exchange=self.exchanges["image_downloader"])
        self.notifier.start()
        self.gateway = Results(lambda: None, {q: 1 for q in range(1, 6)}, self.notifier)
        self.left, self.right = socket.socketpair()
        self.right.settimeout(0.2)
        self.session = self.gateway.register(self.client, self.left)
        self.gateway.finish_input(self.client, 1)
        self.status_calls, self.outcome_bodies, self.frames, self.http_calls = [], [], [], []
        self.reader_stop = threading.Event()
        self.http_entered, self.http_release = threading.Event(), threading.Event()
        self.reader = threading.Thread(target=self.read_frames)
        self.reader.start()
        scenario = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_GET(self):
                scenario.http_calls.append(dict(path=self.path, range=self.headers.get("Range")))
                body = b"original-image-bytes"
                self.send_response(404 if skip else 200)
                self.send_header("Content-Type", "image/png")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                try:
                    if mid_http and len(scenario.http_calls) == 1:
                        self.wfile.write(body[:4])
                        self.wfile.flush()
                        scenario.http_entered.set()
                        scenario.http_release.wait(15)
                        self.wfile.write(body[4:])
                    else:
                        self.wfile.write(body)
                except (OSError, ConnectionError):
                    pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.http_thread = threading.Thread(target=self.server.serve_forever)
        self.http_thread.start()
        self.url = f"http://127.0.0.1:{self.server.server_port}/image"
        self.skip = skip
        self.mid_http = mid_http

    def read_frames(self):
        while not self.reader_stop.is_set():
            try:
                self.frames.append(external.receive_message(self.right))
            except socket.timeout:
                continue
            except (OSError, ConnectionError):
                return

    def start(self, group, crash=False):
        state = self.directory / group
        state.mkdir(exist_ok=True)
        marker = self.directory / "barrier"
        marker.unlink(missing_ok=True)
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as probe:
            probe.bind(("127.0.0.1", 0))
            heartbeat_port = probe.getsockname()[1]
        self.heartbeat_ports[group] = heartbeat_port
        env = dict(os.environ, PYTHONPATH=os.pathsep.join((str(ROOT / "tests/q2_recovery"), str(ROOT / "src"),
                                                          str(ROOT / "src/nodes" / group))),
                   RABBITMQ_HOST=self.host, CONTROL_EXCHANGE=self.exchanges[group],
                   RESULTS_QUEUE_PREFIX=self.results_prefix, DATA_DIR=str(state), HEARTBEAT_PORT=str(heartbeat_port),
                   PUBLISHER_IDLE_SECONDS="2", OUTBOX_MAX_PENDING_BYTES="67108864",
                   BIO_QUEUE=self.inputs["filter_biography"], IMAGES_QUEUE=self.inputs["image_downloader"],
                   FILTER_BIOGRAPHY_ID="0", FILTER_BIOGRAPHY_AMOUNT="1", MAX_BATCH_ROWS="200", MAX_BATCH_BYTES="1048576",
                   IMAGE_DOWNLOADER_ID="0", IMAGE_DOWNLOADER_AMOUNT="1", MAX_RESULT_BYTES="67108864",
                   MAX_PENDING_BATCHES="2", Q2_STATUS_RETRY_SECONDS="0.1", DOWNLOAD_TIMEOUT_SECONDS="2",
                   DOWNLOAD_RETRY_SECONDS="0.01", IMAGE_CACHE_DIR=str(self.directory / "cache"),
                   Q2_CRASH_NODE=group, Q2_CRASH_PHASE=self.phase if crash else "",
                   Q2_CRASH_MARKER=str(marker), Q2_CRASH_TRACE=str(self.directory / (group + ".trace")))
        output = (self.directory / (group + ".log")).open("ab")
        process = subprocess.Popen([sys.executable, str(ROOT / "src/nodes" / group / "main.py")],
                                   env=env, stdout=output, stderr=output)
        output.close()
        self.processes.append(process)
        return process

    def send(self, queue, body):
        self.channel.basic_publish("", queue, body, pika.BasicProperties(delivery_mode=2), mandatory=True)

    def pump(self):
        method, _, body = self.channel.basic_get(self.results_prefix + ".0", auto_ack=False)
        if method is not None:
            kind, value = internal.decode(body)
            if kind == internal.MsgType.Q2_STATUS_REQUEST:
                self.status_calls.append(value)
            elif kind == internal.MsgType.RESULTS:
                self.outcome_bodies.append(body)
            self.gateway._on_message(body, lambda: self.channel.basic_ack(method.delivery_tag), noop)
            assert not self.session.failed, "Gateway rejected recovery output"
        else:
            self.connection.sleep(0.01)

    def wait(self, predicate, timeout=20):
        deadline = time.monotonic() + timeout
        while not predicate():
            self.pump()
            for process in self.processes:
                if process.poll() is not None and process.returncode != -9:
                    raise AssertionError(f"Worker exited: {process.returncode}")
            if time.monotonic() >= deadline:
                raise AssertionError(f"Timed out: {self.node} {self.phase}")

    def trace(self, group):
        path = self.directory / (group + ".trace")
        return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []

    def run(self):
        if self.node == "filter_biography":
            victim = self.start("filter_biography", crash=True)
        else:
            self.start("filter_biography")
            victim = self.start("image_downloader", crash=True)
        self.send(self.inputs["filter_biography"], internal.encode_bios(
            self.client, 0, [internal.Bio("Person", "article", "Biography", self.url)], "b0:b"))
        self.send(self.inputs["filter_biography"], source_control(self.client))
        self.wait(lambda: self.http_entered.is_set() if self.mid_http else (self.directory / "barrier").exists())
        if self.phase == "before_job":
            self.wait(lambda: any(event["event"] == "ack" for event in self.trace("image_downloader")))
        victim.kill()
        assert victim.wait(timeout=5) == -9
        self.http_release.set()
        before_http, before_status = len(self.http_calls), len(self.status_calls)
        self.start(self.node)
        if self.node == "filter_biography":
            self.start("image_downloader")
        self.wait(lambda: 2 in self.session.finished_queries)
        self.wait(lambda: any(event.get("record") == "OUTPUT_CONFIRMED" for event in self.trace("image_downloader")))
        self.wait(lambda: any(kind == external.MsgType.QUERY_DONE for kind, value in self.frames))
        rows = [row for kind, value in self.frames if kind == external.MsgType.RESULTS for row in value["rows"]]
        assert rows == ([] if self.skip else [["Person", "article", list(b"original-image-bytes")]]), rows
        saved_phases = {"after_IMAGE_COMPLETED", "before_OUTPUT_CONFIRMED", "after_OUTPUT_CONFIRMED"}
        if self.node == "image_downloader" and self.phase in saved_phases:
            assert len(self.http_calls) == before_http, "Saved outcome downloaded again"
            assert len(self.status_calls) == before_status, "Saved outcome performed status lookup"
            if self.outcome_bodies:
                assert len(set(self.outcome_bodies)) == 1, "Saved bytes changed"
        elif self.node == "image_downloader" and self.phase != "before_INPUT_ACCEPTED":
            assert len(self.status_calls) > before_status, "Unfinished job did not query gateway"
        assert all(call["range"] is None for call in self.http_calls), self.http_calls
        self.notifier.submit(self.client)
        def cleaned():
            for group in self.inputs:
                directory = self.directory / group
                if group == "image_downloader":
                    directory /= "journal"
                if not (directory / "finished_clients.jsonl").exists():
                    return False
            return True
        self.wait(cleaned)
        for process in self.processes:
            if process.poll() is None:
                process.terminate()
                assert process.wait(timeout=10) == 0
        for group in self.inputs:
            directory = self.directory / group
            if group == "image_downloader":
                directory /= "journal"
            assert list(JsonlRecoveryLog(directory).recover()) == [(self.client, None)]
        print(f"PASS SIGKILL: {self.node} {self.phase}; HTTP={len(self.http_calls)} status={len(self.status_calls)} rows={len(rows)}", flush=True)

    def run_capacity(self):
        self.phase = "before_job"
        victim = self.start("image_downloader", crash=True)
        for index in range(3):
            self.send(self.inputs["image_downloader"], image_request(self.client, bio=f"b{index}:b", url=self.url))
        self.wait(lambda: (self.directory / "barrier").exists())
        self.wait(lambda: sum(event["event"] == "ack" for event in self.trace("image_downloader")) == 2)
        state = self.channel.queue_declare(self.inputs["image_downloader"], passive=True).method
        assert state.message_count == 1 and state.consumer_count == 0, (state.message_count, state.consumer_count)
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as probe:
            probe.settimeout(2)
            probe.sendto(b"PING capacity", ("127.0.0.1", self.heartbeat_ports["image_downloader"]))
            assert probe.recvfrom(1024)[0] == b"PONG capacity ok"
        self.notifier.submit(self.client)
        self.wait(lambda: any(event.get("record") == "CLIENT_DONE" for event in self.trace("image_downloader")))
        assert not self.http_calls
        victim.kill()
        assert victim.wait(timeout=5) == -9
        process = self.start("image_downloader")
        state_path = self.directory / "image_downloader/journal/finished_clients.jsonl"
        self.wait(state_path.exists)
        self.wait(lambda: self.channel.queue_declare(self.inputs["image_downloader"], passive=True).method.message_count == 0)
        process.terminate()
        assert process.wait(timeout=10) == 0
        assert not self.http_calls
        print("PASS capacity: two durable requests, paused subscription, heartbeat/control, CLIENT_DONE replay", flush=True)

    def run_resolution_crash(self):
        self.phase = "after_INPUT_ACCEPTED"
        victim = self.start("image_downloader", crash=True)
        self.send(self.inputs["image_downloader"], image_request(self.client, url=self.url))
        self.wait(lambda: (self.directory / "barrier").exists())
        victim.kill()
        assert victim.wait(timeout=5) == -9
        winning = internal.encode_q2_outcome(self.client, 0, "b0:b:i0", "skip", reason="other_replica")
        self.gateway._on_message(winning, noop, noop)
        self.phase = "before_JOB_RESOLVED"
        victim = self.start("image_downloader", crash=True)
        self.wait(lambda: (self.directory / "barrier").exists())
        assert len(self.status_calls) >= 1 and not self.http_calls
        victim.kill()
        assert victim.wait(timeout=5) == -9
        before = len(self.status_calls)
        process = self.start("image_downloader")
        self.wait(lambda: any(event.get("record") == "JOB_RESOLVED" for event in self.trace("image_downloader")))
        assert len(self.status_calls) > before and not self.http_calls and not self.outcome_bodies
        self.notifier.submit(self.client)
        self.wait((self.directory / "image_downloader/journal/finished_clients.jsonl").exists)
        process.terminate()
        assert process.wait(timeout=10) == 0
        print("PASS SIGKILL: status observed before JOB_RESOLVED; repeated lookup; zero HTTP or outputs", flush=True)

    def close(self):
        self.http_release.set()
        for process in self.processes:
            if process.poll() is None:
                process.kill()
                process.wait(timeout=5)
        self.notifier.close()
        self.reader_stop.set()
        self.left.close()
        self.right.close()
        self.reader.join(3)
        self.server.shutdown()
        self.server.server_close()
        self.http_thread.join(3)
        for queue in (*self.inputs.values(), self.results_prefix + ".0", *(exchange + ".0" for exchange in self.exchanges.values())):
            self.channel.queue_delete(queue)
        for exchange in self.exchanges.values():
            self.channel.exchange_delete(exchange)
        self.channel.close()
        self.temporary.cleanup()


def main():
    host = os.environ["RABBITMQ_TEST_HOST"]
    connection = pika.BlockingConnection(pika.ConnectionParameters(host=host, heartbeat=60))
    cases = [("filter_biography", "after_INPUT_COMMITTED", {}),
             ("filter_biography", "after_OUTPUT_CONFIRMED", {})]
    cases += [("image_downloader", phase, {}) for phase in (
        "before_INPUT_ACCEPTED", "after_INPUT_ACCEPTED", "before_job", "after_cache", "after_payload",
        "after_IMAGE_COMPLETED", "before_OUTPUT_CONFIRMED", "after_OUTPUT_CONFIRMED")]
    cases += [("image_downloader", "mid_http", dict(mid_http=True)),
              ("image_downloader", "after_IMAGE_COMPLETED", dict(skip=True))]
    try:
        for node, phase, options in cases:
            scenario = Scenario(host, connection, node, phase, **options)
            try:
                scenario.run()
            except Exception:
                for path in scenario.directory.glob("*.log"):
                    print(path.name + "\n" + path.read_text(), flush=True)
                raise
            finally:
                scenario.close()
        for method in ("run_capacity", "run_resolution_crash"):
            scenario = Scenario(host, connection, "image_downloader", "")
            try:
                getattr(scenario, method)()
            except Exception:
                for path in scenario.directory.glob("*.log"):
                    print(path.name + "\n" + path.read_text(), flush=True)
                raise
            finally:
                scenario.close()
    finally:
        connection.close()


if __name__ == "__main__":
    main()
