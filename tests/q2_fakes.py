import queue
import threading
import time

from common.protocol import internal


def noop():
    pass


class OutputQueue:

    def __init__(self):
        self.messages = []
        self.threads = []
        self.closed = False

    def send(self, message):
        self.messages.append(message)
        self.threads.append(threading.get_ident())

    def close(self):
        self.closed = True

    def decoded(self, msg_type=None):
        messages = [internal.decode(message) for message in self.messages]
        return [value for kind, value in messages if msg_type is None or kind == msg_type]


class ConsumerQueue:

    def __init__(self):
        self.pending = queue.Queue()
        self.acks = 0
        self.stopped = False

    def run_in_consumer_thread(self, callback):
        self.pending.put(callback)

    def stop_consuming(self):
        self.stopped = True

    def deliver(self, worker, message):
        worker._on_message(message, self.ack, noop)

    def ack(self):
        self.acks += 1

    def pump(self):
        while not self.pending.empty():
            self.pending.get_nowait()()

    def until(self, predicate, timeout=5):
        deadline = time.monotonic() + timeout
        while not predicate():
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise AssertionError("El consumidor no termino a tiempo")
            try:
                callback = self.pending.get(timeout=min(remaining, 0.05))
            except queue.Empty:
                continue
            callback()


class GroupControl(OutputQueue):

    def __init__(self):
        super().__init__()
        self.workers = []

    def send(self, message):
        super().send(message)
        for worker in self.workers:
            worker._on_control_message(message, noop, noop)


def make_filter(case, directory=None, **options):
    import tempfile
    from common.storage import JsonlRecoveryLog
    from filter_biography import FilterBiography
    if directory is None:
        temporary = tempfile.TemporaryDirectory()
        case.addCleanup(temporary.cleanup)
        directory = temporary.name
    input_queue, output, results = ConsumerQueue(), OutputQueue(), OutputQueue()
    worker = FilterBiography(0, lambda: input_queue, lambda: ConsumerQueue(), output, lambda gateway: results,
                             JsonlRecoveryLog(directory), **options)
    worker.recover()
    worker.test_input, worker.test_images, worker.test_results = input_queue, output, results
    return worker


def make_downloader(case, directory=None, fetch=None, output=None, **options):
    import tempfile
    from pathlib import Path
    from common.storage import JsonlRecoveryLog, PayloadStore
    from image_downloader import ImageDownloader
    if directory is None:
        temporary = tempfile.TemporaryDirectory()
        case.addCleanup(temporary.cleanup)
        directory = temporary.name
    output = output if output is not None else OutputQueue()
    input_queue = ConsumerQueue()
    options.setdefault("max_result_bytes", 10000)
    options.setdefault("retry_seconds", 0.001)
    worker = ImageDownloader(0, lambda: input_queue, lambda: ConsumerQueue(), lambda gateway: output,
                             fetch or (lambda url, **kwargs: bytes(range(256))),
                             JsonlRecoveryLog(Path(directory) / "journal"), PayloadStore(Path(directory) / "payloads"),
                             **options)
    worker.recover()
    worker.test_input, worker.test_output = input_queue, output
    return worker


def image_request(client="c1", gateway=0, bio="b0:b", positions=(0,), part=0, url="image"):
    return internal.encode_images(client, gateway, [internal.ImageRequest(f"name-{i}", f"url-{i}", url) for i in positions],
                                  f"{bio}:p{part}", bio_id=bio, job_ids=[f"{bio}:i{i}" for i in positions])


def source_control(client="c1", gateway=0, origin=0, processed=("b0",), bios=("b0:b",), total=1):
    body = internal.encode_eof(client, gateway, f"classifier_{origin}", len(processed), total, len(bios),
                               msg_id=f"classifier_{origin}:eof:bio", processed_ids=list(processed), sent_ids=list(bios))
    kind, value = internal.decode(body)
    return internal.encode_q2_source_control(kind, value)


def drain_filter(worker):
    while worker._send_one():
        pass


def drain_downloader(worker):
    for _ in range(1000):
        if not worker._work_once():
            return
    raise AssertionError("Downloader did not settle")
