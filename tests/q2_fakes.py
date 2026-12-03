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

    def resume_consuming(self):
        pass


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


class FakeImageCache:
    """Small in-process cache fake; production durability is tested separately."""
    def __init__(self, store, requester_id=0):
        from common.storage import ImageStore
        self.store = store
        self.blobs = ImageStore(store.directory.parent / "cache-images")
        self.requester_id = requester_id
        self.jobs, self.images = {}, {}
        self.calls = []

    def start(self):
        pass

    def close(self):
        pass

    def deliver(self, body):
        return False

    def get_job(self, client_id, job_id):
        self.calls.append(("GET_JOB", client_id, job_id))
        return dict(self.jobs.get((client_id, job_id), dict(status="JOB", owner_id=None,
                                                         publication_state="UNCONFIRMED")))

    def register(self, client_id, job_id, job):
        key = (client_id, job_id)
        if key not in self.jobs:
            self.jobs[key] = dict(status="JOB", owner_id=self.requester_id,
                                 publication_state="UNCONFIRMED", description=job)
        elif self.jobs[key]["description"] != job:
            raise ValueError("Conflicting registration")
        return dict(self.jobs[key])

    def get_image(self, client_id, job_id, image_url, **kwargs):
        self.calls.append(("GET_IMAGE", client_id, job_id))
        reference = self.images.get(image_url)
        if reference is None:
            return None
        with self.blobs.path(reference).open("rb") as source:
            return self.store.write_chunks(iter(lambda: source.read(65536), b""))

    def set_image(self, client_id, job_id, image_url, reference):
        self.calls.append(("SET_IMAGE", client_id, job_id))
        with self.store.path(reference).open("rb") as source:
            cached = self.blobs.write_chunks(iter(lambda: source.read(65536), b""))
        self.images.setdefault(image_url, cached)
        return dict(status="SET_OK")

    def published(self, client_id, job_id, evidence):
        self.calls.append(("PUBLISHED", client_id, job_id))
        self.jobs[client_id, job_id].update(publication_state="PUBLISHED_TO_GATEWAY_QUEUE", evidence=evidence)
        return dict(status="SET_OK")


def make_downloader(case, directory=None, fetch=None, output=None, **options):
    import tempfile
    from pathlib import Path
    from common.storage import JsonlRecoveryLog, ImageStore
    from image_downloader import ImageDownloader
    if directory is None:
        temporary = tempfile.TemporaryDirectory()
        case.addCleanup(temporary.cleanup)
        directory = temporary.name
    output = output if output is not None else OutputQueue()
    input_queue = ConsumerQueue()
    images = ImageStore(Path(directory) / "images")
    requester_id = options.pop("requester_id", 0)
    cache = options.pop("cache", None) or FakeImageCache(images, requester_id)
    cache.store = images
    options.setdefault("retry_seconds", 0.001)
    options.setdefault("chunk_bytes", 64)

    def fetch_file(url, *, store, **kwargs):
        result = fetch(url, store=store, **kwargs) if fetch is not None else bytes(range(256))
        return store.write_chunks([result]) if isinstance(result, bytes) else result

    worker = ImageDownloader(cache.requester_id, lambda: input_queue, lambda: ConsumerQueue(), lambda gateway: output,
                             fetch_file, JsonlRecoveryLog(Path(directory) / "journal"), images,
                             cache=cache, open_marker_queue=lambda gateway: output, **options)
    worker.recover()
    worker.test_input, worker.test_output, worker.test_cache = input_queue, output, cache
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
