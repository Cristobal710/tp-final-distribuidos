import json
import os
import threading
from pathlib import Path

from common.protocol import internal
from common.storage import JsonlRecoveryLog, PayloadStore


phase = os.environ.get("Q2_CRASH_PHASE")
marker = os.environ.get("Q2_CRASH_MARKER")
trace_path = os.environ.get("Q2_CRASH_TRACE")
trace_lock = threading.Lock()


def trace(event, **fields):
    if trace_path:
        with trace_lock, open(trace_path, "a") as file:
            file.write(json.dumps(dict(event=event, thread=threading.get_ident(), **fields)) + "\n")
            file.flush()
            os.fsync(file.fileno())


def barrier(name):
    if phase == name:
        Path(marker).write_text(name)
        threading.Event().wait()


append = JsonlRecoveryLog.append


def append_record(self, client_id, record):
    barrier("before_" + record["type"])
    append(self, client_id, record)
    trace("commit", record=record["type"], client=client_id)
    barrier("after_" + record["type"])


JsonlRecoveryLog.append = append_record
save = PayloadStore.save


def save_payload(self, *args, **kwargs):
    result = save(self, *args, **kwargs)
    trace("payload", reference=result)
    barrier("after_payload")
    return result


PayloadStore.save = save_payload

if os.environ.get("Q2_CRASH_NODE") == "image_downloader":
    from image_cache import ImageCache
    from image_downloader import ImageDownloader
    run_job = ImageDownloader._run_job
    cache_put = ImageCache.put

    def run_image_job(self, *args):
        barrier("before_job")
        return run_job(self, *args)

    def put_cache(self, *args):
        cache_put(self, *args)
        barrier("after_cache")

    ImageDownloader._run_job = run_image_job
    ImageCache.put = put_cache

from common.middleware import MessageMiddlewareQueueRabbitMQ
consume = MessageMiddlewareQueueRabbitMQ.start_consuming


def consume_queue(self, callback, **kwargs):
    def delivery(body, ack, nack):
        def saved_ack():
            ack()
            trace("ack", kind=int(internal.decode(body)[0]))
        callback(body, saved_ack, nack)
    return consume(self, delivery, **kwargs)


MessageMiddlewareQueueRabbitMQ.start_consuming = consume_queue
