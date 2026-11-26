import json
import os
import threading
from pathlib import Path

from common.protocol import internal
from common.storage import JsonlRecoveryLog, PayloadStore
from common.middleware import MessageMiddlewareQueueRabbitMQ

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
        if marker == None:
            return
        Path(marker).write_text(name)
        threading.Event().wait()

def append_record(self, client_id, record):
    barrier("before_" + record["type"])
    append(self, client_id, record)
    trace("commit", record=record["type"], client=client_id)
    barrier("after_" + record["type"])

def save_payload(self, *args, **kwargs):
    result = save(self, *args, **kwargs)
    trace("payload", reference=result)
    barrier("after_payload")
    return result

def consume_queue(self, on_message_callback, *, can_accept=None):
    def delivery(body, ack, nack):
        def saved_ack():
            ack()
            trace("ack", kind=int(internal.decode(body)[0]))
        on_message_callback(body, saved_ack, nack)
    return consume(self, delivery, can_accept=can_accept)

if os.environ.get("Q2_CRASH_NODE") == "image_downloader":
    from image_cache import ImageCache
    from image_downloader import ImageDownloader
    run_job = ImageDownloader._run_job
    cache_put = ImageCache.put

    def run_image_job(self, client_id, job):
        barrier("before_job")
        return run_job(self, client_id, job)

    def put_cache(self, url, data):
        put_cache(self, url, data)
        barrier("after_cache")

    ImageDownloader._run_job = run_image_job
    ImageCache.put = put_cache

append = JsonlRecoveryLog.append
JsonlRecoveryLog.append = append_record

save = PayloadStore.save
PayloadStore.save = save_payload

consume = MessageMiddlewareQueueRabbitMQ.start_consuming
MessageMiddlewareQueueRabbitMQ.start_consuming = consume_queue
