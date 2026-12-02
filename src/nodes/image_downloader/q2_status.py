import logging
import math
import threading
import uuid

from common.protocol import internal, q2
from download import DownloadCancelled


class GatewayStatus:
    def __init__(self, downloader_id, retry_seconds=5):
        if not math.isfinite(retry_seconds) or retry_seconds <= 0:
            raise ValueError("Espera de estado invalida")
        self._downloader_id = downloader_id
        self._retry_seconds = retry_seconds
        self._boot = uuid.uuid4().hex
        self._sequence = 0
        self._lock = threading.Lock()
        self._waiter = None
        self._stopped = False
        self._cancelled_clients = set()

    def lookup(self, client_id, gateway_id, job_id, publisher):
        with self._lock:
            if self._stopped or client_id in self._cancelled_clients:
                raise DownloadCancelled()
            if self._waiter is not None:
                raise RuntimeError("Ya hay una consulta de estado activa")
            self._sequence += 1
            body = internal.encode_q2_status_request(client_id, gateway_id, job_id, self._downloader_id,
                                                     f"{self._boot}:{self._sequence}")
            _, request = internal.decode(body)
            waiter = dict(request=request, event=threading.Event(), reply=None, cancelled=False)
            self._waiter = waiter
        try:
            while True:
                with self._lock:
                    if waiter["cancelled"]:
                        raise DownloadCancelled()
                    if waiter["reply"] is not None:
                        return waiter["reply"]
                try:
                    publisher.send(body)
                except Exception as error:
                    logging.warning("Consulta de estado Q2 pendiente; se reintentara: %s", error)
                waiter["event"].wait(self._retry_seconds)
        finally:
            with self._lock:
                self._waiter = None

    def deliver(self, value):
        q2.status(value, reply=True)
        with self._lock:
            waiter = self._waiter
            if waiter is None or waiter["cancelled"] or waiter["reply"] is not None:
                return False
            if any(value[key] != waiter["request"][key] for key in
                   ("client_id", "gateway_id", "job_id", "downloader_id", "correlation_id")):
                return False
            waiter["reply"] = value
            waiter["event"].set()
            return True

    def cancel_client(self, client_id):
        with self._lock:
            self._cancelled_clients.add(client_id)
            if self._waiter is not None and self._waiter["request"]["client_id"] == client_id:
                self._waiter["cancelled"] = True
                self._waiter["event"].set()

    def cancel_all(self):
        with self._lock:
            self._stopped = True
            if self._waiter is not None:
                self._waiter["cancelled"] = True
                self._waiter["event"].set()
