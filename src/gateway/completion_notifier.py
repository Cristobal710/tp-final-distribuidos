import logging
import threading
import time
from collections import OrderedDict

from common.protocol import internal, q2


class CompletionNotifier:
    def __init__(self, gateway_id, publishers, retry_seconds=1, *, downloader_exchange="control_image_downloader"):
        self._gateway_id = gateway_id
        self._publishers = publishers
        self._retry_seconds = retry_seconds
        self._downloader_exchange = downloader_exchange
        self._pending = OrderedDict()
        self._versions = 0
        self._retry_at = {}
        self._lock = threading.Lock()
        self._wake = threading.Event()
        self._stopping = threading.Event()
        self._thread = threading.Thread(target=self._run, name="gateway-control")

    def start(self):
        self._thread.start()

    def _put(self, key, message):
        previous = self._pending.get(key)
        if previous is None or previous[1] != message:
            self._versions += 1
            self._pending[key] = self._versions, message
        self._wake.set()

    def submit(self, client_id):
        message = internal.encode_client_done(client_id, self._gateway_id)
        with self._lock:
            for route in self._publishers:
                self._put((client_id, route, "done"), message)

    def submit_reply(self, request, reply):
        q2.status(request)
        route = f"{self._downloader_exchange}.{request['downloader_id']}"
        if request["gateway_id"] != self._gateway_id or route not in self._publishers:
            raise ValueError("Ruta de respuesta Q2 invalida")
        _, value = internal.decode(reply)
        if any(value[key] != request[key] for key in
               ("client_id", "gateway_id", "job_id", "downloader_id", "correlation_id")):
            raise ValueError("Respuesta Q2 no corresponde a la consulta")
        with self._lock:
            self._put((request["client_id"], route, request["correlation_id"]), reply)

    def close(self):
        self._stopping.set()
        self._wake.set()
        if self._thread.ident is not None:
            self._thread.join()

    def _run(self):
        try:
            while not self._stopping.is_set():
                with self._lock:
                    now = time.monotonic()
                    item = next(((key, value) for key, value in self._pending.items()
                                 if self._retry_at.get(key[1], 0) <= now), None)
                    self._wake.clear()
                if item is None:
                    self._wake.wait(min(0.2, max(0.01, self._retry_seconds)))
                    continue
                key, (version, message) = item
                route = key[1]
                try:
                    self._publishers[route].send(message)
                except Exception as error:
                    logging.warning("Cliente %s: control pendiente para %s; se reintentara: %s", key[0], route, error)
                    with self._lock:
                        self._retry_at[route] = time.monotonic() + self._retry_seconds
                        if key in self._pending:
                            self._pending.move_to_end(key)
                    continue
                with self._lock:
                    if self._pending.get(key, (None,))[0] == version:
                        del self._pending[key]
        finally:
            for publisher in self._publishers.values():
                publisher.close()
