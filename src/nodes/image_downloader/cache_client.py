"""Correlated cache RPCs and the downloader's bounded TCP transfer endpoint."""
import logging
import math
import socket
import threading
import time
from dataclasses import dataclass, field

from common.protocol import cache_protocol, image_stream
from download import DownloadCancelled


class CacheUnavailable(Exception):
    pass


class CacheProtocolError(ValueError):
    pass


@dataclass
class _Request:
    envelope: dict
    source: dict = None
    reply: dict = None
    received: dict = None
    error: Exception = None
    connection: object = None
    connected: bool = False
    finished: bool = False
    finished_at: float = None
    handler_done: threading.Event = field(default_factory=threading.Event)


class CacheClient:
    def __init__(self, requester_id, publisher, store, *, host="0.0.0.0", port=9100,
                 rpc_timeout=5, idle_timeout=30, max_connections=2):
        if requester_id < 0 or max_connections < 1 or any(
                not math.isfinite(value) or value <= 0 for value in (rpc_timeout, idle_timeout)):
            raise ValueError("Configuracion del cliente de cache invalida")
        self.requester_id, self.publisher, self.store = requester_id, publisher, store
        self.rpc_timeout, self.idle_timeout = rpc_timeout, idle_timeout
        self._lock = threading.RLock()
        self._condition = threading.Condition(self._lock)
        self._stopped = threading.Event()
        self._requests = {}
        self._handlers = set()
        self._connections = set()
        self._capacity = threading.BoundedSemaphore(max_connections)
        self._server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._server.bind((host, port))
        self._server.listen(max_connections)
        self.port = self._server.getsockname()[1]
        self._thread = threading.Thread(target=self._accept, name=f"cache-tcp-{requester_id}")

    def start(self):
        self._thread.start()

    def _accept(self):
        while not self._stopped.is_set():
            try:
                connection, _ = self._server.accept()
            except OSError:
                if self._stopped.is_set():
                    return
                raise
            if not self._capacity.acquire(blocking=False):
                connection.close()
                continue
            thread = threading.Thread(target=self._serve, args=(connection,), name="cache-file")
            with self._lock:
                if self._stopped.is_set():
                    connection.close()
                    self._capacity.release()
                    return
                self._connections.add(connection)
                self._handlers.add(thread)
                thread.start()

    def _serve(self, connection):
        slot = None
        temporary = None
        try:
            connection.settimeout(self.idle_timeout)
            header = image_stream.receive_header(connection)
            with self._lock:
                candidate = self._requests.get(header.get("request_id"))
                if candidate is None or candidate.connected or self._stopped.is_set():
                    return
                request = candidate.envelope
                if any(header.get(key) != request[key] for key in
                       ("client_id", "job_id", "requester_id", "request_id")):
                    raise CacheProtocolError("Transferencia para otra solicitud")
                if header.get("direction") != request["method"] or request["resource"] != "IMAGE":
                    raise CacheProtocolError("Direccion de transferencia invalida")
                size, digest = header.get("size"), header.get("sha256")
                if type(size) is not int or size <= 0 or not isinstance(digest, str) or len(digest) != 64:
                    raise CacheProtocolError("Descriptor de imagen invalido")
                if candidate.source is not None and (size != candidate.source["size"] or digest != candidate.source["sha256"]):
                    raise CacheProtocolError("Cambio la imagen solicitada")
                if request.get("sha256") and digest != request["sha256"]:
                    raise CacheProtocolError("Cache devolvio otro contenido")
                # Only the handler that claims this slot may complete or clear
                # it. A duplicate connection must not finish the original one.
                slot = candidate
                slot.connection, slot.connected = connection, True
                self._condition.notify_all()
            if slot.source is not None:
                image_stream.send_header(connection, header)
                image_stream.send_file(connection, self.store.path(slot.source), size, cancelled=self._stopped)
            else:
                self.store.check_space(size)
                temporary = self.store.new_temp()
                image_stream.receive_file(connection, temporary, size, digest, cancelled=self._stopped)
                received = self.store.commit(temporary, expected_size=size, expected_digest=digest)
                temporary = None
                with self._lock:
                    slot.received = received
        except Exception as error:
            if slot is not None:
                with self._lock:
                    slot.error = error
            else:
                logging.warning("Conexion de cache descartada: %s", error)
        finally:
            connection.close()
            if temporary is not None:
                temporary.unlink(missing_ok=True)
            with self._lock:
                if slot is not None:
                    slot.finished = True
                    slot.finished_at = time.monotonic()
                    slot.connection = None
                    slot.handler_done.set()
                    self._condition.notify_all()
                self._connections.discard(connection)
                self._handlers.discard(threading.current_thread())
            self._capacity.release()

    def deliver(self, body):
        reply = cache_protocol.decode(body) if isinstance(body, (bytes, bytearray)) else body
        cache_protocol.validate(reply)
        if reply["type"] != "Q2_CACHE_REPLY":
            raise CacheProtocolError("El control requiere una respuesta de cache")
        with self._lock:
            slot = self._requests.get(reply.get("request_id"))
            if slot is None:
                return False
            if any(reply.get(key) != slot.envelope[key] for key in
                   ("client_id", "job_id", "requester_id", "request_id", "method", "resource")):
                raise CacheProtocolError("Respuesta de cache para otra solicitud")
            if slot.reply is None:
                slot.reply = reply
                self._condition.notify_all()
        return True

    def _call(self, method, resource, client_id, job_id, *, source=None, **fields):
        if self._stopped.is_set():
            raise DownloadCancelled()
        request = cache_protocol.request(method, resource, client_id, job_id, self.requester_id, **fields)
        # Invalid metadata is a protocol failure, not a retryable broker outage.
        body = cache_protocol.encode(request)
        slot = _Request(request, source=source)
        request_id = request["request_id"]
        with self._lock:
            if self._requests:
                raise RuntimeError("Solo se permite una RPC de cache activa por downloader")
            self._requests[request_id] = slot
        try:
            try:
                self.publisher.send(body)
            except Exception as error:
                raise CacheUnavailable(str(error)) from error
            deadline = time.monotonic() + self.rpc_timeout
            with self._condition:
                while not self._stopped.is_set():
                    reply, error = slot.reply, slot.error
                    connected, finished, received = slot.connected, slot.finished, slot.received
                    finished_at = slot.finished_at
                    if error is not None:
                        if isinstance(error, CacheProtocolError):
                            raise error
                        raise CacheUnavailable(str(error)) from error
                    if reply is not None:
                        if reply.get("status") == "BUSY":
                            raise CacheUnavailable(reply.get("reason", reply.get("error", "Cache sin capacidad")))
                        if reply.get("status") == "ERROR":
                            raise CacheProtocolError(reply.get("reason", reply.get("error", "Cache rechazo la solicitud")))
                        if reply.get("status") != "HIT":
                            # A SET's source handler must release its file before the
                            # caller can safely retire the source later in the job.
                            if source is None or not connected or finished:
                                return reply, received
                        elif finished:
                            if received is None or any(reply.get(k) != received[k] for k in ("size", "sha256")):
                                raise CacheProtocolError("HIT y archivo recibido no coinciden")
                            return reply, received
                    # Active sockets enforce read/write-idle timeouts. Do not put a
                    # whole-file deadline on a transfer that is still progressing.
                    # SET still needs the cache's hash/fsync/journal commit after
                    # its source stream finishes. Give that reply its own bounded
                    # wait instead of reusing a deadline from before a large upload.
                    reply_deadline = finished_at + self.idle_timeout if source is not None and finished else deadline
                    if (not connected or finished) and time.monotonic() >= reply_deadline:
                        raise CacheUnavailable("La cache no completo la solicitud")
                    delay = reply_deadline - time.monotonic() if not connected or finished else None
                    self._condition.wait(None if delay is None else max(0, delay))
            raise DownloadCancelled()
        finally:
            with self._lock:
                self._requests.pop(request_id, None)
                connection = slot.connection
            if connection is not None:
                try:
                    connection.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
                connection.close()
                slot.handler_done.wait(self.idle_timeout + 1)

    def get_job(self, client_id, job_id):
        reply = self._call("GET", "JOB", client_id, job_id)[0]
        if reply.get("status") != "JOB":
            raise CacheProtocolError("Respuesta GET JOB invalida")
        return reply

    def register(self, client_id, job_id, job):
        reply = self._call("SET", "JOB", client_id, job_id, action="REGISTER", job=job)[0]
        if reply.get("status") != "JOB":
            raise CacheProtocolError("Respuesta REGISTER invalida")
        return reply

    def get_image(self, client_id, job_id, image_url, *, sha256=None):
        fields = dict(image_url=image_url)
        if sha256 is not None:
            fields["sha256"] = sha256
        reply, received = self._call("GET", "IMAGE", client_id, job_id, **fields)
        if reply.get("status") == "MISS":
            return None
        if reply.get("status") != "HIT":
            raise CacheProtocolError("Respuesta GET IMAGE invalida")
        return received

    def set_image(self, client_id, job_id, image_url, reference):
        reply, _ = self._call("SET", "IMAGE", client_id, job_id, source=reference,
                              image_url=image_url, size=reference["size"], sha256=reference["sha256"])
        if reply.get("status") != "SET_OK":
            raise CacheProtocolError("Respuesta SET IMAGE invalida")
        return reply

    def published(self, client_id, job_id, evidence):
        reply = self._call("SET", "JOB", client_id, job_id,
                           action="PUBLISHED_TO_GATEWAY_QUEUE", evidence=evidence)[0]
        if reply.get("status") != "SET_OK":
            raise CacheProtocolError("Respuesta de publicacion invalida")
        return reply

    def close(self):
        with self._condition:
            self._stopped.set()
            self._condition.notify_all()
            for connection in self._connections:
                try:
                    connection.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
        try:
            self._server.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        self._server.close()
        if self._thread.ident is not None and self._thread is not threading.current_thread():
            self._thread.join()
        with self._lock:
            handlers = list(self._handlers)
        for handler in handlers:
            if handler is not threading.current_thread():
                handler.join()
        # The work loop owns publisher close; Pika connections are thread-affine.
