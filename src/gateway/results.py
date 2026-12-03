import hashlib
import json
import logging
import socket
import sqlite3
import threading
import time
from dataclasses import dataclass, field

from common.eof import UpstreamTracker
from common.eof.q1_tracker import Q1Tracker
from common.eof.q2_tracker import Q2Tracker
from common.protocol import external, internal, image_stream, q2_stream
from common.wakeup import SocketWakeup
from image_spool import ImageSpool


@dataclass
class _Session:
    socket: object
    trackers: dict
    lock: object = field(default_factory=threading.Lock)
    done: object = field(default_factory=threading.Event)
    finished_queries: set = field(default_factory=set)
    delivered_ids: set = field(default_factory=set)
    input_finished: bool = False
    failed: bool = False
    client_id: str = ""
    wakeup: object = field(default_factory=SocketWakeup)

    def finish(self):
        self.done.set()
        self.wakeup.wake()


class Results:
    """Passively stage system output and forward it on the client's socket."""

    def __init__(self, open_queue, expected_origins, *, gateway_id=0,
                 spool_directory=None, max_image_senders=2):
        if set(expected_origins) != {1, 2, 3, 4, 5} or min(expected_origins.values()) < 1:
            raise ValueError("Se necesitan cantidades de origenes para las cinco consultas")
        if type(max_image_senders) is not int or max_image_senders < 1:
            raise ValueError("Cantidad de emisores invalida")
        self._open_queue = open_queue
        self._expected = expected_origins
        self._sessions = {}
        self._completed = set()
        self._failed = set()
        self._gateway_id = gateway_id
        self._lock = threading.Lock()
        self._ready = threading.Event()
        self._thread = threading.Thread(target=self._run, name="gateway-results")
        self._queue = None
        self._stopping = False
        self._closed = False
        self._error = None
        self.on_failure = None
        self._spool = ImageSpool(spool_directory)
        self._condition = threading.Condition()
        self._busy_clients = set()
        self._active_images = {}
        self._senders = []
        self._max_senders = max_image_senders

    def _start_senders(self):
        with self._condition:
            if not self._senders and not self._stopping:
                self._senders = [threading.Thread(target=self._send_loop, name=f"gateway-output-{i}", daemon=True)
                                 for i in range(self._max_senders)]
                for thread in self._senders:
                    thread.start()

    def start(self):
        self._start_senders()
        self._thread.start()
        if not self._ready.wait(30):
            raise TimeoutError("No arranco el consumidor de resultados")
        if self._error:
            raise self._error

    def stop(self):
        self._stopping = True
        if self._queue is not None:
            self._queue.stop_consuming()
        with self._condition:
            self._condition.notify_all()

    def wake_waiters(self):
        with self._lock:
            for session in self._sessions.values():
                session.wakeup.wake()

    def close(self):
        if self._closed:
            return
        self.stop()
        with self._lock:
            sessions = list(self._sessions.values())
        for session in sessions:
            try:
                session.socket.shutdown(socket.SHUT_RDWR)
            except (AttributeError, OSError):
                pass
        if self._thread.ident is not None:
            self._thread.join(timeout=10)
        for thread in self._senders:
            thread.join()
        for session in sessions:
            session.wakeup.close()
        self._spool.close()
        self._closed = True

    def wait_idle(self, timeout=5):
        """Synchronize delivery in tests, excluding incomplete image streams."""
        deadline = time.monotonic() + timeout
        with self._condition:
            while self._busy_clients or self._spool.pending():
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError("Entrega de resultados pendiente")
                self._condition.wait(remaining)
        if self._error is not None:
            raise self._error

    def register(self, client_id, sock):
        with self._lock:
            if client_id in self._sessions or client_id in self._completed or client_id in self._failed:
                raise ValueError("client_id no puede reutilizarse")
            session = _Session(sock, {q: UpstreamTracker(n, check_total=q in (1, 2), check_received=True)
                                      for q, n in self._expected.items()})
            session.trackers[1] = Q1Tracker(self._expected[1])
            session.trackers[2] = Q2Tracker(self._expected[2])
            session.client_id = client_id
            self._sessions[client_id] = session
        return session

    def unregister(self, client_id):
        with self._lock:
            session = self._sessions.pop(client_id, None)
            if session is not None:
                session.wakeup.close()
                if session.failed:
                    self._failed.add(client_id)
            # Serialize with intake and sender claims. A running sender retains
            # its file until complete(); other partial/queued images cannot be
            # completed once their client has disconnected.
            with self._condition:
                self._spool.discard_client(client_id, self._active_images.get(client_id))
                self._condition.notify_all()

    def finish_input(self, client_id, batches=None):
        with self._lock:
            session = self._sessions[client_id]
        with session.lock:
            try:
                if batches is not None:
                    session.trackers[1].set_total(batches)
                    session.trackers[2].set_total(batches)
                    self._finish_query(session, 2)
                session.input_finished = True
                self._maybe_finish(session)
            except (OSError, ConnectionError, external.ProtocolError):
                self._fail(session)
                raise

    def _run(self):
        try:
            self._queue = self._open_queue()
            self._ready.set()
            if not self._stopping:
                self._queue.start_consuming(self._on_message)
        except Exception as error:
            self._error = error
            self._ready.set()
            logging.exception("Se corto el consumidor de resultados")
            if self.on_failure is not None:
                self.on_failure()
        finally:
            if self._queue is not None:
                self._queue.close()

    def _validate_message(self, message):
        kind, value = internal.decode(message)
        query = value.get("query")
        if type(query) is not int or query not in self._expected:
            raise external.ProtocolError("El resultado necesita una consulta valida")
        if kind not in (internal.MsgType.RESULTS, internal.MsgType.EOF,
                        internal.MsgType.LATE_EOF, internal.MsgType.Q2_MANIFEST):
            raise external.ProtocolError("Tipo de resultado invalido")
        if kind == internal.MsgType.Q2_MANIFEST and query != 2:
            raise external.ProtocolError("Manifiesto fuera de Q2")
        if query == 2:
            if value["gateway_id"] != self._gateway_id:
                raise external.ProtocolError("Gateway Q2 incorrecto")
            if kind == internal.MsgType.RESULTS and value.get("outcome") != "skip":
                raise external.ProtocolError("Q2 requiere el protocolo de imagen por chunks")
        return kind, value

    def _on_message(self, message, ack, nack):
        try:
            frame = q2_stream.is_frame(message)
            if frame:
                kind, value, payload, index = q2_stream.decode_frame(message)
                if value["gateway_id"] != self._gateway_id:
                    raise external.ProtocolError("Gateway Q2 incorrecto")
            else:
                kind, value = self._validate_message(message)
            client_id = value["client_id"]
        except external.ProtocolError as error:
            logging.error("Resultado invalido descartado: %s", error)
            ack()
            return
        try:
            with self._lock:
                session = self._sessions.get(client_id)
                completed = client_id in self._completed
                if session is None or completed or session.failed:
                    ack()
                    return
                if frame:
                    self._spool.add_frame(kind, value, payload, index)
                else:
                    self._spool.add_message(client_id, message)
        except external.ProtocolError as error:
            logging.error("Frame Q2 inconsistente: %s", error)
            self._fail(session)
            ack()
            return
        except (OSError, sqlite3.Error):
            # No ACK: the broker retains the only unstaged copy on disk pressure.
            logging.exception("No se pudo guardar el resultado en disco")
            nack()
            return
        ack()
        self._start_senders()
        with self._condition:
            self._condition.notify_all()

    def _send_loop(self):
        while True:
            with self._condition:
                while not self._stopping:
                    task = self._spool.claim(self._busy_clients)
                    if task is not None:
                        self._busy_clients.add(task[1])
                        if task[2] == "image":
                            self._active_images[task[1]] = task[4]
                        break
                    self._condition.wait()
                else:
                    return
            try:
                self._deliver(task)
                self._spool.complete(task)
            except Exception as error:
                self._error = error
                logging.exception("Fallo procesando el spool de resultados")
                self.stop()
                if self.on_failure is not None:
                    self.on_failure()
            finally:
                with self._condition:
                    self._busy_clients.discard(task[1])
                    self._active_images.pop(task[1], None)
                    self._condition.notify_all()

    def _deliver(self, task):
        _, client_id, task_kind, body, key = task
        with self._lock:
            session = self._sessions.get(client_id)
            completed = client_id in self._completed
        if session is None or completed:
            return
        with session.lock:
            if session.failed:
                return
            try:
                if task_kind == "image":
                    self._deliver_image(session, json.loads(body), key)
                else:
                    kind, value = self._validate_message(body)
                    self._deliver_message(session, kind, value)
            except (OSError, ConnectionError, external.ProtocolError) as error:
                logging.error("Cliente %s: fallo entregando resultados: %s", client_id, error)
                # A Q2 raw body may already have started. Never inject an ERROR
                # frame into it; closing the socket leaves no ambiguous boundary.
                self._fail(session)

    @staticmethod
    def _fail(session):
        session.failed = True
        session.finish()
        try:
            session.socket.shutdown(socket.SHUT_RDWR)
        except (AttributeError, OSError):
            pass

    def _deliver_image(self, session, descriptor, key):
        tracker = session.trackers[2]
        job_id = descriptor["job_id"]
        if tracker.outcome_for(job_id) is not None:
            return
        if 2 in session.finished_queries:
            raise external.ProtocolError("Resultado nuevo despues del fin Q2")
        if descriptor["outcome"] == "success":
            path = self._spool.path(key)
            digest = hashlib.sha256()
            count = 0
            with open(path, "rb") as file:
                while chunk := file.read(image_stream.CHUNK_BYTES):
                    digest.update(chunk)
                    count += len(chunk)
            if count != descriptor["size"] or digest.hexdigest() != descriptor["sha256"]:
                raise external.ProtocolError("Imagen Q2 incompleta o corrupta")
            external.send_message(session.socket, external.MsgType.Q2_IMAGE, external.serialize(descriptor))
            image_stream.send_file(session.socket, path, descriptor["size"], cancelled=lambda: self._stopping)
        tracker.accept_outcome(job_id, descriptor["outcome"])
        self._finish_query(session, 2)

    def _deliver_message(self, session, kind, value):
        query = value["query"]
        if query == 2:
            self._handle_q2(session, kind, value)
            return
        if kind == internal.MsgType.RESULTS and self._already_delivered(session, query, value):
            return
        if query in session.finished_queries and kind == internal.MsgType.RESULTS:
            raise external.ProtocolError(f"Q{query} recibio datos despues de terminar")
        tracker = session.trackers[query]
        if kind == internal.MsgType.RESULTS:
            if query == 1:
                tracker.add_message(session.client_id, value.get("msg_id"))
            external.send_message(session.socket, external.MsgType.RESULTS,
                                  external.serialize({"query": query, "rows": value["rows"]}))
            if "msg_id" in value:
                session.delivered_ids.add((query, value["msg_id"]))
            if query != 1:
                tracker.add_message(session.client_id)
        elif kind == internal.MsgType.EOF:
            tracker.add_eof(value)
        else:
            tracker.add_late_eof(value)
        if query in session.finished_queries and not tracker.is_complete(session.client_id):
            raise external.ProtocolError(f"Un EOF tardio cambio una Q{query} ya terminada")
        self._finish_query(session, query)

    def _handle_q2(self, session, kind, value):
        tracker = session.trackers[2]
        if kind == internal.MsgType.Q2_MANIFEST:
            tracker.add_manifest(value)
        elif kind in (internal.MsgType.EOF, internal.MsgType.LATE_EOF):
            tracker.add_source_control(kind, value)
        else:
            job_id = value["msg_id"][:-3]
            if tracker.outcome_for(job_id) is not None:
                return
            if 2 in session.finished_queries:
                raise external.ProtocolError("Resultado nuevo despues del fin Q2")
            tracker.accept_outcome(job_id, "skip")
        if 2 in session.finished_queries and not tracker.is_complete():
            raise external.ProtocolError("Un control cambio una Q2 terminada")
        self._finish_query(session, 2)

    def _finish_query(self, session, query):
        if not session.failed and query not in session.finished_queries and session.trackers[query].is_complete(session.client_id):
            external.send_message(session.socket, external.MsgType.QUERY_DONE, external.serialize({"query": query}))
            session.finished_queries.add(query)
            self._maybe_finish(session)

    def _already_delivered(self, session, query, value):
        return "msg_id" in value and (query, value["msg_id"]) in session.delivered_ids

    def _maybe_finish(self, session):
        if not session.failed and session.input_finished and len(session.finished_queries) == 5 and not session.done.is_set():
            external.send_message(session.socket, external.MsgType.ALL_DONE)
            with self._lock:
                self._completed.add(session.client_id)
            session.finish()
