import logging
import threading
from dataclasses import dataclass, field

from common.eof import UpstreamTracker
from common.eof.q1_tracker import Q1Tracker
from common.eof.q2_tracker import Q2Tracker
from common.protocol import external, internal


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

# Se encarga de entregar los resultados a los clientes
# Cada cliente tiene una Session abierta, con el socket, un trackeo de que Queries terminaron, etc
# La idea es trackear en un objecto aparte los resultados y su entrega
class Results:

    def __init__(self, open_queue, expected_origins, completion_notifier=None, *, gateway_id=0, downloader_amount=1):
        if set(expected_origins) != {1, 2, 3, 4, 5} or min(expected_origins.values()) < 1:
            raise ValueError("Se necesitan cantidades de origenes para las cinco consultas")
        self._open_queue = open_queue
        self._expected = expected_origins
        self._sessions = {}
        self._completed = set()
        self._failed = set()
        self._gateway_id = gateway_id
        self._downloader_amount = downloader_amount
        self._lock = threading.Lock()
        self._ready = threading.Event()
        self._thread = threading.Thread(target=self._run)
        self._queue = None
        self._stopping = False
        self._error = None
        self.on_failure = None
        self._completion_notifier = completion_notifier

    def start(self):
        if self._completion_notifier is not None:
            self._completion_notifier.start()
        self._thread.start()
        if not self._ready.wait(30):
            raise TimeoutError("No arranco el consumidor de resultados")
        if self._error:
            raise self._error

    def stop(self):
        self._stopping = True
        if self._queue is not None:
            self._queue.stop_consuming()

    def close(self):
        self.stop()
        if self._thread.ident is not None:
            self._thread.join(timeout=10)
        if self._completion_notifier is not None:
            self._completion_notifier.close()

    def register(self, client_id, sock):
        session = _Session(sock, {q: UpstreamTracker(n, check_total=q in (1, 2), check_received=True)
                                  for q, n in self._expected.items()})
        session.trackers[1] = Q1Tracker(self._expected[1])
        session.trackers[2] = Q2Tracker(self._expected[2])
        session.client_id = client_id
        with self._lock:
            if client_id in self._sessions or client_id in self._completed or client_id in self._failed:
                raise ValueError("client_id no puede reutilizarse")
            self._sessions[client_id] = session
        return session

    def unregister(self, client_id):
        with self._lock:
            session = self._sessions.pop(client_id, None)
            if session is not None and session.failed:
                self._failed.add(client_id)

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
                session.failed = True
                session.done.set()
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

    def _on_message(self, message, ack, nack):
        try:
            kind, value = internal.decode(message)
            if kind == internal.MsgType.Q2_STATUS_REQUEST:
                if self._completion_notifier is None:
                    raise external.ProtocolError("Estado Q2 requiere publicador de control")
                reply = self._q2_status(value)
                self._completion_notifier.submit_reply(value, reply)
                ack()
                return
            query = value.get("query")
            if type(query) is not int or query not in self._expected:
                raise external.ProtocolError("El resultado necesita una consulta valida")
            if kind not in (internal.MsgType.RESULTS, internal.MsgType.EOF, internal.MsgType.LATE_EOF, internal.MsgType.Q2_MANIFEST):
                raise external.ProtocolError("Tipo de resultado invalido")
            if kind == internal.MsgType.Q2_MANIFEST and query != 2:
                raise external.ProtocolError("Manifiesto fuera de Q2")
            if query == 2 and value["gateway_id"] != self._gateway_id:
                raise external.ProtocolError("Gateway Q2 incorrecto")
        except external.ProtocolError as error:
            logging.error("Resultado invalido descartado: %s", error)
            ack()
            return
        client_id = value["client_id"]
        with self._lock:
            session = self._sessions.get(client_id)
            completed = client_id in self._completed
        if session is None or completed:
            if not completed:
                logging.warning("Resultado sin sesion activa: %s", client_id)
            ack()
            return
        with session.lock:
            try:
                if session.failed:
                    ack()
                    return
                if query == 2:
                    self._handle_q2(session, kind, value)
                    ack()
                    return
                if kind == internal.MsgType.RESULTS and self._already_delivered(session, query, value):
                    logging.info("Cliente %s: Q%s resultado repetido %s descartado", client_id, query,
                                 value["msg_id"])
                    ack()
                    return
                if query in session.finished_queries and (query != 1 or kind == internal.MsgType.RESULTS):
                    raise external.ProtocolError(f"Q{query} recibio datos despues de terminar")
                tracker = session.trackers[query]
                if kind == internal.MsgType.RESULTS:
                    if query == 1:
                        tracker.add_message(client_id, value.get("msg_id"))
                    external.send_message(session.socket, external.MsgType.RESULTS,
                                          external.serialize({"query": query, "rows": value["rows"]}))
                    if "msg_id" in value:
                        session.delivered_ids.add((query, value["msg_id"]))
                    if query != 1:
                        tracker.add_message(client_id)
                elif kind == internal.MsgType.EOF:
                    tracker.add_eof(value)
                else:
                    tracker.add_late_eof(value)
                if query in session.finished_queries and not tracker.is_complete(client_id):
                    raise external.ProtocolError("Un EOF tardio cambio una Q1 ya terminada")
                if query not in session.finished_queries and tracker.is_complete(client_id):
                    external.send_message(session.socket, external.MsgType.QUERY_DONE,
                                          external.serialize({"query": query}))
                    session.finished_queries.add(query)
                    self._maybe_finish(session)
            except (OSError, ConnectionError, external.ProtocolError) as error:
                session.failed = True
                session.done.set()
                logging.error("Cliente %s: fallo entregando resultados: %s", client_id, error)
                try:
                    external.send_message(session.socket, external.MsgType.ERROR, external.serialize({"message": str(error)}))
                except (OSError, ConnectionError):
                    pass

        ack()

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
            if value["outcome"] == "success":
                external.send_message(session.socket, external.MsgType.RESULTS,
                                      external.serialize({"query": 2, "rows": value["rows"]}))
            tracker.accept_outcome(job_id, value["outcome"])
        if 2 in session.finished_queries and not tracker.is_complete():
            raise external.ProtocolError("Un control cambio una Q2 terminada")
        self._finish_query(session, 2)

    def _finish_query(self, session, query):
        if not session.failed and query not in session.finished_queries and session.trackers[query].is_complete(session.client_id):
            external.send_message(session.socket, external.MsgType.QUERY_DONE, external.serialize({"query": query}))
            session.finished_queries.add(query)
            self._maybe_finish(session)

    def _q2_status(self, value):
        if value["gateway_id"] != self._gateway_id or not 0 <= value["downloader_id"] < self._downloader_amount:
            raise external.ProtocolError("Ruta de consulta Q2 invalida")
        client_id = value["client_id"]
        with self._lock:
            completed = client_id in self._completed
            failed = client_id in self._failed
            session = self._sessions.get(client_id)
        outcome = None
        if completed:
            status = "CLIENT_DONE"
        elif failed:
            status = "FAILED"
        elif session is None:
            status = "UNKNOWN_CLIENT"
        else:
            with session.lock:
                if session.failed:
                    status = "FAILED"
                else:
                    with self._lock:
                        completed = client_id in self._completed
                    if completed:
                        status = "CLIENT_DONE"
                    else:
                        outcome = session.trackers[2].outcome_for(value["job_id"])
                        status = "RESOLVED" if outcome is not None else "MISSING"
        return internal.encode_q2_status_reply(value, status, outcome)

    def _already_delivered(self, session, query, value):
        return "msg_id" in value and (query, value["msg_id"]) in session.delivered_ids

    def _maybe_finish(self, session):
        if not session.failed and session.input_finished and len(session.finished_queries) == 5 and not session.done.is_set():
            external.send_message(session.socket, external.MsgType.ALL_DONE)
            with self._lock:
                self._completed.add(session.client_id)
            if self._completion_notifier is not None:
                self._completion_notifier.submit(session.client_id)
            session.done.set()
