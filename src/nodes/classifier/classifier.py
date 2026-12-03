import logging
import threading
from dataclasses import dataclass, field

from common.client_control.cleanup import ClientCleanup
from common.publisher.output_queue import OutputQueue

from common.protocol import external, internal

START_OF_2021 = 1609459200000
Q1 = 1
Q1_LANGUAGE = "en"
TEXT = "texto"
BIO = "bio"
RESULTS = "resultados"
STOP_POLL_SECONDS = 1


# Dice si el articulo se escribio hasta 2020, o None si no tiene fecha de creacion.
def until_2020(article):
    if article.date_created is None:
        return None
    return article.date_created < START_OF_2021


# Devuelve el idioma del articulo, o None si no lo tiene.
def language_of(article):
    return (article.in_language or {}).get("identifier")


# Devuelve la url de la imagen del articulo, o None si no tiene.
def image_url_of(article):
    return (article.image or {}).get("content_url")


# Arma las filas de texto, bio y Q1 de un batch, salteando los datos vacios que cada consulta necesita.
def classify(article_list):
    texts, bios, q1_results = [], [], []
    for article in article_list:
        period = until_2020(article)
        language = language_of(article)
        if article.abstract is not None:
            texts.append(internal.Text(article.url, article.abstract, period, language))
        if not period:
            continue
        image_url = image_url_of(article)
        if article.sections is not None and image_url is not None:
            bios.append(internal.Bio(article.name, article.url, article.sections, image_url))
        if language == Q1_LANGUAGE and article.date_modified is not None:
            q1_results.append(internal.Q1Result(article.url, article.date_modified))
    return texts, bios, q1_results


@dataclass
class _ClientState:
    gateway_id: int
    seen: set = field(default_factory=set)
    batches: set = field(default_factory=set)
    sent: dict = field(default_factory=lambda: {TEXT: set(), BIO: set(), RESULTS: set()})
    eof_prepared: bool = False
    closing: bool = False


class Classifier(ClientCleanup):

    def __init__(self, classifier_id, open_classification_queue, open_control_input, control_outputs,
                 text_queue, bio_queue, open_results_queue, recovery_log, *,
                 max_pending_bytes=64 * 1024 * 1024, recovered=None, retry_seconds=1):
        if max_pending_bytes < 1:
            raise ValueError("max_pending_bytes debe ser positivo")
        self._classifier_id = classifier_id
        self._origin = f"classifier_{classifier_id}"
        self._open_classification_queue = open_classification_queue
        self._open_control_input = open_control_input
        self._classification_queue = None
        self._control_input = None
        self._control_outputs = control_outputs
        self._text_queue = text_queue
        self._bio_queue = bio_queue
        self._open_results_queue = open_results_queue
        self._results_queues = {}
        self._log = recovery_log
        self._outbox = OutputQueue(recovery_log)
        self._clients = {}
        self._finished = set()
        self._max_pending_bytes = max_pending_bytes
        self._recovered = recovered
        self._retry_seconds = retry_seconds
        self._lock = threading.RLock()
        self._wake = threading.Condition(self._lock)
        self._stopping = threading.Event()
        self._deferred = {}
        self._error = None
        self._control_thread = threading.Thread(target=self._consume_control, name="classifier-control")
        self._sender_thread = threading.Thread(target=self._send_outputs, name="classifier-outbox")

    def recover(self):
        with self._lock:
            self._clients.clear()
            self._finished.clear()
            self._outbox = OutputQueue(self._log)
            for client_id, record in self._log.recover():
                if record is None:
                    self._finished.add(client_id)
                else:
                    self._apply(client_id, record)
            for client_id in list(self._clients):
                self._finish_if_drained(client_id)
        if self._recovered:
            self._recovered()

    def run(self):
        self.recover()
        logging.info("Clasificador %s recuperado, consumiendo clasificacion", self._classifier_id)
        self._sender_thread.start()
        self._control_thread.start()
        try:
            self._classification_queue = self._open_classification_queue()
            if not self._stopping.is_set():
                self._classification_queue.start_consuming(self._on_message)
        finally:
            self.stop()
            while self._control_thread.is_alive():
                self._stop_consumer(self._control_input)
                self._control_thread.join(timeout=STOP_POLL_SECONDS)
            self._sender_thread.join()
            if self._classification_queue is not None:
                self._classification_queue.close()
        if self._error:
            raise self._error

    def stop(self):
        with self._wake:
            self._stopping.set()
            self._wake.notify_all()
        self._stop_consumer(self._classification_queue)

    @staticmethod
    def _stop_consumer(queue):
        if queue is not None:
            try:
                queue.stop_consuming()
            except Exception:
                logging.exception("No se pudo detener un consumidor desconectado")

    def close(self):
        self.stop()

    def _drop_extra(self, client_id, state):
        self._resume_inputs()

    def client_done(self, client_id, message, done):
        self._receive("control", message, done, lambda: None)

    def _fail(self, error):
        logging.error("Clasificador detenido para recuperar: %s", error)
        self._error = error
        self.stop()

    def _consume_control(self):
        try:
            self._control_input = self._open_control_input()
            if not self._stopping.is_set():
                self._control_input.start_consuming(self._on_control_message)
        except Exception as error:
            self._fail(error)
        finally:
            if self._control_input is not None:
                self._control_input.close()

    def _on_control_message(self, message, ack, nack):
        self._receive("control", message, ack, nack)

    def _on_message(self, message, ack, nack):
        self._receive("data", message, ack, nack)

    def _receive(self, source, message, ack, nack):
        try:
            kind, value = internal.decode(message)
            allowed = ((internal.MsgType.EOF, internal.MsgType.CLIENT_DONE) if source == "control"
                       else (internal.MsgType.ARTICLES, internal.MsgType.EOF))
            if kind not in allowed or not value.get("msg_id"):
                raise external.ProtocolError("La entrada del clasificador requiere tipo valido y msg_id")
        except external.ProtocolError as error:
            logging.error("Mensaje invalido descartado: %s", error)
            ack()
            return
        try:
            with self._lock:
                if self._stopping.is_set():
                    return
                client_id = value["client_id"]
                state = self._clients.get(client_id)
                key = (source, value["msg_id"])
                if (client_id in self._finished or state and (state.closing or key in state.seen)):
                    ack()
                    return
                if (self._outbox.pending_bytes >= self._max_pending_bytes
                        and kind != internal.MsgType.CLIENT_DONE):
                    self._deferred[source] = (message, ack, nack)
                    return
                record = self._prepare(source, kind, value, message)
                self._log.append(client_id, record)
                self._apply(client_id, record)
                logging.info("Cliente %s: entrada %s/%s registrada en el journal", client_id, source, value["msg_id"])
                ack()
                self._finish_if_drained(client_id)
                self._wake.notify_all()
        except Exception as error:
            self._fail(error)
            raise

    @staticmethod
    def _output(destination, message):
        value = external.deserialize(message)
        return {"destination": destination, "msg_id": value["msg_id"], "body": message.decode("utf-8")}

    def _prepare(self, source, kind, value, message):
        client_id, gateway_id, msg_id = value["client_id"], value["gateway_id"], value["msg_id"]
        state = self._clients.get(client_id) or _ClientState(gateway_id)
        if state.gateway_id != gateway_id:
            raise ValueError("Cambio el gateway del cliente")
        delta, outputs = {}, []
        if kind == internal.MsgType.ARTICLES:
            texts, bios, results = classify(value["articles"])
            sent = {TEXT: [], BIO: [], RESULTS: []}
            for destination, rows, suffix, encode in (
                    (TEXT, texts, "t", internal.encode_texts),
                    (BIO, bios, "b", internal.encode_bios),
                    (RESULTS, results, "q1", lambda c, g, r, m: internal.encode_results(c, g, Q1, r, m))):
                if rows:
                    output_id = f"{msg_id}:{suffix}"
                    route = f"{RESULTS}.{gateway_id}" if destination == RESULTS else destination
                    outputs.append(self._output(route, encode(client_id, gateway_id, rows, output_id)))
                    sent[destination].append(output_id)
            delta = {"batch_id": msg_id, "sent": sent}
            if state.eof_prepared:
                outputs.extend(self._eofs(client_id, gateway_id, [msg_id], sent, late=msg_id))
        elif kind == internal.MsgType.EOF and source == "data":
            outputs = [self._output(route, message) for route in self._control_outputs]
        elif kind == internal.MsgType.EOF:
            if not state.eof_prepared:
                outputs = self._eofs(client_id, gateway_id, sorted(state.batches),
                                     {k: sorted(v) for k, v in state.sent.items()}, total=value["sent"])
                delta = {"eof_prepared": True}
        elif kind == internal.MsgType.CLIENT_DONE:
            delta = {"closing": True}
        return {"type": "INPUT_COMMITTED", "input": [source, msg_id], "gateway_id": gateway_id,
                "state": delta, "outputs": outputs}

    def _eofs(self, client_id, gateway_id, processed_ids, sent_ids, *, total=None, late=None):
        outputs = []
        for destination in (TEXT, BIO, RESULTS):
            query = Q1 if destination == RESULTS else None
            route = f"{RESULTS}.{gateway_id}" if destination == RESULTS else destination
            suffix = "q1" if destination == RESULTS else destination
            msg_id = f"{self._origin}:late:{late}:{suffix}" if late else f"{self._origin}:eof:{suffix}"
            extra = dict(msg_id=msg_id, processed_ids=processed_ids, sent_ids=sent_ids[destination])
            if late:
                message = internal.encode_late_eof(client_id, gateway_id, self._origin, len(processed_ids),
                                                   len(sent_ids[destination]), query, **extra)
            else:
                message = internal.encode_eof(client_id, gateway_id, self._origin, len(processed_ids), total,
                                              len(sent_ids[destination]), query, **extra)
            outputs.append(self._output(route, message))
        return outputs

    def _apply(self, client_id, record):
        if record["type"] == "INPUT_COMMITTED":
            state = self._clients.setdefault(client_id, _ClientState(record["gateway_id"]))
            state.seen.add(tuple(record["input"]))
            delta = record["state"]
            if "batch_id" in delta:
                state.batches.add(delta["batch_id"])
                for destination, ids in delta["sent"].items():
                    state.sent[destination].update(ids)
            state.eof_prepared |= delta.get("eof_prepared", False)
            state.closing |= delta.get("closing", False)
        elif record["type"] != "OUTPUT_CONFIRMED":
            raise ValueError("Registro desconocido del clasificador")
        self._outbox.apply(client_id, record)

    def _finish_if_drained(self, client_id):
        state = self._clients.get(client_id)
        if state and state.closing and not self._outbox.has_pending(client_id):
            self._log.finish(client_id)
            del self._clients[client_id]
            self._finished.add(client_id)

    def _resume_inputs(self):
        if self._outbox.pending_bytes >= self._max_pending_bytes:
            return
        deferred, self._deferred = self._deferred, {}
        for source, args in deferred.items():
            queue = self._control_input if source == "control" else self._classification_queue
            if queue == None:
                return
            queue.run_in_consumer_thread(lambda s=source, a=args: self._receive(s, *a))

    def _publisher(self, destination):
        if destination == TEXT:
            return self._text_queue
        if destination == BIO:
            return self._bio_queue
        if destination in self._control_outputs:
            return self._control_outputs[destination]
        prefix, _, gateway_id = destination.partition(".")
        if prefix != RESULTS or not gateway_id.isdigit():
            raise ValueError(f"Destino desconocido: {destination}")
        gateway_id = int(gateway_id)
        if gateway_id not in self._results_queues:
            self._results_queues[gateway_id] = self._open_results_queue(gateway_id)
        return self._results_queues[gateway_id]

    def _send_outputs(self):
        try:
            while not self._stopping.is_set():
                with self._wake:
                    self._wake.wait_for(lambda: self._stopping.is_set() or self._outbox.peek() is not None)
                    if self._stopping.is_set():
                        break
                    item = self._outbox.peek()
                publisher = self._publisher(item.destination)
                try:
                    publisher.send(item.body)
                except Exception as error:
                    logging.warning("Salida %s pendiente; se reintentara: %s", item.message_id, error)
                    self._stopping.wait(self._retry_seconds)
                    continue
                with self._lock:
                    if self._outbox.contains(item.key):
                        self._outbox.confirm(item.client_id, item.message_id, item.destination)
                    self._finish_if_drained(item.client_id)
                    self._resume_inputs()
        except Exception as error:
            self._fail(error)
        finally:
            for publisher in [self._text_queue, self._bio_queue, *self._control_outputs.values(),
                              *self._results_queues.values()]:
                try:
                    publisher.close()
                except Exception:
                    logging.exception("No se pudo cerrar un publicador")
