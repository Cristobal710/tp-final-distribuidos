import hashlib
import logging
import threading
from dataclasses import dataclass, field

from common.client_control.cleanup import ClientCleanup
from common.protocol import external, internal, q2
from common.publisher.output_queue import OutputQueue


def is_biography(sections):
    if not isinstance(sections, str):
        return False
    sections = sections.casefold()
    return "biography" in sections or "biographie" in sections


@dataclass
class _ClientState:
    gateway_id: int
    seen: dict = field(default_factory=dict)
    closing: bool = False


class FilterBiography(ClientCleanup):
    def __init__(self, filter_id, open_bio_queue, open_control_input, image_queue,
                 open_results_queue, recovery_log, *, max_rows=200, max_bytes=1048576,
                 max_pending_bytes=64 * 1024 * 1024, results_prefix="resultados",
                 images_queue="imagenes", recovered=None, retry_seconds=1):
        if min(max_rows, max_bytes, max_pending_bytes) < 1:
            raise ValueError("Limites del filtro invalidos")
        self._origin = f"filter_biography_{filter_id}"
        self._open_bio_queue = open_bio_queue
        self._open_control_input = open_control_input
        self._bio_queue = self._control_input = None
        self._image_queue = image_queue
        self._open_results_queue = open_results_queue
        self._results_queues = {}
        self._results_prefix = results_prefix
        self._images_queue = images_queue
        self._log = recovery_log
        self._outbox = OutputQueue(recovery_log, retire_on_client_done=True)
        self._max_rows, self._max_bytes = max_rows, max_bytes
        self._max_pending_bytes = max_pending_bytes
        self._config = dict(format=1, max_rows=max_rows, max_bytes=max_bytes,
                            images_queue=images_queue, results_prefix=results_prefix)
        self._clients, self._finished = {}, set()
        self._lock = threading.RLock()
        self._wake = threading.Condition(self._lock)
        self._stopping = threading.Event()
        self._control_ready = threading.Event()
        self._recovered = recovered
        self._retry_seconds = retry_seconds
        self._error = None
        self._active = None
        self._control_thread = threading.Thread(target=self._consume_control, name=self._origin + "-control")
        self._sender_thread = threading.Thread(target=self._send_outputs, name=self._origin + "-outbox")

    def recover(self):
        with self._lock:
            self._clients.clear()
            self._finished.clear()
            self._outbox = OutputQueue(self._log, retire_on_client_done=True)
            for client_id, record in self._log.recover():
                if record is None:
                    self._finished.add(client_id)
                else:
                    self._validate_record(client_id, record)
                    self._apply(client_id, record)
            for client_id in self._finished:
                self._log.finish(client_id)
            self._finish_closing()

    def run(self):
        self.recover()
        self._control_thread.start()
        try:
            if not self._control_ready.wait(30):
                raise TimeoutError("No arranco el control del filtro")
            self._sender_thread.start()
            self._bio_queue = self._open_bio_queue()
            if not self._stopping.is_set():
                if self._recovered:
                    self._recovered()
                self._bio_queue.start_consuming(self._on_message, can_accept=self.can_accept)
        finally:
            self.stop()
            self._control_thread.join()
            if self._sender_thread.ident is not None:
                self._sender_thread.join()
            if self._bio_queue is not None:
                self._bio_queue.close()
        if self._error:
            raise self._error

    def _resume_input(self):
        if self._bio_queue is not None:
            self._bio_queue.resume_consuming()

    def _drop_extra(self, client_id, state):
        self._resume_input()

    def can_accept(self):
        with self._lock:
            return not self._stopping.is_set() and self._outbox.pending_bytes < self._max_pending_bytes

    @staticmethod
    def _stop_consumer(queue):
        if queue is not None:
            try:
                queue.stop_consuming()
            except Exception:
                logging.exception("No se pudo detener un consumidor")

    def stop(self):
        with self._wake:
            self._stopping.set()
            self._wake.notify_all()
        self._stop_consumer(self._bio_queue)
        self._stop_consumer(self._control_input)

    def close(self):
        self.stop()

    def client_done(self, client_id, message, done):
        self._receive(message, done, control=True)

    def _fail(self, error):
        self._error = error
        logging.error("%s detenido para recuperar: %s", self._origin, error)
        self.stop()

    def _consume_control(self):
        try:
            self._control_input = self._open_control_input()
            self._control_input.run_in_consumer_thread(self._control_ready.set)
            if not self._stopping.is_set():
                self._control_input.start_consuming(self._on_control_message)
        except Exception as error:
            self._fail(error)
        finally:
            self._control_ready.set()
            if self._control_input is not None:
                self._control_input.close()

    def _on_control_message(self, message, ack, nack):
        self._receive(message, ack, control=True)

    def _on_message(self, message, ack, nack):
        self._receive(message, ack, control=False)

    def _receive(self, message, ack, *, control):
        try:
            kind, value = internal.decode(message)
            q2.envelope(value)
            if control:
                if kind != internal.MsgType.CLIENT_DONE or value.get("msg_id") != f"gateway_{value['gateway_id']}:done":
                    raise external.ProtocolError("Control del filtro invalido")
            elif kind == internal.MsgType.BIOS:
                q2.bio_index(value.get("msg_id"))
            elif kind in (internal.MsgType.EOF, internal.MsgType.LATE_EOF):
                q2.source(value, kind == internal.MsgType.EOF)
            else:
                raise external.ProtocolError("Entrada del filtro invalida")
        except external.ProtocolError as error:
            logging.error("Mensaje del filtro descartado: %s", error)
            ack()
            return
        client_id = value["client_id"]
        key = ("control" if control else "data", value["msg_id"])
        signature = hashlib.sha256(message).hexdigest()
        try:
            with self._lock:
                if self._stopping.is_set():
                    return
                if self._duplicate(client_id, value["gateway_id"], key, signature):
                    ack()
                    return
            if control:
                record = dict(type="CLIENT_DONE", gateway_id=value["gateway_id"], input_id=value["msg_id"])
            else:
                record = self._prepare(kind, value, key, signature)
            with self._lock:
                if self._stopping.is_set():
                    return
                if not self._duplicate(client_id, value["gateway_id"], key, signature):
                    self._commit(client_id, record)
                ack()
                self._wake.notify_all()
        except Exception as error:
            self._fail(error)
            raise

    def _duplicate(self, client_id, gateway_id, key, signature):
        if client_id in self._finished:
            return True
        state = self._clients.get(client_id)
        if state is None:
            return False
        if state.gateway_id != gateway_id:
            raise ValueError("Cambio el gateway del cliente")
        if state.closing:
            return True
        previous = state.seen.get(key)
        if previous is not None and previous != signature:
            raise ValueError("Cambio el contenido de la entrada del filtro")
        return previous is not None

    @staticmethod
    def _output(destination, body):
        return dict(destination=destination, msg_id=external.deserialize(body)["msg_id"], body=body.decode("utf-8"))

    def _prepare(self, kind, value, key, signature):
        route = f"{self._results_prefix}.{value['gateway_id']}"
        if kind == internal.MsgType.BIOS:
            outputs = self._prepare_bios(value)
        else:
            body = internal.encode_q2_source_control(kind, value)
            if len(body) > external.MAX_VALUE_SIZE:
                raise ValueError("Control Q2 excede el limite de protocolo")
            outputs = [self._output(route, body)]
        return dict(type="INPUT_COMMITTED", input=list(key), input_sha256=signature,
                    gateway_id=value["gateway_id"], state=dict(config=self._config), outputs=outputs)

    def _prepare_bios(self, value):
        selected = [internal.ImageRequest(b.name, b.url, b.image_url) for b in value["bios"] if is_biography(b.sections)]
        bio_id, client_id, gateway_id = value["msg_id"], value["client_id"], value["gateway_id"]
        outputs, chunk, ids = [], [], []

        def encode(rows, job_ids):
            return internal.encode_images(client_id, gateway_id, rows, f"{bio_id}:p{len(outputs)}",
                                          bio_id=bio_id, job_ids=job_ids)

        for position, row in enumerate(selected):
            job_id = f"{bio_id}:i{position}"
            if chunk and (len(chunk) >= self._max_rows or len(encode(chunk + [row], ids + [job_id])) > self._max_bytes):
                outputs.append(self._output(self._images_queue, encode(chunk, ids)))
                chunk, ids = [], []
            chunk.append(row)
            ids.append(job_id)
            if len(encode(chunk, ids)) > self._max_bytes:
                raise ValueError("Un trabajo Q2 no cabe en MAX_BATCH_BYTES")
        if chunk:
            outputs.append(self._output(self._images_queue, encode(chunk, ids)))
        manifest = internal.encode_q2_manifest(client_id, gateway_id, bio_id, len(selected))
        if len(manifest) > self._max_bytes:
            raise ValueError("Manifiesto Q2 excede MAX_BATCH_BYTES")
        outputs.append(self._output(f"{self._results_prefix}.{gateway_id}", manifest))
        return outputs

    def _validate_record(self, client_id, record):
        kind = record["type"]
        if kind not in ("INPUT_COMMITTED", "OUTPUT_CONFIRMED", "CLIENT_DONE"):
            raise ValueError("Registro del filtro desconocido")
        state = self._clients.get(client_id)
        if state and state.closing:
            raise ValueError("Registro despues de CLIENT_DONE")
        if kind == "INPUT_COMMITTED":
            if record["state"]["config"] != self._config:
                raise ValueError("Cambio la configuracion del filtro")
            if self._duplicate(client_id, record["gateway_id"], tuple(record["input"]), record["input_sha256"]):
                raise ValueError("Entrada repetida en journal")
        elif kind == "OUTPUT_CONFIRMED":
            if not self._outbox.contains((client_id, record["msg_id"], record["destination"])):
                raise ValueError("Confirmacion sin salida")
        elif state and state.gateway_id != record["gateway_id"]:
            raise ValueError("Cambio el gateway del cliente")

    def _commit(self, client_id, record):
        self._validate_record(client_id, record)
        self._log.append(client_id, record)
        self._apply(client_id, record)

    def _apply(self, client_id, record):
        kind = record["type"]
        if kind in ("INPUT_COMMITTED", "CLIENT_DONE"):
            state = self._clients.setdefault(client_id, _ClientState(record["gateway_id"]))
            if kind == "INPUT_COMMITTED":
                state.seen[tuple(record["input"])] = record["input_sha256"]
            else:
                state.closing = True
        self._outbox.apply(client_id, record)

    def _finish_closing(self):
        for client_id, state in list(self._clients.items()):
            if state.closing and self._active != client_id:
                self._log.finish(client_id)
                del self._clients[client_id]
                self._finished.add(client_id)

    def _publisher(self, destination):
        if destination == self._images_queue:
            return self._image_queue
        prefix, _, gateway = destination.rpartition(".")
        if prefix != self._results_prefix or not gateway.isdigit():
            raise ValueError("Destino del filtro invalido")
        gateway = int(gateway)
        if gateway not in self._results_queues:
            self._results_queues[gateway] = self._open_results_queue(gateway)
        return self._results_queues[gateway]

    def _send_one(self):
        with self._lock:
            self._finish_closing()
            item = self._outbox.peek()
            if item is None:
                return False
            self._active = item.client_id
        try:
            publisher = self._publisher(item.destination)
            with self._lock:
                if not self._outbox.contains(item.key) or self._stopping.is_set():
                    return True
            try:
                publisher.send(item.body)
            except Exception as error:
                logging.warning("Salida del filtro pendiente; se reintentara: %s", error)
                self._stopping.wait(self._retry_seconds)
                return True
            with self._lock:
                if self._outbox.contains(item.key) and not self._stopping.is_set():
                    self._outbox.confirm(item.client_id, item.message_id, item.destination)
            self._resume_input()
            return True
        finally:
            with self._lock:
                self._active = None

    def _send_outputs(self):
        try:
            while not self._stopping.is_set():
                with self._wake:
                    self._finish_closing()
                    self._wake.wait_for(lambda: self._stopping.is_set() or self._outbox.peek() is not None
                                        or any(state.closing for state in self._clients.values()))
                    if self._stopping.is_set():
                        break
                self._send_one()
            if self._error is None:
                with self._lock:
                    self._finish_closing()
        except Exception as error:
            self._fail(error)
        finally:
            for publisher in [self._image_queue, *self._results_queues.values()]:
                publisher.close()
