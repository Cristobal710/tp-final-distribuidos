import hashlib
import logging
import re
import threading
from dataclasses import dataclass, field
from typing import List, NamedTuple, Optional

from common.client_control.cleanup import ClientCleanup
from common.eof.id_tracker import IdTracker
from common.protocol import external, internal
from common.publisher.output_queue import OutputQueue
from words import extract_words

class ProcessedText(NamedTuple):
    url: Optional[str]
    until_2020: Optional[bool]
    language: Optional[str]
    words: List[str]


@dataclass
class _ClientState:
    gateway_id: int
    seen: dict = field(default_factory=dict)
    processed: set = field(default_factory=set)
    sent: dict = field(default_factory=dict)
    eof_prepared: bool = False


# Cada entrada modifica estado y salidas en el mismo journal antes del ACK. El emisor reintenta las salidas
# guardadas. La cola compartida puede entregar batches nuevos despues.
class TextProcessor(ClientCleanup):
    def __init__(self, processor_id, open_text_queue, open_control_input, control_outputs, outputs,
                 classifier_amount, stop_words, recovery_log, *, max_pending_bytes=64 * 1024 * 1024,
                 recovered=None, retry_seconds=1):
        if classifier_amount < 1 or max_pending_bytes < 1:
            raise ValueError("El procesador necesita clasificadores y capacidad positiva")
        self._origin = f"text_processor_{processor_id}"
        self._open_text_queue = open_text_queue
        self._open_control_input = open_control_input
        self._text_queue = self._control_input = None
        self._control_outputs = dict(control_outputs)
        self._outputs = list(outputs)
        self._stop_words = frozenset(stop_words)
        self._classifier_amount = classifier_amount
        self._log = recovery_log
        self._max_pending_bytes = max_pending_bytes
        self._recovered = recovered
        self._retry_seconds = retry_seconds
        self._clients = {}
        self._finished = set()
        self._outbox = OutputQueue(recovery_log)
        self._classifiers = self._tracker()
        self._lock = threading.RLock()
        self._wake = threading.Condition(self._lock)
        self._stopping = threading.Event()
        self._control_ready = threading.Event()
        self._error = None
        self._control_thread = threading.Thread(target=self._consume_control, name=self._origin + "-control")
        self._sender_thread = threading.Thread(target=self._send_outputs, name=self._origin + "-outbox")

    def _tracker(self):
        return IdTracker({f"classifier_{i}" for i in range(self._classifier_amount)},
                         source="classifier", check_received=False)

    def recover(self):
        with self._lock:
            self._clients.clear()
            self._finished.clear()
            self._classifiers = self._tracker()
            self._outbox = OutputQueue(self._log)
            for client_id, record in self._log.recover():
                if record is None:
                    self._finished.add(client_id)
                else:
                    self._apply(client_id, record)
        if self._recovered:
            self._recovered()

    def run(self):
        self.recover()
        self._control_thread.start()
        try:
            if not self._control_ready.wait(30):
                raise TimeoutError("No arranco el control del procesador de texto")
            if self._error:
                raise self._error
            self._sender_thread.start()
            self._text_queue = self._open_text_queue()
            logging.info("%s recuperado, consumiendo texto", self._origin)
            if not self._stopping.is_set():
                self._text_queue.start_consuming(self._on_message, can_accept=self.can_accept)
        finally:
            self.stop()
            self._control_thread.join()
            if self._sender_thread.ident is not None:
                self._sender_thread.join()
            if self._text_queue is not None:
                self._text_queue.close()
        if self._error:
            raise self._error

    def _resume_input(self):
        if self._text_queue is not None:
            self._text_queue.resume_consuming()

    def can_accept(self):
        with self._lock:
            return not self._stopping.is_set() and self._outbox.pending_bytes < self._max_pending_bytes

    def stop(self):
        with self._wake:
            self._stopping.set()
            self._wake.notify_all()
        for queue in (self._text_queue, self._control_input):
            if queue is not None:
                try:
                    queue.stop_consuming()
                except Exception:
                    logging.exception("No se pudo detener un consumidor de texto")

    def _drop_extra(self, client_id, state):
        self._classifiers.forget(client_id)
        self._resume_input()

    def close(self):
        self.stop()
        for output in self._outputs:
            output.close()
        for publisher in self._control_outputs.values():
            publisher.close()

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
        self._receive("control", message, ack)

    def _on_message(self, message, ack, nack):
        self._receive("data", message, ack)

    def _receive(self, source, message, ack):
        try:
            kind, value = internal.decode(message)
            allowed = (internal.MsgType.EOF, internal.MsgType.LATE_EOF)
            if source == "data":
                allowed += (internal.MsgType.TEXTS,)
            if kind not in allowed or not value.get("msg_id"):
                raise external.ProtocolError("La entrada de texto requiere tipo valido y msg_id")
            if kind == internal.MsgType.TEXTS and not re.fullmatch(r"b(0|[1-9][0-9]*):t", value["msg_id"]):
                raise external.ProtocolError("El texto requiere id de batch canonico")
            if kind != internal.MsgType.TEXTS:
                trial = self._tracker()
                method = trial.add_eof if kind == internal.MsgType.EOF else trial.add_late_eof
                method(value)
        except external.ProtocolError as error:
            logging.error("Mensaje de texto descartado: %s", error)
            ack()
            return
        signature = hashlib.sha256(message).hexdigest()
        try:
            with self._lock:
                if self._stopping.is_set():
                    return
                client_id, gateway_id = value["client_id"], value["gateway_id"]
                if client_id in self._finished:
                    ack()
                    return
                state = self._clients.get(client_id) or _ClientState(gateway_id)
                if state.gateway_id != gateway_id:
                    raise ValueError("Cambio el gateway del cliente")
                key = (source, value["msg_id"])
                if key in state.seen:
                    if state.seen[key] != signature:
                        raise ValueError("Cambio el contenido de una entrada de texto")
                    ack()
                    return
                record = self._prepare(source, kind, value, message, state)
                record.update(type="INPUT_COMMITTED", input=list(key), input_sha256=signature, gateway_id=gateway_id)
                self._log.append(client_id, record)
                self._apply(client_id, record)
                ack()
                self._wake.notify_all()
        except Exception as error:
            self._fail(error)
            raise

    def _prepare(self, source, kind, value, message, state):
        client_id, gateway_id = value["client_id"], value["gateway_id"]
        delta, outputs = {}, []
        if kind == internal.MsgType.TEXTS:
            msg_id = value["msg_id"]
            if self._classifiers.is_complete(client_id) and msg_id not in self._classifiers.sent_ids(client_id):
                raise ValueError("Texto no anunciado por los clasificadores")
            texts = [ProcessedText(t.url, t.until_2020, t.language, extract_words(t.abstract, self._stop_words))
                     for t in value["texts"]]
            for output in self._outputs:
                outputs.extend(output.prepare_batch(client_id, gateway_id, texts, msg_id))
            sent = {}
            for output in outputs:
                sent.setdefault(output["destination"], []).append(output["msg_id"])
            delta = dict(batch_id=msg_id, sent=sent)
            if state.eof_prepared:
                outputs += self._eofs(client_id, gateway_id, [msg_id], sent, late=msg_id)
        elif source == "data":
            outputs = [dict(destination=route, msg_id=value["msg_id"], body=message.decode("utf-8"))
                       for route in self._control_outputs]
        else:
            complete, expected_texts = self._classifiers.preview_control(value, kind == internal.MsgType.EOF)
            delta = dict(upstream=dict(kind=int(kind), value=value))
            if complete:
                if not state.processed <= expected_texts:
                    raise ValueError("Texto no anunciado por los clasificadores")
                if not state.eof_prepared:
                    outputs = self._eofs(client_id, gateway_id, sorted(state.processed),
                                         {name: sorted(ids) for name, ids in state.sent.items()},
                                         total=len(expected_texts))
                    delta["eof_prepared"] = True
        return dict(state=delta, outputs=outputs)

    def _eofs(self, client_id, gateway_id, processed, sent, *, total=None, late=None):
        def encode(count, query=None, name=None):
            ids = sent.get(name, [])
            suffix = f"late:{late}" if late else "eof"
            extra = dict(msg_id=f"{self._origin}:{suffix}:{name}", processed_ids=processed, sent_ids=ids)
            if late:
                return internal.encode_late_eof(client_id, gateway_id, self._origin, len(processed), len(ids),
                                                query, **extra)
            return internal.encode_eof(client_id, gateway_id, self._origin, len(processed), total, len(ids),
                                       query, **extra)
        outputs = []
        for output in self._outputs:
            outputs.extend(output.prepare_eofs(client_id, {name: len(ids) for name, ids in sent.items()}, encode))
        return outputs

    def _apply(self, client_id, record):
        if record["type"] == "INPUT_COMMITTED":
            state = self._clients.setdefault(client_id, _ClientState(record["gateway_id"]))
            state.seen[tuple(record["input"])] = record["input_sha256"]
            delta = record["state"]
            if "batch_id" in delta:
                state.processed.add(delta["batch_id"])
                for name, ids in delta["sent"].items():
                    state.sent.setdefault(name, set()).update(ids)
            if "upstream" in delta:
                upstream = delta["upstream"]
                method = (self._classifiers.add_eof if upstream["kind"] == internal.MsgType.EOF
                          else self._classifiers.add_late_eof)
                method(upstream["value"])
            state.eof_prepared |= delta.get("eof_prepared", False)
        elif record["type"] != "OUTPUT_CONFIRMED":
            raise ValueError("Registro de texto desconocido")
        self._outbox.apply(client_id, record)

    def _publisher(self, destination):
        if destination in self._control_outputs:
            return self._control_outputs[destination]
        for output in self._outputs:
            try:
                return output.publisher(destination)
            except ValueError:
                continue
        raise ValueError(f"Destino de texto desconocido: {destination}")

    def _send_one(self):
        with self._lock:
            item = self._outbox.peek()
        if item is None:
            return False
        publisher = self._publisher(item.destination)
        try:
            publisher.send(item.body)
        except Exception as error:
            logging.warning("Salida de texto %s pendiente; se reintentara: %s", item.message_id, error)
            self._stopping.wait(self._retry_seconds)
            return True
        with self._lock:
            if self._outbox.contains(item.key):
                self._outbox.confirm(item.client_id, item.message_id, item.destination)
        self._resume_input()
        return True

    def drain(self):
        """Synchronously flush pending output for tests without starting worker threads."""
        while self._send_one():
            pass

    def _send_outputs(self):
        try:
            while not self._stopping.is_set():
                with self._wake:
                    self._wake.wait_for(lambda: self._stopping.is_set() or self._outbox.peek() is not None)
                    if self._stopping.is_set():
                        break
                self._send_one()
        except Exception as error:
            self._fail(error)
        finally:
            self.close()
