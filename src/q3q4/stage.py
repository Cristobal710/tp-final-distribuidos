import logging
import threading
from collections import deque
from dataclasses import dataclass, field

from common.client_control.cleanup import ClientCleanup
from common.protocol import external, internal
from common.publisher.output_queue import OutputQueue

STOP_POLL_SECONDS = 1
INLINE_BODY_LIMIT = 16 * 1024
EOF_FIELDS = ("client_id", "gateway_id", "origin", "processed", "total", "sent", "msg_id", "processed_ids", "sent_ids")
INPUT_COMMITTED = "INPUT_COMMITTED"
CLIENT_CLOSED = "CLIENT_CLOSED"
OUTPUT_CONFIRMED = "OUTPUT_CONFIRMED"


@dataclass
class _ClientState:
    gateway_id: int
    seen: set = field(default_factory=set)
    closing: bool = False
    closed: bool = False


# Nodo que consume una cola, guarda en un journal lo que le manda la etapa anterior y, cuando esa etapa avisa que termino
# los datos de un cliente, lo cierra: arma sus salidas, las guarda y las manda desde una outbox. Esta pensado para que
# el proceso pueda caerse en cualquier momento: cada entrada se guarda antes del ACK, las salidas se guardan antes de
# mandarse y al arrancar se reconstruye todo reproduciendo el journal.
# Cada nodo dice que guardar de un dato (_prepare_data y _apply_data) y como cerrar un cliente (_close_client).
class Stage(ClientCleanup):

    # label es como se nombra el nodo en los logs y origin como se nombra en los EOF. open_input_queue abre la cola de
    # entrada, que no se consume hasta terminar de recuperar, y open_output abre la cola de un destino. upstream es el
    # tracker de la etapa anterior y data_type el tipo de los mensajes con datos que le manda.
    def __init__(self, label, origin, open_input_queue, open_output, upstream, data_type, recovery_log, *,
                 payloads=None, max_pending_bytes=64 * 1024 * 1024, recovered=None, retry_seconds=1):
        if max_pending_bytes < 1:
            raise ValueError("max_pending_bytes debe ser positivo")
        self._label = label
        self._origin = origin
        self._open_input_queue = open_input_queue
        self._input_queue = None
        self._open_output = open_output
        self._outputs = {}
        self._upstream = upstream
        self._data_type = data_type
        self._log = recovery_log
        self._payloads = payloads
        self._outbox = OutputQueue(recovery_log)
        self._clients = {}
        self._finished = set()
        self._to_close = deque()
        self._max_pending_bytes = max_pending_bytes
        self._recovered = recovered
        self._retry_seconds = retry_seconds
        self._lock = threading.RLock()
        self._wake = threading.Event()
        self._stopping = threading.Event()
        self._deferred = None
        self._closing_client = None
        self._error = None
        self._worker_thread = threading.Thread(target=self._work, name=f"{origin}-worker")

    # Reconstruye el estado reproduciendo el journal y deja pendiente lo que habia quedado a medias: salidas sin
    # confirmar y clientes completos que todavia no se cerraron.
    def recover(self):
        with self._lock:
            self._clients.clear()
            self._finished.clear()
            self._to_close.clear()
            self._outbox = OutputQueue(self._log)
            for client_id, record in self._log.recover():
                if record is None:
                    self._finished.add(client_id)
                else:
                    self._apply(client_id, record)
            if self._payloads is not None:
                self._payloads.reconcile([item.body_ref for item in self._outbox.items() if item.body_ref])
            self._reset_scratch()
            for client_id in list(self._clients):
                self._after_input(client_id)
        logging.info("%s recuperado", self._label)
        if self._recovered:
            self._recovered()

    # Recupera y consume la cola de entrada hasta que se pida parar. Si un error inesperado detiene el nodo, lo
    # vuelve a lanzar para que el proceso termine y lo reinicien.
    def run(self):
        self.recover()
        self._worker_thread.start()
        try:
            self._input_queue = self._open_input_queue()
            if not self._stopping.is_set():
                self._input_queue.start_consuming(self._on_message)
        finally:
            self.stop()
            self._worker_thread.join()
            if self._input_queue is not None:
                self._input_queue.close()
        if self._error:
            raise self._error
        logging.info("%s detenido", self._label)

    # Pide cortar el consumo y el trabajo, desde el handler de SIGTERM.
    def stop(self):
        self._stopping.set()
        self._wake.set()
        if self._input_queue is not None:
            try:
                self._input_queue.stop_consuming()
            except Exception:
                logging.exception("No se pudo detener un consumidor desconectado")

    def close(self):
        self.stop()

    def _drop_extra(self, client_id, state):
        self._upstream.forget(client_id)
        if client_id in self._to_close:
            self._to_close.remove(client_id)
        if client_id != self._closing_client:
            self._delete_client_files(client_id)
        self._resume_inputs()

    def _delete_client_files(self, client_id):
        if self._payloads is not None:
            self._payloads.delete_client(client_id)
        self._forget_client(client_id)

    # Detiene el nodo para que lo reinicien y recupere desde el journal.
    def _fail(self, error):
        logging.error("%s detenido para recuperar: %s", self._label, error)
        self._error = error
        self.stop()

    def _on_message(self, message, ack, nack):
        self._receive(message, ack, nack)

    # Valida el mensaje, descarta lo repetido, lo guarda en el journal, hace el ACK y despues mira si el cliente
    # quedo completo.
    def _receive(self, message, ack, nack):
        try:
            kind, value = internal.decode(message)
            if kind not in (self._data_type, internal.MsgType.EOF, internal.MsgType.LATE_EOF) or not value.get("msg_id"):
                raise external.ProtocolError(f"La entrada de {self._label} requiere tipo valido y msg_id")
        except external.ProtocolError as error:
            logging.error("Mensaje invalido descartado: %s", error)
            ack()
            return
        try:
            with self._lock:
                if self._stopping.is_set():
                    return
                client_id, msg_id = value["client_id"], value["msg_id"]
                state = self._clients.get(client_id)
                repeated = state is not None and msg_id in state.seen
                if client_id in self._finished or repeated or state and (state.closing or state.closed):
                    if not repeated:
                        logging.warning("Cliente %s: mensaje %s descartado, el cliente ya cerro", client_id, msg_id)
                    ack()
                    return
                if self._outbox.pending_bytes >= self._max_pending_bytes:
                    self._deferred = (message, ack, nack)
                    return
                record = self._prepare(kind, value)
                self._log.append(client_id, record)
                self._apply(client_id, record)
                ack()
                self._after_input(client_id)
                self._wake.set()
        except Exception as error:
            self._fail(error)
            raise

    # Arma el registro que se guarda por cada entrada: que mensaje fue y que cambia en el estado del nodo.
    def _prepare(self, kind, value):
        client_id, gateway_id = value["client_id"], value["gateway_id"]
        state = self._clients.get(client_id)
        if state and state.gateway_id != gateway_id:
            raise ValueError("Cambio el gateway del cliente")
        if hasattr(self._upstream, "validate_control"):
            if kind == self._data_type:
                self._upstream.validate_message(value["msg_id"])
            else:
                self._upstream.validate_control(value, kind == internal.MsgType.EOF)
        if kind == self._data_type:
            delta = {"data": self._prepare_data(client_id, value)}
        elif kind == internal.MsgType.EOF:
            delta = {"eof": {field: value[field] for field in EOF_FIELDS if field in value}}
        else:
            delta = {"late_eof": {field: value[field] for field in EOF_FIELDS if field in value}}
        return {"type": INPUT_COMMITTED, "input": ["data", value["msg_id"]], "gateway_id": gateway_id,
                "state": delta, "outputs": []}

    # Aplica un registro al estado en memoria, tanto cuando se guarda como cuando se reproduce al recuperar.
    def _apply(self, client_id, record):
        kind = record["type"]
        if kind == INPUT_COMMITTED:
            state = self._clients.setdefault(client_id, _ClientState(record["gateway_id"]))
            state.seen.add(record["input"][1])
            delta = record["state"]
            if "data" in delta:
                self._apply_data(client_id, delta["data"])
                self._upstream.add_message(client_id, record["input"][1])
            elif "eof" in delta:
                self._upstream.add_eof(delta["eof"])
            elif "late_eof" in delta:
                self._upstream.add_late_eof(delta["late_eof"])
            else:
                raise ValueError(f"Registro de entrada desconocido en {self._label}")
        elif kind == CLIENT_CLOSED:
            self._clients[client_id].closed = True
        elif kind != OUTPUT_CONFIRMED:
            raise ValueError(f"Registro desconocido en {self._label}")
        self._outbox.apply(client_id, record)

    # Despues de aplicar una entrada, encola al cliente para cerrarlo si quedo completo, o lo termina si ya no debe nada.
    def _after_input(self, client_id):
        state = self._clients[client_id]
        if state.closed:
            self._finish_if_drained(client_id)
        elif not state.closing and self._upstream.is_complete(client_id):
            state.closing = True
            self._to_close.append(client_id)
            self._wake.set()

    # Termina al cliente cuando ya se cerro y todas sus salidas estan confirmadas: borra lo que guardo de el.
    def _finish_if_drained(self, client_id):
        state = self._clients.get(client_id)
        if state and state.closed and not self._outbox.has_pending(client_id):
            self._log.finish(client_id)
            if self._payloads is not None:
                self._payloads.delete_client(client_id)
            self._upstream.forget(client_id)
            self._forget_client(client_id)
            del self._clients[client_id]
            self._finished.add(client_id)

    # Reanuda la entrada que quedo esperando lugar en la outbox, cuando ya hay.
    def _resume_inputs(self):
        if self._deferred is None or self._outbox.pending_bytes >= self._max_pending_bytes:
            return
        args, self._deferred = self._deferred, None
        self._input_queue.run_in_consumer_thread(lambda: self._receive(*args))

    # Hace una tarea pendiente: manda la salida mas vieja o cierra a un cliente completo. Devuelve False si no habia nada.
    def work_once(self):
        with self._lock:
            self._wake.clear()
            item = self._outbox.peek()
            client_id = self._to_close.popleft() if item is None and self._to_close else None
        if item is not None:
            return self._send(item)
        if client_id is not None:
            self._close(client_id)
            return True
        return False

    # Hace todo lo pendiente hasta que no quede nada, en el hilo que lo llama. Sirve para pruebas y para terminar de
    # mandar lo que quedo guardado sin esperar al hilo de trabajo.
    def drain(self):
        while self.work_once():
            pass

    def _work(self):
        try:
            while not self._stopping.is_set():
                if not self.work_once():
                    self._wake.wait(STOP_POLL_SECONDS)
        except Exception as error:
            self._fail(error)
        finally:
            for publisher in self._outputs.values():
                try:
                    publisher.close()
                except Exception:
                    logging.exception("No se pudo cerrar un publicador")

    # Manda una salida y la confirma en el journal. Si no puede mandarla la deja pendiente para reintentar.
    def _send(self, item):
        try:
            body = item.body if item.body is not None else self._payloads.read(item.body_ref)
        except OSError:
            with self._lock:
                if not self._outbox.contains(item.key):
                    return True
            raise
        try:
            self._publisher(item.destination).send(body)
        except Exception as error:
            logging.warning("Salida %s pendiente; se reintentara: %s", item.message_id, error)
            self._stopping.wait(self._retry_seconds)
            return True
        with self._lock:
            if not self._outbox.contains(item.key):
                return True
            self._outbox.confirm(item.client_id, item.message_id, item.destination)
            self._finish_if_drained(item.client_id)
            self._resume_inputs()
        return True

    # Arma las salidas de un cliente completo, sin tener tomado el lock porque puede tardar y leer mucho, y las guarda
    # todas juntas en un solo registro.
    def _close(self, client_id):
        with self._lock:
            if client_id not in self._clients:
                return
            gateway_id = self._clients[client_id].gateway_id
            received = self._upstream.received(client_id)
            self._closing_client = client_id
        try:
            outputs = list(self._close_client(client_id, gateway_id, received))
        except Exception:
            if not self._aborted_while_closing(client_id):
                raise
            return
        if self._aborted_while_closing(client_id):
            return
        with self._lock:
            if self._stopping.is_set() or client_id not in self._clients:
                return
            record = {"type": CLIENT_CLOSED, "gateway_id": gateway_id, "outputs": outputs}
            self._log.append(client_id, record)
            self._apply(client_id, record)
            self._finish_if_drained(client_id)
            self._wake.set()

    def _aborted_while_closing(self, client_id):
        with self._lock:
            self._closing_client = None
            if client_id in self._clients:
                return False
            self._delete_client_files(client_id)
            return True

    # Devuelve el publicador de un destino, abriendolo la primera vez.
    def _publisher(self, destination):
        if destination not in self._outputs:
            self._outputs[destination] = self._open_output(destination)
        return self._outputs[destination]

    # Convierte un mensaje de salida ya codificado en lo que guarda el journal: el cuerpo, o una referencia a un archivo
    # del almacen de payloads si es grande. El payload se guarda antes que el registro que lo menciona.
    def _output(self, client_id, destination, msg_id, message):
        if self._payloads is not None and len(message) > INLINE_BODY_LIMIT:
            return {"destination": destination, "msg_id": msg_id,
                    "body_ref": self._payloads.save(client_id, msg_id, [message])}
        return {"destination": destination, "msg_id": msg_id, "body": message.decode("utf-8")}

    # Convierte los (msg_id, mensaje) que genera RowOutputs en las salidas de un destino.
    def _outputs_of(self, client_id, destination, messages):
        return [self._output(client_id, destination, msg_id, message) for msg_id, message in messages]

    # Devuelve lo que guardo _prepare_data de cada dato del cliente, en el orden en que llegaron. Lee el journal.
    def _stored_data(self, client_id):
        for record in self._log.read(client_id):
            if record["type"] == INPUT_COMMITTED and "data" in record["state"]:
                yield record["state"]["data"]

    # Devuelve que se guarda en el journal de un mensaje con datos. Tiene que ser JSON.
    def _prepare_data(self, client_id, value):
        raise NotImplementedError

    # Aplica al estado en memoria lo que guardo _prepare_data.
    def _apply_data(self, client_id, delta):
        pass

    # Devuelve las salidas del cliente ya completo. received es cuantos mensajes con datos recibio de la etapa anterior.
    def _close_client(self, client_id, gateway_id, received):
        raise NotImplementedError

    # Olvida lo que el nodo tenia en memoria de un cliente que termino.
    def _forget_client(self, client_id):
        pass

    # Borra archivos temporales que pudo dejar un cierre interrumpido.
    def _reset_scratch(self):
        pass
