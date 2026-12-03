import itertools
import tempfile
import threading
from pathlib import Path

from common.protocol import internal
from common.protocol.internal import MsgType
from common.storage import ClientFiles, JsonlRecoveryLog, PayloadStore

_message_numbers = itertools.count()


# Id que no se repite, para los mensajes de prueba que no necesitan uno en particular.
def unique_id(prefix="m"):
    return f"{prefix}{next(_message_numbers)}"


# Funcion que no hace nada, para usar como ack y nack.
def noop():
    pass


# Cola de salida falsa que guarda lo que le mandan ya decodificado.
class FakeOutputQueue:

    def __init__(self):
        self.sent = []
        self.closed = False

    def send(self, message):
        self.sent.append(internal.decode(message))

    def close(self):
        self.closed = True

    def data(self, msg_type=None):
        return [value for kind, value in self.sent
                if kind not in (MsgType.EOF, MsgType.LATE_EOF) and msg_type in (None, kind)]

    def eofs(self):
        return [(kind, value) for kind, value in self.sent if kind in (MsgType.EOF, MsgType.LATE_EOF)]


# Cola de entrada falsa de un solo hilo que entrega los mensajes en orden y corre lo que se le pidio ejecutar en su hilo.
class FakeInputQueue:

    def __init__(self, messages=()):
        self.messages = list(messages)
        self.acks = 0
        self.stopped = False
        self.closed = False
        self.pending = []

    def start_consuming(self, callback):
        for message in self.messages:
            self._run_pending()
            callback(message, self._ack, noop)
        self._run_pending()

    def stop_consuming(self):
        self.stopped = True

    def close(self):
        self.closed = True

    def run_in_consumer_thread(self, callback):
        self.pending.append(callback)

    def _run_pending(self):
        while self.pending:
            self.pending.pop(0)()

    def _ack(self):
        self.acks += 1

    def resume_consuming(self):
        pass


# Directorios y colas de salida falsas de un nodo con estado, como los que le da su main: un journal, un almacen de
# payloads y una carpeta para archivos temporales. reset() empieza de cero con directorios nuevos.
class NodeEnvironment:

    def __init__(self):
        self.directory = None
        self.queues = {}
        self.opened = []
        self.reset()

    def reset(self):
        self.cleanup()
        self.directory = tempfile.TemporaryDirectory()
        self.queues = {}
        self.opened = []

    def cleanup(self):
        if self.directory is not None:
            self.directory.cleanup()
            self.directory = None

    def journal(self):
        return JsonlRecoveryLog(Path(self.directory.name) / "journal")

    def payloads(self):
        return PayloadStore(Path(self.directory.name) / "payloads")

    def bucket_files(self, name, amount):
        return [ClientFiles(Path(self.directory.name) / "closing", f"{name}_{bucket}") for bucket in range(amount)]

    # Devuelve la cola falsa de un destino, creandola la primera vez que se pide.
    def output(self, destination):
        return self.queues.setdefault(destination, FakeOutputQueue())

    # Abre la cola de un destino como lo hace un nodo: solo cuando va a mandar algo. Registra las que se abrieron.
    def open_output(self, destination):
        self.opened.append(destination)
        return self.output(destination)

    # Archivos que le quedan al nodo, sin contar la marca de clientes terminados del journal. Despues de terminar a
    # todos sus clientes no tiene que quedar ninguno.
    def leftovers(self):
        root = Path(self.directory.name)
        return sorted(str(path.relative_to(root)) for path in root.rglob("*")
                      if path.is_file() and path.name != "finished_clients.jsonl")


# Corre un nodo como lo hace run(), pero en el hilo de la prueba: recupera, consume toda la cola de entrada y despues
# termina lo que quedo pendiente (cerrar clientes y mandar salidas).
def run_stage(stage, input_queue):
    stage.recover()
    stage._input_queue = input_queue
    input_queue.start_consuming(stage._on_message)
    stage.drain()


# Entrada de control falsa, como la del clasificador: entrega al callback lo que le mandan.
class FakeControlInput:

    def __init__(self):
        self.callback = None
        self.ready = threading.Event()
        self.released = threading.Event()

    def start_consuming(self, callback):
        self.callback = callback
        self.ready.set()
        self.released.wait()

    def stop_consuming(self):
        self.released.set()

    def deliver(self, message):
        self.callback(message, noop, noop)


# Cola de texto falsa: entrega los eventos en orden y ejecuta lo que se le pidio correr en su hilo entre mensaje y mensaje.
class FakeTextQueue:

    def __init__(self, events, control_input):
        self.events = list(events)
        self.control_input = control_input
        self.pending = []
        self.acks = 0

    def start_consuming(self, callback):
        self.control_input.ready.wait(timeout=5)
        for event in self.events:
            self._run_pending()
            callback(event, self._ack, noop)
        self._run_pending()

    def stop_consuming(self):
        pass

    def run_in_consumer_thread(self, callback):
        self.pending.append(callback)

    def _run_pending(self):
        while self.pending:
            self.pending.pop(0)()

    def _ack(self):
        self.acks += 1

    def resume_consuming(self):
        pass


# Salida de control falsa: entrega cada mensaje a todas las entradas de control.
class FakeControlOutput:

    def __init__(self, control_inputs):
        self.control_inputs = control_inputs
        self.sent = []

    def send(self, message):
        self.sent.append(message)
        for control_input in self.control_inputs:
            control_input.deliver(message)

    def close(self):
        pass


def publish_prepared(output, prepared):
    """Exercise prepared output through the same publisher lookup as the worker."""
    sent = {}
    for item in prepared:
        output.publisher(item["destination"]).send(item["body"].encode("utf-8"))
        sent[item["destination"]] = sent.get(item["destination"], 0) + 1
    return sent


def publish_batch(output, client_id, gateway_id, texts, msg_id="b0:t"):
    return publish_prepared(output, output.prepare_batch(client_id, gateway_id, texts, msg_id))


def publish_eofs(output, client_id, sent, encode):
    return publish_prepared(output, output.prepare_eofs(client_id, sent, encode))
