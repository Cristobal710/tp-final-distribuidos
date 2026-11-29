import queue
import threading
from dataclasses import dataclass, field


_STOP = object()
_POLL_SECONDS = 0.1


@dataclass
class _Request:
    message: object
    done: threading.Event = field(default_factory=threading.Event)
    error: BaseException | None = None


# Un unico hilo crea, usa y cierra la conexion; tambien atiende sus heartbeats cuando no hay envios.
class ReconnectingPublisher:

    def __init__(self, open_publisher):
        self._open = open_publisher
        self._operations = threading.Lock()
        self._owner = None
        self._requests = None

    # Espera la confirmacion del broker. Un envio incierto nunca se repite automaticamente.
    def send(self, message):
        with self._operations:
            if self._owner is None or not self._owner.is_alive():
                self._requests = queue.Queue(maxsize=1)
                self._owner = threading.Thread(
                    target=self._run, args=(self._requests,), name="publisher-owner")
                try:
                    self._owner.start()
                except BaseException:
                    self._owner = None
                    self._requests = None
                    raise
            request = _Request(message)
            self._submit(request)
            self._wait(request)

    # Espera el envio activo, cierra en el hilo propietario y lo termina. Puede volver a usarse despues.
    def close(self):
        with self._operations:
            if self._owner is None:
                return
            if self._owner.is_alive():
                try:
                    self._submit(_Request(_STOP))
                except RuntimeError:
                    if self._owner.is_alive():
                        raise
            # Si se interrumpe la entrega de STOP, conservar las referencias permite reintentar close().
            self._owner.join()
            self._owner = None
            self._requests = None

    def _submit(self, request):
        # Un llamador interrumpido puede haber dejado una solicitud aceptada en la cola.
        while self._owner.is_alive():
            try:
                self._requests.put(request, timeout=_POLL_SECONDS)
                return
            except queue.Full:
                continue
        raise RuntimeError("El hilo del publicador termino antes de aceptar el envio")

    def _wait(self, request):
        while not request.done.wait(_POLL_SECONDS):
            if not self._owner.is_alive() and not request.done.is_set():
                raise RuntimeError("El hilo del publicador termino sin completar el envio")
        if request.error is not None:
            raise request.error

    def _run(self, requests):
        publisher = None
        request = None
        failure = None
        try:
            while True:
                try:
                    request = requests.get(timeout=_POLL_SECONDS)
                except queue.Empty:
                    if publisher is not None:
                        try:
                            publisher.process_events()
                        except Exception:
                            old, publisher = publisher, None
                            self._discard(old)
                    continue
                if request.message is _STOP:
                    break
                try:
                    if publisher is None:
                        publisher = self._open()
                    publisher.send(request.message)
                except Exception as error:
                    request.error = error
                    old, publisher = publisher, None
                    self._discard(old)
                request.done.set()
                request = None
        except BaseException as error:
            failure = error
        finally:
            try:
                self._discard(publisher)
            except BaseException as error:
                failure = failure or error
            if request is not None:
                request.error = request.error or failure
                request.done.set()
            # Tambien cubre una solicitud aceptada justo cuando el propietario estaba terminando.
            while True:
                try:
                    pending = requests.get_nowait()
                except queue.Empty:
                    break
                pending.error = failure or RuntimeError("El hilo del publicador termino")
                pending.done.set()

    @staticmethod
    def _discard(publisher):
        if publisher is not None:
            try:
                publisher.close()
            except Exception:
                pass
