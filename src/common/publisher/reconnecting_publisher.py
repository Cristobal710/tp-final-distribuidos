import threading
from collections import deque
from dataclasses import dataclass, field


_STOP = object()


@dataclass
class _Request:
    message: object
    done: threading.Event = field(default_factory=threading.Event)
    error: BaseException | None = None


class ReconnectingPublisher:
    """One connection owner; confirmed sends and lazy recovery without replay."""
    def __init__(self, open_publisher):
        self._open = open_publisher
        self._operations = threading.Lock()
        self._condition = threading.Condition()
        self._owner = None
        self._publisher = None
        self._requests = deque()
        self._accepting = False

    def send(self, message):
        with self._operations:
            with self._condition:
                start = not self._accepting
            if start:
                if self._owner is not None:
                    self._owner.join()
                with self._condition:
                    self._accepting = True
                    self._owner = threading.Thread(target=self._run, name='publisher-owner')
                try:
                    self._owner.start()
                except BaseException:
                    with self._condition:
                        self._owner = None
                        self._accepting = False
                    raise
            request = _Request(message)
            self._submit(request)
            self._wait(request)

    def close(self):
        with self._operations:
            if self._owner is None:
                return
            with self._condition:
                accepting = self._accepting
            if accepting:
                self._submit(_Request(_STOP))
            self._owner.join()
            self._owner = None

    def _submit(self, request):
        with self._condition:
            self._condition.wait_for(lambda: not self._accepting or not self._requests)
            if not self._accepting:
                raise RuntimeError('El hilo del publicador termino antes de aceptar el envio')
            self._requests.append(request)
            self._condition.notify_all()
            if self._publisher is not None:
                # Wakes process_events(None); all actual connection operations
                # continue on its owner thread.
                try:
                    self._publisher.run_in_consumer_thread(lambda: None)
                except BaseException:
                    self._requests.remove(request)
                    self._condition.notify_all()
                    raise

    def _wait(self, request):
        request.done.wait()
        if request.error is not None:
            raise request.error

    def _discard_current(self):
        with self._condition:
            publisher, self._publisher = self._publisher, None
        if publisher is not None:
            try:
                publisher.close()
            except Exception:
                pass

    def _run(self):
        request = None
        failure = None
        try:
            while True:
                with self._condition:
                    if self._publisher is None:
                        self._condition.wait_for(lambda: bool(self._requests))
                    request = self._requests.popleft() if self._requests else None
                    self._condition.notify_all()
                    publisher = self._publisher
                if request is None:
                    try:
                        publisher.process_events(time_limit=None)
                    except Exception:
                        self._discard_current()
                    continue
                if request.message is _STOP:
                    break
                try:
                    if publisher is None:
                        publisher = self._open()
                        with self._condition:
                            self._publisher = publisher
                    publisher.send(request.message)
                except Exception as error:
                    request.error = error
                    self._discard_current()
                request.done.set()
                request = None
        except BaseException as error:
            failure = error
        finally:
            # Stop admission before draining, so submissions cannot race the
            # owner's final completion notifications.
            with self._condition:
                self._accepting = False
                pending = list(self._requests)
                self._requests.clear()
                self._condition.notify_all()
            try:
                self._discard_current()
            except BaseException as error:
                failure = failure or error
            if request is not None:
                pending.insert(0, request)
            for item in pending:
                item.error = item.error or failure or RuntimeError('El hilo del publicador termino')
                item.done.set()
