import http.client
import socket
import threading
import time
from concurrent.futures import Future
from urllib.parse import quote

RESTARTED = 204


class UnixHTTPConnection(http.client.HTTPConnection):

    def __init__(self, path, timeout):
        super().__init__("localhost", timeout=timeout)
        self._path = path

    def connect(self):
        connection = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        connection.settimeout(self.timeout)
        try:
            connection.connect(self._path)
        except OSError:
            connection.close()
            raise
        self.sock = connection


class DockerRestarter:

    def __init__(self, socket_path, timeout=30, connect=None):
        self._connect = connect or (lambda: UnixHTTPConnection(socket_path, timeout))

    def restart(self, name):
        connection = self._connect()
        try:
            connection.request("POST", f"/containers/{quote(name, safe='')}/restart?t=0")
            response = connection.getresponse()
            body = response.read()
        finally:
            connection.close()
        if response.status != RESTARTED:
            raise RuntimeError(f"Docker respondio {response.status} al reiniciar {name}: {body[:200]!r}")


class BackgroundRestarter:

    def __init__(self, restart, max_concurrent=2):
        if type(max_concurrent) is not int or max_concurrent < 1:
            raise ValueError("Cantidad de reinicios concurrentes invalida")
        self._restart = restart
        self._max_concurrent = max_concurrent
        self._running = {}
        self._lock = threading.Lock()
        self._closed = False

    def __call__(self, name):
        return self.submit(name)

    def submit(self, name, eligible=lambda: True):
        """Return a completion handle only for admitted work; never queue it."""
        with self._lock:
            if (self._closed or name in self._running
                    or len(self._running) >= self._max_concurrent or not eligible()):
                return None
            future = Future()
            thread = threading.Thread(target=self._run, args=(name, future, eligible), daemon=True)
            self._running[name] = (future, thread)
            try:
                thread.start()
            except Exception:
                del self._running[name]
                raise
            return future

    def _run(self, name, future, eligible):
        error = None
        try:
            with self._lock:
                # Demotion/stop can happen after admission but before dispatch.
                if self._closed or not eligible() or not future.set_running_or_notify_cancel():
                    future.cancel()
                    return
            result = self._restart(name)
        except Exception as exc:
            error = exc
        finally:
            with self._lock:
                del self._running[name]
        if error is None:
            future.set_result(result)
        else:
            future.set_exception(error)

    def close(self, timeout=30):
        """Stop admission and drain workers within one total shutdown budget."""
        deadline = time.monotonic() + timeout
        with self._lock:
            self._closed = True
            running = list(self._running.values())
            for future, _ in running:
                future.cancel()
        for _, thread in running:
            thread.join(max(0.0, deadline - time.monotonic()))
        return all(not thread.is_alive() for _, thread in running)
