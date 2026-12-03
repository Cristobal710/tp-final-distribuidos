import os
import socket
import threading
from common.wakeup import SocketWakeup

PING = "PING"
PONG = "PONG"
OK = "ok"
RECOVERING = "recuperando"
MAX_DATAGRAM_BYTES = 1024


def ping_message(token):
    return f"{PING} {token}".encode()


def pong_reply(message, state, name=None):
    parts = message.decode(errors="replace").split()
    if len(parts) != 2 or parts[0] != PING:
        return None
    if name is not None and parts[1].rpartition(":")[0] != name:
        return None
    return f"{PONG} {parts[1]} {state}".encode()


def parse_pong(message):
    parts = message.decode(errors="replace").split()
    if len(parts) != 3 or parts[0] != PONG:
        return None
    return parts[1], parts[2]


class HeartbeatServer:

    def __init__(self, port, host="", name=None):
        self._name = name if name is not None else os.environ.get("HEARTBEAT_NAME") or None
        self._socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self._socket.bind((host, port))
        self._wakeup = SocketWakeup()
        self._state = OK
        self._state_lock = threading.Lock()
        self._ready_callbacks = []
        self._stopping = threading.Event()
        self._thread = threading.Thread(target=self._serve, daemon=True)

    @property
    def port(self):
        return self._socket.getsockname()[1]

    @property
    def state(self):
        return self._state

    def set_state(self, state):
        with self._state_lock:
            self._state = state
            callbacks = self._ready_callbacks if state == OK else []
            if state == OK:
                self._ready_callbacks = []
        for callback in callbacks:
            callback()

    def when_ready(self, callback):
        with self._state_lock:
            ready = self._state == OK
            if not ready:
                self._ready_callbacks.append(callback)
        if ready:
            callback()

    def start(self):
        self._thread.start()
        return self

    def stop(self):
        self._stopping.set()
        self._wakeup.wake()
        if self._thread.is_alive() and self._thread is not threading.current_thread():
            self._thread.join()
        self._socket.close()
        self._wakeup.close()
        with self._state_lock:
            self._ready_callbacks.clear()

    def _serve(self):
        while not self._stopping.is_set():
            if not self._wakeup.wait(self._socket) or self._stopping.is_set():
                continue
            try:
                message, address = self._socket.recvfrom(MAX_DATAGRAM_BYTES)
            except OSError:
                if self._stopping.is_set():
                    return
                raise
            reply = pong_reply(message, self._state, self._name)
            if reply is None:
                continue
            try:
                self._socket.sendto(reply, address)
            except OSError:
                pass
