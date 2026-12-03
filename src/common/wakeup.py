"""Wake a blocking socket receiver from another thread."""
import select
import socket


class SocketWakeup:
    def __init__(self):
        self._reader, self._writer = socket.socketpair()
        self._reader.setblocking(False)
        self._writer.setblocking(False)

    def wake(self):
        try:
            self._writer.send(b'\0')
        except (BlockingIOError, OSError):
            pass

    def wait(self, connection, timeout=None):
        readable, _, _ = select.select([self._reader, connection], [], [], timeout)
        if self._reader in readable:
            try:
                self._reader.recv(65536)
            except BlockingIOError:
                pass
            return False
        return connection in readable

    def close(self):
        self._reader.close()
        self._writer.close()
