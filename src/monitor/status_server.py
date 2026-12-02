"""HTTP readers only access immutable snapshots, never supervision state."""
import json
import logging
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


class StatusSnapshot:
    def __init__(self, clock=time.monotonic):
        self._clock = clock
        # SIGTERM calls monitor.stop() on the publishing thread; its final
        # publication must also work if the signal interrupts this tiny lock.
        self._lock = threading.RLock()
        self._published = None

    def publish(self, payload, now=None):
        captured_at = self._clock() if now is None else now
        encoded = json.dumps(payload, separators=(',', ':'), allow_nan=False).encode()
        with self._lock:
            self._published = (captured_at, encoded)

    def read(self):
        with self._lock:
            published = self._published
        if published is None:
            raise RuntimeError('No monitor snapshot published')
        captured_at, encoded = published
        elapsed = max(0, self._clock() - captured_at)
        payload = json.loads(encoded)
        payload['snapshot_age_seconds'] = elapsed
        payload['last_tick_age_seconds'] += elapsed
        if payload.get('leadership_age_seconds') is not None:
            payload['leadership_age_seconds'] += elapsed
        payload['probe_remaining_seconds'] = max(0, payload['probe_remaining_seconds'] - elapsed)
        for node in payload['nodes'].values():
            if node['heartbeat_age_seconds'] is not None:
                node['heartbeat_age_seconds'] += elapsed
            node['grace_remaining_seconds'] = max(0, node['grace_remaining_seconds'] - elapsed)
        return payload


class StatusServer:
    def __init__(self, snapshot, host='0.0.0.0', port=9101):
        self.snapshot, self.host, self._port = snapshot, host, port
        self._server = self._thread = None

    @property
    def port(self):
        return self._server.server_port if self._server else self._port

    def start(self):
        if self._server is not None:
            return self
        snapshot = self.snapshot
        class Handler(BaseHTTPRequestHandler):
            def setup(self):
                super().setup()
                self.connection.settimeout(3)

            def respond(self, code, payload):
                body = json.dumps(payload, allow_nan=False).encode()
                self.send_response(code)
                self.send_header('Content-Type', 'application/json')
                self.send_header('Cache-Control', 'no-store')
                self.send_header('Content-Length', str(len(body)))
                if code == 405:
                    self.send_header('Allow', 'GET')
                self.end_headers()
                if self.command != 'HEAD':
                    try:
                        self.wfile.write(body)
                    except (BrokenPipeError, ConnectionResetError):
                        pass

            def do_GET(self):
                if self.path.split('?', 1)[0] != '/status':
                    self.respond(404, {'error': 'not found'})
                    return
                try:
                    payload = snapshot.read()
                except Exception:
                    logging.exception('Estado del monitor no disponible')
                    self.respond(503, {'error': 'status unavailable'})
                    return
                self.respond(200, payload)

            def reject(self):
                self.respond(405, {'error': 'method not allowed'})

            do_POST = do_PUT = do_PATCH = do_DELETE = do_HEAD = do_OPTIONS = reject

            def log_message(self, fmt, *args):
                logging.debug('Estado del monitor: ' + fmt, *args)

        server = ThreadingHTTPServer((self.host, self._port), Handler)
        server.daemon_threads = True
        server.block_on_close = False
        thread = threading.Thread(target=server.serve_forever, kwargs={'poll_interval': 0.2},
                                  name='monitor-status-http', daemon=True)
        try:
            thread.start()
        except Exception:
            server.server_close()
            raise
        self._server, self._thread = server, thread
        return self

    def close(self):
        if self._server is None:
            return
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=2)
        self._server = self._thread = None
