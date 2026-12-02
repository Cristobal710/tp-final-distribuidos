"""Run from the repository root: python3 -m src.tools.live_dashboard."""
import argparse
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
import json
import logging
from pathlib import Path
import signal
import threading

from .collector import Collector
from .config import ROOT, settings

STATIC = Path(__file__).with_name('static')


def make_handler(collector):
    class Handler(SimpleHTTPRequestHandler):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, directory=str(STATIC), **kwargs)

        def setup(self):
            super().setup()
            self.connection.settimeout(3)

        def end_headers(self):
            self.send_header('Cache-Control', 'no-store')
            self.send_header('X-Content-Type-Options', 'nosniff')
            self.send_header('Content-Security-Policy', "default-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; connect-src 'self'; frame-ancestors 'none'")
            super().end_headers()

        def do_GET(self):
            if self.path.split('?', 1)[0] == '/api/snapshot':
                try:
                    payload = collector.snapshot()
                    body = json.dumps(payload, allow_nan=False).encode()
                except Exception:
                    logging.exception('No se pudo generar la instantanea del panel')
                    self.send_error(503, 'Snapshot unavailable')
                    return
                self.send_response(200)
                self.send_header('Content-Type', 'application/json; charset=utf-8')
                self.send_header('Content-Length', str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            else:
                super().do_GET()

        def log_message(self, format_string, *args):
            logging.debug(format_string, *args)
    return Handler


def main(argv=None):
    env = settings()
    parser = argparse.ArgumentParser(description='Live pipeline graph. Reads monitor snapshots; sends no worker probes.')
    parser.add_argument('--host', default='127.0.0.1')
    parser.add_argument('--port', type=int, default=int(env.get('DASHBOARD_PORT', 8787)))
    parser.add_argument('--project', default=env.get('COMPOSE_PROJECT_NAME', ROOT.name))
    socket_path = env.get('DOCKER_HOST', 'unix:///var/run/docker.sock').removeprefix('unix://')
    parser.add_argument('--docker-socket', default=socket_path)
    parser.add_argument('--rabbitmq-url', default=env.get('DASHBOARD_RABBITMQ_URL',
        f"http://127.0.0.1:{env.get('RABBITMQ_MANAGEMENT_HOST_PORT', '15672')}"))
    parser.add_argument('--vhost', default=env.get('DASHBOARD_RABBITMQ_VHOST', '/'))
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format='%(levelname)s %(message)s')
    collector = Collector(args.project, args.docker_socket, args.rabbitmq_url,
        env.get('DASHBOARD_RABBITMQ_USER', 'guest'), env.get('DASHBOARD_RABBITMQ_PASSWORD', 'guest'), args.vhost)
    server = ThreadingHTTPServer((args.host, args.port), make_handler(collector))
    server.daemon_threads = True
    def stop(signum, frame):
        threading.Thread(target=server.shutdown, daemon=True).start()
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    collector.start()
    print(f'Live dashboard: http://{args.host}:{server.server_port}', flush=True)
    try:
        server.serve_forever(poll_interval=0.2)
    finally:
        server.server_close()
        collector.close()
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
