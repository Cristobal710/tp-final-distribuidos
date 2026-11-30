"""Bounded, shared polling of observation APIs. This module sends no UDP."""
import base64
from concurrent.futures import ThreadPoolExecutor
import copy
from datetime import datetime, timezone
import http.client
import json
import socket
import threading
import time
from urllib.parse import quote, urlencode
from urllib.request import Request, build_opener, ProxyHandler

from ..compose.generate_compose import read_counts
from .config import ROOT
from .topology import build_topology, STAGES


class UnixConnection(http.client.HTTPConnection):
    def __init__(self, path, timeout=1.5):
        super().__init__('localhost', timeout=timeout)
        self.path = path

    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(self.timeout)
        try:
            self.sock.connect(self.path)
        except OSError:
            self.sock.close()
            raise


def json_request(url, timeout=1.5, credentials=None):
    headers = {'Accept': 'application/json'}
    if credentials:
        token = base64.b64encode(f'{credentials[0]}:{credentials[1]}'.encode()).decode()
        headers['Authorization'] = f'Basic {token}'
    # Local observations must not be sent through a system HTTP proxy.
    with build_opener(ProxyHandler({})).open(Request(url, headers=headers), timeout=timeout) as response:
        raw = response.read(8 * 1024 * 1024 + 1)
    if len(raw) > 8 * 1024 * 1024:
        raise ValueError('Observation response exceeds 8 MiB')
    return json.loads(raw)


class DockerReader:
    """GET-only access, scoped by Compose project labels."""
    def __init__(self, project, socket_path='/var/run/docker.sock'):
        self.project = project
        self.socket_path = socket_path
        self._inspected = {}

    def _get(self, path):
        connection = UnixConnection(self.socket_path)
        try:
            connection.request('GET', path)
            response = connection.getresponse()
            body = response.read()
            if response.status != 200:
                raise RuntimeError(f'Docker API returned HTTP {response.status}')
            return json.loads(body)
        finally:
            connection.close()

    def containers(self):
        query = urlencode({'all': '1', 'filters': json.dumps({'label': [f'com.docker.compose.project={self.project}']})})
        rows = self._get('/containers/json?' + query)
        result, alive = [], set()
        for row in rows:
            service = row.get('Labels', {}).get('com.docker.compose.service', '')
            group = service.rsplit('_', 1)[0]
            if service not in STAGES and group not in STAGES:
                continue
            identifier = row['Id']
            alive.add(identifier)
            now = time.monotonic()
            cached = self._inspected.get(identifier)
            # "Up 7 seconds" changes every poll: it must not invalidate all
            # cached inspections. Container state and identity are sufficient.
            signature = (row.get('State'), row.get('ImageID'))
            if cached is None or cached[0] != signature or now - cached[1] > 30:
                detail = self._get(f'/containers/{quote(identifier, safe="")}/json')
                self._inspected[identifier] = (signature, now, detail)
            else:
                detail = cached[2]
            env = dict(item.split('=', 1) for item in detail.get('Config', {}).get('Env', []) if '=' in item)
            networks = row.get('NetworkSettings', {}).get('Networks', {})
            addresses = [n.get('IPAddress') for n in networks.values() if n.get('IPAddress')]
            result.append({'id': identifier, 'service': service,
                           'name': detail.get('Name', service).lstrip('/'), 'env': env,
                           'state': detail.get('State', {}), 'addresses': addresses})
        self._inspected = {key: value for key, value in self._inspected.items() if key in alive}
        return result


class Collector:
    def __init__(self, project, docker_socket='/var/run/docker.sock', rabbit_url='http://127.0.0.1:15672',
                 rabbit_user='guest', rabbit_password='guest', vhost='/', root=ROOT,
                 docker_reader=None, request=json_request, clock=time.monotonic):
        self.root, self.vhost, self.clock = root, vhost, clock
        self.docker = docker_reader or DockerReader(project, docker_socket)
        self.rabbit_url = rabbit_url.rstrip('/')
        self.credentials = (rabbit_user, rabbit_password)
        self.request = request
        self._counts = read_counts(str(root / 'nodes.env'))
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._threads = []
        self._records = {name: {'value': [], 'last_success': None, 'error': 'Waiting for first observation.'}
                         for name in ('docker', 'monitors', 'rabbitmq')}

    def _read(self, name):
        with self._lock:
            return copy.deepcopy(self._records[name])

    def collect_once(self, name, fetch):
        try:
            value = fetch()
        except Exception as error:
            # No credentials or response bodies in user-facing errors.
            detail = str(error)
            if isinstance(error, PermissionError):
                detail = 'Docker socket access denied. Run as a user with Docker access.'
            with self._lock:
                self._records[name]['error'] = detail
            return
        with self._lock:
            self._records[name] = {'value': value, 'last_success': self.clock(), 'error': None}

    def _monitors(self):
        containers = self._read('docker')['value']
        targets = [c for c in containers if c['service'].startswith('monitor_') and
                   c['state'].get('Running') and not c['state'].get('Paused')]
        if not targets:
            raise RuntimeError('No running monitor endpoints discovered. Check Docker access and project selection.')

        def read(container):
            name = container['service']
            if container['env'].get('MONITOR_STATUS_ENABLED', '1').lower() in ('0', 'false', 'off', 'no'):
                raise RuntimeError(f'{name}: status endpoint is disabled')
            port = int(container['env'].get('MONITOR_STATUS_PORT', '9101'))
            if not container['addresses']:
                raise RuntimeError(f'{name}: no reachable bridge address')
            for address in container['addresses']:
                try:
                    payload = self.request(f'http://{address}:{port}/status', timeout=1)
                    if (not isinstance(payload, dict) or payload.get('schema_version') != 1 or
                            payload.get('name') != name or not isinstance(payload.get('nodes'), dict) or
                            not isinstance(payload.get('monitor_id'), int) or
                            payload.get('role') not in ('lider', 'seguidor', 'eligiendo')):
                        raise ValueError('Unsupported monitor status response')
                    return payload
                except Exception:
                    continue
            raise RuntimeError(f'{name}: status endpoint unreachable; verify native Linux bridge access and rebuild monitors')

        reports, errors = [], []
        with ThreadPoolExecutor(max_workers=min(4, len(targets))) as executor:
            futures = [(c['service'], executor.submit(read, c)) for c in targets]
            for name, future in futures:
                try:
                    reports.append(future.result())
                except Exception as error:
                    errors.append(str(error))
        if not reports:
            raise RuntimeError('; '.join(errors))
        return reports

    def _queues(self):
        columns = 'name,vhost,state,messages,messages_ready,messages_unacknowledged,consumers'
        # Pagination avoids truncating large queue lists. Only queue-level fields
        # are requested; no per-message queries, channel metrics or AMQP traffic.
        rows, page = [], 1
        while True:
            query = urlencode({'columns': columns, 'pagination': 'true', 'page': page, 'page_size': 500})
            payload = self.request(f'{self.rabbit_url}/api/queues/{quote(self.vhost, safe="")}?{query}',
                                   timeout=2, credentials=self.credentials)
            if isinstance(payload, list):
                rows.extend(payload)
                break
            if not isinstance(payload, dict) or not isinstance(payload.get('items'), list):
                raise ValueError('Unsupported RabbitMQ queue response')
            rows.extend(payload['items'])
            if page >= payload.get('page_count', 1):
                break
            page += 1
            if page > 100:
                raise ValueError('Too many queue pages for a local dashboard')
        return rows

    def start(self):
        if self._threads:
            return self
        for name, interval, fetch in (('docker', 3, self.docker.containers), ('monitors', 2, self._monitors),
                                      ('rabbitmq', 5, self._queues)):
            def loop(name=name, interval=interval, fetch=fetch):
                while not self._stop.is_set():
                    self.collect_once(name, fetch)
                    self._stop.wait(interval)
            thread = threading.Thread(target=loop, name=f'dashboard-{name}', daemon=True)
            thread.start()
            self._threads.append(thread)
        return self

    def close(self):
        self._stop.set()
        for thread in self._threads:
            thread.join(timeout=3)

    def snapshot(self):
        with self._lock:
            records = copy.deepcopy(self._records)
        now = self.clock()
        sources = {}
        for name, record in records.items():
            age = None if record['last_success'] is None else max(0, now - record['last_success'])
            limit = 15 if name == 'rabbitmq' else 8
            ok = record['error'] is None and age is not None and age <= limit
            sources[name] = {'ok': ok, 'error': record['error'] or (None if ok else 'Observation is stale.'),
                             'age_seconds': age}
        config_error = None
        try:
            self._counts = read_counts(str(self.root / 'nodes.env'))
        except (OSError, ValueError) as error:
            config_error = str(error)
        graph = build_topology(self._counts, records['docker']['value'], records['rabbitmq']['value'],
                               records['monitors']['value'], sources,
                               monitor_elapsed=sources['monitors']['age_seconds'] or 0, vhost=self.vhost)
        graph.update(schema_version=1, collected_at=datetime.now(timezone.utc).isoformat(), sources=sources,
                     config_error=config_error)
        return graph
