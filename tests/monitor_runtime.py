"""Fail-closed Docker target mapping used only by isolated Compose tests."""
import json
import os
import re
import runpy
import sys
import time


def monitor_targets(environment):
    amount = int(environment['MONITOR_AMOUNT'])
    own_id = int(environment['MONITOR_ID'])
    if amount < 1 or not 0 <= own_id < amount:
        raise ValueError('Invalid isolated monitor membership')
    workers = {name.strip() for name in environment['WATCHED_NODES'].split(',') if name.strip()}
    return workers | {f'monitor_{index}' for index in range(amount) if index != own_id}


class RestartTargets:
    def __init__(self, environment):
        project = environment['TEST_COMPOSE_PROJECT']
        if not re.fullmatch(r'[a-z][a-z0-9_-]*', project):
            raise ValueError('Invalid isolated Compose project')
        mapping = json.loads(environment['TEST_RESTART_TARGETS'])
        if not isinstance(mapping, dict) or set(mapping) != monitor_targets(environment):
            raise ValueError('Restart allowlist must cover exactly the watched workers and monitor peers')
        for logical, actual in mapping.items():
            if not re.fullmatch(r'[a-z][a-z0-9_-]*', logical) or actual != f'{project}-{logical}':
                raise ValueError(f'Restart target outside isolated Compose project: {logical!r}')
        self._mapping = mapping

    def resolve(self, logical):
        if logical not in self._mapping:
            raise ValueError(f'Restart target not allowlisted: {logical!r}')
        return self._mapping[logical]

    def install(self, restarter_class):
        original = restarter_class.restart

        def isolated_restart(restarter, logical):
            return original(restarter, self.resolve(logical))

        restarter_class.restart = isolated_restart


def install_heartbeat_trace(monitor_class):
    from common.heartbeat import parse_pong
    original = monitor_class.handle
    seen = set()

    def traced_handle(monitor, message, address):
        result = original(monitor, message, address)
        pong = parse_pong(message)
        if pong is not None:
            target = pong[0].rpartition(':')[0]
            if target not in seen:
                seen.add(target)
                print(f'test_heartbeat first_pong target={target} time={time.time():.6f}', flush=True)
        return result

    monitor_class.handle = traced_handle
    original_submit = monitor_class._submit_restart
    diagnosed = set()

    def traced_submit(monitor, target, leadership):
        future = original_submit(monitor, target, leadership)
        if future is not None and target not in diagnosed:
            diagnosed.add(target)
            transport = monitor._transport
            with transport._lock:
                address = transport._addresses.get(target)
                resolving = target in transport._resolving
                resolved_at = transport._resolved_at.get(target)
            age = None if resolved_at is None else round(monitor._clock() - resolved_at, 3)
            print(f'test_heartbeat restart_dns target={target} address={address} '
                  f'resolving={resolving} resolved_age={age} '
                  f'last_seen={monitor._last_seen.get(target)} time={time.time():.6f}', flush=True)
        return future

    monitor_class._submit_restart = traced_submit


def main():
    # Do not use sitecustomize: Python can ignore its errors and still start main.
    targets = RestartTargets(os.environ)
    sys.path.insert(0, '/app')
    from restarter import DockerRestarter
    targets.install(DockerRestarter)
    if os.environ.get('TEST_HEARTBEAT_TRACE') == '1':
        from monitor import Monitor
        install_heartbeat_trace(Monitor)
    runpy.run_path('/app/main.py', run_name='__main__')


if __name__ == '__main__':
    main()
