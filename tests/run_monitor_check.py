"""Opt-in Docker smoke for configured monitor scale, using heartbeat-only workers.

The real pipeline is covered separately by tests/full_reduced/run.py. This test
uses the production monitor and HeartbeatServer, with no RabbitMQ or HTTP work.
"""
import argparse
from collections import Counter
import json
from pathlib import Path
import re
import subprocess
import sys
import time
import uuid

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from tests.runtime_config import isolate_restart_targets, monitor_dependencies, stop_supervisors


WORKER = '''
import signal, threading, time
from common.heartbeat import HeartbeatServer, heartbeat_server
original_pong_reply = heartbeat_server.pong_reply
seen_ping = False
def traced_reply(message, state, name=None):
    global seen_ping
    reply = original_pong_reply(message, state, name)
    if reply is not None and not seen_ping:
        seen_ping = True
        print(f'test_heartbeat first_ping time={time.time():.6f}', flush=True)
    return reply
heartbeat_server.pong_reply = traced_reply
stopped = threading.Event()
signal.signal(signal.SIGTERM, lambda *_: stopped.set())
heartbeat = HeartbeatServer(9000).start()
print(f'test_heartbeat heartbeat_started time={time.time():.6f}', flush=True)
try:
    stopped.wait()
finally:
    heartbeat.stop()
'''
ADMISSION = re.compile(r'reinicio admitido para (\S+)')


def command(arguments, timeout=60, check=True):
    result = subprocess.run(arguments, cwd=ROOT, text=True, capture_output=True, timeout=timeout)
    if check and result.returncode:
        raise RuntimeError(f'{arguments}:\n{result.stdout}\n{result.stderr}')
    return result.stdout


def fixture(config, project, image):
    configured = config['services']
    monitors = sorted((name for name in configured if name.startswith('monitor_')),
                      key=lambda name: int(name.rsplit('_', 1)[1]))
    if not monitors:
        raise ValueError('The generated configuration has no monitors')
    workers = configured[monitors[0]]['environment']['WATCHED_NODES'].split(',')
    workers = [name.strip() for name in workers if name.strip()]
    if not workers or not set(workers) <= configured.keys():
        raise ValueError('The generated configuration has invalid monitored workers')
    services = {name: {'image': image, 'entrypoint': ['python3', '-c', WORKER],
                       'environment': {'HEARTBEAT_NAME': name}} for name in workers}
    for name in monitors:
        environment = dict(configured[name]['environment'])
        environment.update(PING_INTERVAL_SECONDS='1', MISSED_PINGS='10', RESTART_GRACE_SECONDS='30',
                           MAX_CONCURRENT_RESTARTS='2', TEST_HEARTBEAT_TRACE='1')
        services[name] = {'image': image, 'environment': environment,
                          'depends_on': monitor_dependencies(environment),
                          'volumes': ['/var/run/docker.sock:/var/run/docker.sock'], 'stop_grace_period': '35s'}
    isolate_restart_targets(services, project)
    return services, workers, monitors


def admissions(logs):
    return Counter(ADMISSION.findall(logs))


def started_changes(before, after, targets):
    return {name: {'before': before[name]['StartedAt'], 'after': after[name]['StartedAt']}
            for name in targets if before[name]['StartedAt'] != after[name]['StartedAt']}


def wait_for_restart(snapshot, victim, previous_start, report, timeout=75):
    deadline = time.monotonic() + timeout
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError(f'{victim} was not restarted within {timeout} seconds')
        try:
            recovered = snapshot([victim], timeout=min(30, remaining))[victim]
        except subprocess.TimeoutExpired:
            report['inspect_timeout_count'] += 1
            print('Docker inspection timed out; retrying within the recovery deadline', flush=True)
            continue
        if recovered['Running'] and recovered['StartedAt'] != previous_start:
            return
        time.sleep(min(1, max(0, deadline - time.monotonic())))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--no-build', action='store_true')
    parser.add_argument('--monitor-image', help='Override the image built from monitor/Dockerfile.')
    arguments = parser.parse_args()
    base = ['docker', 'compose', '-f', str(ROOT / 'docker-compose.yaml')]
    config = json.loads(command(base + ['config', '--format', 'json']))
    if not arguments.no_build:
        command(base + ['build', 'monitor_0'], timeout=600)
    image = arguments.monitor_image or config['services']['monitor_0'].get('image', config['name'] + '-monitor_0')
    project = 'tpmonitorcheck' + uuid.uuid4().hex[:12]
    output = ROOT / '.artifacts' / 'monitor-check' / project
    output.mkdir(parents=True)
    services, workers, monitors = fixture(config, project, image)
    owned = {name: service['container_name'] for name, service in services.items()}
    path = output / 'compose.json'
    path.write_text(json.dumps({'services': services}, indent=2))
    compose = ['docker', 'compose', '-p', project, '-f', str(path)]
    report = {'project': project, 'passed': False, 'workers': len(workers), 'monitors': len(monitors),
              'inspect_timeout_count': 0,
              'worker_fixture': 'production HeartbeatServer only',
              'settings': {'ping_interval': 1, 'missed_pings': 10, 'grace_seconds': 30, 'restart_cap': 2},
              'phases': {}}
    started, paused, stopped_supervisors = False, None, False
    print(f'Monitor smoke: {len(workers)} workers + {len(monitors)} monitors; artifacts: {output}', flush=True)

    def snapshot(targets=None, timeout=30):
        names = list(services) if targets is None else list(targets)
        states = json.loads(command(['docker', 'inspect', *[owned[name] for name in names]], timeout=timeout))
        return {name: state['State'] for name, state in zip(names, states)}

    def logs():
        return command(compose + ['logs', '--no-color', *monitors], timeout=30)

    def wait(seconds, label):
        print(f'{label}: observing for {seconds}s', flush=True)
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            time.sleep(min(10, max(0, deadline - time.monotonic())))
            print(f'{label}: {max(0, deadline - time.monotonic()):.0f}s remaining', flush=True)

    def record(label, before, expected_worker_actions, expected_worker_changes):
        after, text = snapshot(), logs()
        actions = admissions(text)
        changes = started_changes(before, after, workers)
        observed_worker_actions = {name: count for name, count in actions.items() if name in workers}
        report['phases'][label] = {
            'admitted_actions_total': dict(actions), 'admitted_worker_actions_total': observed_worker_actions,
            'worker_started_at_changes': changes,
            'monitor_started_at_changes': started_changes(before, after, monitors),
            'warning_lines_total': len(re.findall(r'\bWARNING\b', text)),
            'error_lines_total': len(re.findall(r'\bERROR\b|Traceback \(most recent call last\)', text)),
        }
        (output / f'{label}-monitors.log').write_text(text)
        (output / f'{label}-states.json').write_text(json.dumps(after, indent=2))
        assert all(state['Running'] for state in after.values()), f'{label}: a fixture container is not running'
        assert observed_worker_actions == expected_worker_actions, f'{label}: worker admissions {observed_worker_actions}'
        assert set(changes) == set(expected_worker_changes), f'{label}: unexpected worker process changes {changes}'
        assert not report['phases'][label]['error_lines_total'], f'{label}: unexpected monitor errors'
        print(f'{label}: worker admissions={observed_worker_actions}; worker process changes={list(changes)}', flush=True)
        return after

    try:
        started = True
        command(compose + ['up', '-d', '--no-build'], timeout=240)
        initial = snapshot()
        (output / 'initial-states.json').write_text(json.dumps(initial, indent=2))
        # Exceeds the complete startup grace plus normal failure window.
        wait(44, 'cold-start and steady-state')
        stable = record('steady', initial, {}, [])
        assert not admissions(logs()), 'A healthy monitor was restarted during cold start or steady state'
        assert not started_changes(initial, stable, monitors), 'A healthy monitor process changed during steady state'
        leader = monitors[-1]
        assert f'Grupo Bully: lider elegido: {leader}' in logs(), 'Highest-priority monitor was not elected'

        paused = owned[leader]
        command(['docker', 'kill', '--signal', 'STOP', paused])
        wait(12, 'paused monitor beyond heartbeat timeout')
        command(['docker', 'kill', '--signal', 'CONT', paused])
        paused = None
        wait(44, 'monitor resumed')
        stable = record('monitor-resumed', stable, {}, [])

        victim = workers[0]
        command(['docker', 'stop', '-t', '3', owned[victim]], timeout=15)
        print(f'Stopped {victim}; waiting for monitor recovery', flush=True)
        wait_for_restart(snapshot, victim, stable[victim]['StartedAt'], report)
        wait(44, 'worker recovered')
        stable = record('worker-recovered', stable, {victim: 1}, [victim])

        before_shutdown = admissions(logs())
        stop_supervisors(compose, services)
        stopped_supervisors = True
        command(compose + ['stop', '-t', '5', *workers], timeout=90)
        final_logs = logs()
        final_states = snapshot()
        report['phases']['shutdown'] = {
            'new_admitted_actions': dict(admissions(final_logs) - before_shutdown),
            'worker_started_at_changes': started_changes(stable, final_states, workers),
            'all_stopped': all(not state['Running'] for state in final_states.values()),
        }
        (output / 'shutdown-monitors.log').write_text(final_logs)
        assert admissions(final_logs) == before_shutdown, 'Shutdown admitted a new restart'
        assert not started_changes(stable, final_states, workers), 'A worker restarted during shutdown'
        assert report['phases']['shutdown']['all_stopped'], 'Some fixture containers survived ordered shutdown'
        report['passed'] = True
    except Exception as error:
        report['error'] = str(error)
        print(f'Monitor smoke failed: {error}', flush=True)
    finally:
        if started:
            try:
                (output / 'workers.log').write_text(command(compose + ['logs', '--no-color', *workers], timeout=30))
            except Exception as error:
                report['worker_log_error'] = str(error)
            try:
                if paused is not None:
                    command(['docker', 'kill', '--signal', 'CONT', paused], check=False)
                if not stopped_supervisors:
                    stop_supervisors(compose, services)
                (output / 'monitors.log').write_text(logs())
                command(compose + ['down', '--volumes', '--remove-orphans', '--timeout', '5'], timeout=180)
                report['cleanup_completed'] = True
            except Exception as error:
                report.update(cleanup_completed=False, cleanup_error=str(error), passed=False)
        (output / 'report.json').write_text(json.dumps(report, indent=2))
        print(f"{'PASS' if report['passed'] else 'FAIL'}: {output / 'report.json'}", flush=True)
    return 0 if report['passed'] else 1


if __name__ == '__main__':
    raise SystemExit(main())
