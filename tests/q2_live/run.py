import argparse
import copy
import json
import os
import subprocess
import time
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

from tests.q2_live.inputs import prepare_inputs
from tests.runtime_config import (isolate_state, isolate_restart_targets, stop_supervisors,
                                  expected_consumers, expected_controls, monitor_dependencies)


parser = argparse.ArgumentParser(description='Exercise Q2 with real HTTP downloads and a warm file cache.')
parser.add_argument('--no-build', action='store_true', help='Use existing application images.')
parser.add_argument('--timeout', type=int, default=900, help='Maximum seconds for each phase (default: 900).')
parser.add_argument('--images', type=int, help='Try this many distinct images instead of the small subsets.')
parser.add_argument('--image-source', type=Path, default=Path('expected/q2.csv.gz'),
                    help='CSV or CSV.gz with name,url,image_url (default: expected/q2.csv.gz).')
arguments = parser.parse_args()
if arguments.timeout < 1:
    parser.error('--timeout must be positive')
if arguments.images is not None and arguments.images < 1:
    parser.error('--images must be positive')
root = Path(__file__).resolve().parents[2]
if not arguments.no_build and not (root / 'src/nodes/classifier/main.py').is_file():
    parser.error('Missing src/nodes/classifier/main.py; restore it before building, or use --no-build with existing images.')
scripts = Path(__file__).resolve().parent
run_id = datetime.now(timezone(timedelta(hours=-3))).strftime('%Y%m%d-%H%M%S') + '-' + uuid4().hex[:8]
output = root / '.artifacts/q2-live' / run_id
output.mkdir(parents=True)
input_sizes = {'client_0': 15, 'client_1': 15}
if arguments.images is not None:
    source = arguments.image_source
    if not source.is_absolute():
        source = root / source
    input_sizes = prepare_inputs(source, arguments.images, output / 'inputs')
cache = output / 'state' / 'q2_cache'
cache.mkdir(parents=True)
project = f'tpq2{run_id.replace("-", "")}'
base = json.loads(subprocess.check_output(['docker', 'compose', '-f', str(root / 'docker-compose.yaml'),
                                          'config', '--format', 'json']))
interval = float(base['services']['image_downloader_0']['environment']['DOWNLOAD_INTERVAL_SECONDS'])
names = (['rabbitmq'] + [f'{kind}_{index}' for kind in ('classifier', 'filter_biography', 'image_downloader')
                         for index in range(2)] + [f'image_cache_{index}' for index in range(3)]
         + [f'monitor_{index}' for index in range(3)])
services = {}
for name in names:
    group = name.rsplit('_', 1)[0]
    service = copy.deepcopy(base['services'].get(name, base['services'].get(group + '_0')))
    if group in ('classifier', 'filter_biography', 'image_downloader'):
        service['environment']['HEARTBEAT_NAME'] = name
        service['environment'][group.upper() + '_ID'] = name.rsplit('_', 1)[1]
        service['environment'][group.upper() + '_AMOUNT'] = '2'
    if group == 'image_cache':
        service['environment'].update(HEARTBEAT_NAME=name, IMAGE_CACHE_ID=name.rsplit('_', 1)[1], IMAGE_CACHE_AMOUNT='3',
                                      IMAGE_DOWNLOADER_AMOUNT='2')
    if group == 'monitor':
        service['environment'].update(MONITOR_ID=name.rsplit('_', 1)[1], MONITOR_AMOUNT='3',
                                      WATCHED_NODES=','.join(item for item in names if item != 'rabbitmq'
                                                            and not item.startswith('monitor_')))
        service['depends_on'] = monitor_dependencies(service['environment'], rabbitmq=True)
    service.pop('container_name', None)
    service.pop('ports', None)
    service.pop('networks', None)
    service['image'] = service.get('image', f"{base['name']}-{name}")
    if name.startswith('image_downloader'):
        service['user'] = f'{os.getuid()}:{os.getgid()}'
        service['image'] = 'tp-q2-live-downloader'
        service['environment'].update(DOWNLOAD_INTERVAL_SECONDS=str(interval),
                                      PYTHONPATH='/instrument:/app', Q2_HTTP_TRACE=f'/test_artifacts/http-{name}.jsonl')
        service['volumes'] = [f'{scripts}:/instrument:ro', f'{output}:/test_artifacts']
    services[name] = service
isolate_state(services, output)
services['driver'] = {
    'image': 'tp-q2-live-downloader', 'entrypoint': ['python3', '/instrument/driver.py'],
    'environment': {'PYTHONPATH': '/repo:/repo/src:/repo/src/gateway', 'PYTHONUNBUFFERED': '1',
                    'Q2_TEST_TIMEOUT_SECONDS': str(arguments.timeout), 'CLASSIFIER_AMOUNT': '2', 'IMAGE_DOWNLOADER_AMOUNT': '2'},
    'volumes': [f'{root}:/repo:ro', f'{scripts}:/instrument:ro', f'{output}:/test_artifacts', f'{cache}:/cache:ro'],
    'user': f'{os.getuid()}:{os.getgid()}',
    'profiles': ['test'],
}
if arguments.images is not None:
    services['driver']['environment'].update(Q2_INPUT_DIR='/test_artifacts/inputs',
                                              Q2_SUBSETS=','.join(input_sizes))
isolate_restart_targets(services, project)
compose_path = output / 'compose.json'
compose_path.write_text(json.dumps({'services': services}, indent=2))
compose = ['docker', 'compose', '-p', project, '-f', str(compose_path)]
print(f'Q2-only live test artifacts: {output}', flush=True)


def command(args, timeout=300, capture=False):
    return subprocess.run(args, check=True, text=True, timeout=timeout,
                          stdout=subprocess.PIPE if capture else None,
                          stderr=subprocess.STDOUT if capture else None)


def trace_events():
    return {path.name: [json.loads(line) for line in path.read_text().splitlines()]
            for path in output.glob('http-*.jsonl')}


report = {'datasets': list(input_sizes), 'rows_per_dataset': 15, 'expected_q2_per_dataset': 3,
          'interval_seconds_per_worker': interval, 'passed': False}
if arguments.images is not None:
    report.update(rows_per_dataset=input_sizes, expected_q2_per_dataset=input_sizes,
                  requested_distinct_images=arguments.images, image_source=str(source),
                  input_kind='synthetic biographies using expected image URLs')
started = False
try:
    if not arguments.no_build:
        command(compose + ['build', *names], timeout=900)
    started = True
    command(compose + ['up', '-d', '--no-build', '--wait', '--wait-timeout', '180', *names], timeout=240)
    deadline = time.monotonic() + 120
    while True:
        state = command(compose + ['exec', '-T', 'rabbitmq', 'rabbitmqctl', '-q', 'list_queues', 'name', 'consumers'],
                        timeout=30, capture=True).stdout
        counts = {}
        for line in state.splitlines():
            fields = line.split('\t')
            if len(fields) == 2 and fields[1].isdigit():
                counts[fields[0]] = int(fields[1])
        bindings = command(compose + ['exec', '-T', 'rabbitmq', 'rabbitmqctl', '-q', 'list_bindings', 'source_name'],
                           timeout=30, capture=True).stdout
        bound = Counter(line.strip() for line in bindings.splitlines())
        if (all(counts.get(name) == count for name, count in expected_consumers(services).items())
                and all(bound[name] == count for name, count in expected_controls(services).items())):
            break
        if time.monotonic() >= deadline:
            raise TimeoutError(f'Q2 workers were not ready: {counts}; {bound}')
        time.sleep(2)
    print('All Q2 workers and control bindings are ready.', flush=True)
    cold = subprocess.run(compose + ['run', '--rm', '--no-deps', '-T', 'driver', 'cold'],
                          timeout=arguments.timeout + 30)
    report['cold'] = json.loads((output / 'cold/report.json').read_text())
    if cold.returncode != 0 or not report['cold']['passed']:
        raise AssertionError('Cold Q2 run failed; see cold/report.json')
    cold_events = trace_events()
    report['cold_http_requests'] = sum(event['event'] == 'start' for events in cold_events.values() for event in events)
    gaps = {}
    for name, events in cold_events.items():
        times = [event['monotonic'] for event in events if event['event'] == 'start']
        gaps[name] = [b - a for a, b in zip(times, times[1:])]
    report['request_gaps_seconds'] = gaps
    report['throttle_passed'] = all(gap >= max(0, interval - 0.05) for intervals in gaps.values() for gap in intervals)
    cache_check = subprocess.run(compose + ['run', '--rm', '--no-deps', '-T', '--entrypoint', 'python3',
                                            'driver', '/instrument/cache_check.py'], timeout=30)
    report['cache_check'] = json.loads((output / 'warm-cache-check.json').read_text())
    if cache_check.returncode != 0 or not report['cache_check']['passed']:
        raise AssertionError('Cache reuse validation failed; see warm-cache-check.json')
    if cold.returncode == 0:
        warm = subprocess.run(compose + ['run', '--rm', '--no-deps', '-T', 'driver', 'warm'],
                              timeout=arguments.timeout + 30)
        report['warm'] = json.loads((output / 'warm/report.json').read_text())
        report['warm_http_requests'] = sum(event['event'] == 'start' for events in trace_events().values()
                                          for event in events) - report['cold_http_requests']
        observed = {}
        for item in report['cache_check']['images']:
            observed.setdefault(item['url'], set()).add((item['sha256'], item['bytes']))
        warm_match = all(tuple(row[2:]) in observed[client['image_urls'][row[1]]]
                         for client in report['warm']['clients'].values() for row in client['actual'])
        report['cache_passed'] = (report['cold_http_requests'] > 0
                                  and report['warm_http_requests'] == 0 and warm_match)
        report['passed'] = warm.returncode == 0 and report['cache_passed'] and report['throttle_passed']
    print(json.dumps(report, ensure_ascii=False, indent=2), flush=True)
except Exception as error:
    report['error'] = str(error)
    raise
finally:
    events = [event for items in trace_events().values() for event in items]
    report['http_status_counts'] = dict(Counter(str(event['status']) for event in events if 'status' in event))
    forbidden = [event for event in events if event.get('status') == 403]
    first_403 = min(forbidden, key=lambda event: event['monotonic']) if forbidden else None
    report['first_403'] = first_403
    report['http_200_responses_before_first_403'] = (sum(
        event.get('status') == 200 and event['monotonic'] < first_403['monotonic']
        for event in events) if first_403 else None)
    report['downloaded_images_cold'] = sum(len(client['actual'])
        for client in report.get('cold', {}).get('clients', {}).values())
    report['retry_after_headers'] = sorted({event['retry_after'] for event in events if event.get('retry_after')})
    report['test_deadline_seconds'] = arguments.timeout
    if started:
        try:
            logs = subprocess.run(compose + ['logs', '--no-color'], text=True, stdout=subprocess.PIPE,
                                  stderr=subprocess.STDOUT, timeout=60)
            (output / 'containers.log').write_text(logs.stdout)
        finally:
            try:
                stop_supervisors(compose, services)
                cleanup = subprocess.run(compose + ['down', '--volumes', '--remove-orphans', '--timeout', '5'],
                                         timeout=180, check=False)
                report['cleanup_completed'] = cleanup.returncode == 0
            except (subprocess.TimeoutExpired, subprocess.CalledProcessError) as error:
                report['cleanup_completed'] = False
                report['cleanup_error'] = str(error)
            report['passed'] = report['passed'] and report['cleanup_completed']
    (output / 'report.json').write_text(json.dumps(report, ensure_ascii=False, indent=2))
    print(f'Report saved: {output / "report.json"}', flush=True)

raise SystemExit(0 if report['passed'] else 1)
