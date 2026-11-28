import json
import os
import re
import subprocess
from pathlib import Path

from tests.monitor_runtime import RestartTargets, monitor_targets


GROUP_QUEUES = {"classifier": "clasificacion", "filter_biography": "bio", "image_downloader": "imagenes",
                "text_processor": "texto"}
CONTROL_GROUPS = {"classifier": "control_clasificador", "filter_biography": "control_filter_biography",
                  "image_downloader": "control_image_downloader", "text_processor": "control_text_processor"}
SHARDED_QUEUES = {"word_counter": ("palabras",), "average": ("promedio",),
                  "comparator": ("comparacion", "promedio_final"), "join_q3": ("join_q3",), "top20": ("top20",)}


def count_group(services, group):
    return sum(name.startswith(group + "_") for name in services)


def mount_target(volume):
    return volume.get("target") if isinstance(volume, dict) else volume.split(":")[1]


def monitor_dependencies(environment, *, rabbitmq=False):
    dependencies = {name.strip(): {'condition': 'service_started'}
                    for name in environment['WATCHED_NODES'].split(',') if name.strip()}
    if rabbitmq:
        dependencies['rabbitmq'] = {'condition': 'service_healthy'}
    return dependencies


def isolate_state(services, run_directory):
    for name, service in services.items():
        if name.startswith('image_cache_'):
            directory = Path(run_directory) / 'state' / 'q2_cache'
            directory.mkdir(parents=True, exist_ok=True)
            service['volumes'] = [volume for volume in service.get('volumes', [])
                                  if mount_target(volume) != '/data/cache']
            service['volumes'].append(f'{directory}:/data/cache')
            service['user'] = f'{os.getuid()}:{os.getgid()}'
        if any(name.startswith(group + "_") for group in (*GROUP_QUEUES, *SHARDED_QUEUES)):
            directory = Path(run_directory) / "state" / name
            directory.mkdir(parents=True, exist_ok=True)
            service["volumes"] = [volume for volume in service.get("volumes", []) if mount_target(volume) != "/data"]
            service["volumes"].append(f"{directory}:/data")
            service["user"] = f"{os.getuid()}:{os.getgid()}"


def isolate_restart_targets(services, project):
    """Keep Compose DNS names, but only let monitors restart this test's containers."""
    if not re.fullmatch(r'[a-z][a-z0-9_-]*', project):
        raise ValueError('Invalid isolated Compose project')
    if 'chaos_monkey' in services:
        raise ValueError('Isolated integration tests must disable chaos_monkey')
    wrapper = Path(__file__).resolve().with_name('monitor_runtime.py')
    for name, service in services.items():
        service['container_name'] = f'{project}-{name}'
        if not name.startswith('monitor_'):
            continue
        environment = service['environment']
        targets = monitor_targets(environment)
        missing = targets - services.keys()
        if missing:
            raise ValueError(f'Monitor targets absent from isolated fixture: {sorted(missing)}')
        environment['TEST_COMPOSE_PROJECT'] = project
        environment['TEST_RESTART_TARGETS'] = json.dumps({target: f'{project}-{target}' for target in sorted(targets)})
        RestartTargets(environment)
        service['volumes'] = [volume for volume in service.get('volumes', [])
                              if mount_target(volume) != '/test_monitor.py']
        service['volumes'].append(f'{wrapper}:/test_monitor.py:ro')
        service['entrypoint'] = ['python3', '/test_monitor.py']


def stop_supervisors(compose, services):
    """Do not tear down workers if their supervisors could not be stopped."""
    groups = [([name for name in services if name == 'chaos_monkey'], 10),
              ([name for name in services if name.startswith('monitor_')], 35)]
    for names, seconds in groups:
        if names:
            subprocess.run([*compose, 'stop', '-t', str(seconds), *sorted(names)],
                           check=True, timeout=seconds + 15)


def expected_consumers(services):
    expected = {queue: count_group(services, group) for group, queue in GROUP_QUEUES.items() if count_group(services, group)}
    if "gateway" in services:
        expected["resultados.0"] = 1
    if count_group(services, 'image_cache'):
        expected['q2_cache_requests'] = 1
    for group, queues in SHARDED_QUEUES.items():
        for index in range(count_group(services, group)):
            expected.update({f"{queue}.{index}": 1 for queue in queues})
    for group, exchange in CONTROL_GROUPS.items():
        for index in range(count_group(services, group)):
            expected[f"{exchange}.{index}"] = 1
    return expected


def expected_controls(services):
    return {exchange: count_group(services, group) for group, exchange in CONTROL_GROUPS.items() if count_group(services, group)}
