import copy
import json
import subprocess
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from restarter import DockerRestarter
from tests import monitor_runtime
from tests.monitor_runtime import RestartTargets
from tests.runtime_config import isolate_restart_targets, monitor_dependencies, stop_supervisors
from tests.run_monitor_check import WORKER, admissions, fixture as heartbeat_fixture, started_changes, wait_for_restart


def fixture():
    services = {'classifier_0': {}, 'image_cache_0': {}, 'rabbitmq': {}}
    for index in range(3):
        services[f'monitor_{index}'] = {
            'environment': {'MONITOR_ID': str(index), 'MONITOR_AMOUNT': '3',
                            'WATCHED_NODES': 'classifier_0,image_cache_0'},
            'volumes': ['/var/run/docker.sock:/var/run/docker.sock'],
        }
    return services


class MonitorIsolationTests(unittest.TestCase):
    def setUp(self):
        self.services = fixture()
        isolate_restart_targets(self.services, 'tptest-123abc')
        self.environment = self.services['monitor_0']['environment']

    def test_fixture_maps_workers_and_implicit_monitor_peers(self):
        for name, service in self.services.items():
            self.assertEqual(service['container_name'], f'tptest-123abc-{name}')
            if name.startswith('monitor_'):
                environment = service['environment']
                self.assertEqual(environment['WATCHED_NODES'], 'classifier_0,image_cache_0')
                mapping = json.loads(environment['TEST_RESTART_TARGETS'])
                self.assertEqual(set(mapping), {'classifier_0', 'image_cache_0'} |
                                 ({'monitor_0', 'monitor_1', 'monitor_2'} - {name}))
                for logical, actual in mapping.items():
                    self.assertEqual(actual, self.services[logical]['container_name'])
                self.assertEqual(service['entrypoint'], ['python3', '/test_monitor.py'])
                self.assertIn('/var/run/docker.sock:/var/run/docker.sock', service['volumes'])
                self.assertTrue(any(volume.endswith(':/test_monitor.py:ro') for volume in service['volumes']))
            else:
                self.assertNotIn('entrypoint', service)

    def test_separate_projects_have_no_shared_actual_targets(self):
        other = fixture()
        isolate_restart_targets(other, 'tptest-456def')
        self.assertTrue({service['container_name'] for service in self.services.values()}.isdisjoint(
            service['container_name'] for service in other.values()))

    def test_http_requests_only_use_isolated_allowlisted_names(self):
        class IsolatedRestarter(DockerRestarter):
            pass

        RestartTargets(self.environment).install(IsolatedRestarter)
        connection = Mock()
        connection.getresponse.return_value.status = 204
        connect = Mock(return_value=connection)
        restarter = IsolatedRestarter('/unused.sock', connect=connect)
        for target in ('classifier_0', 'image_cache_0', 'monitor_1', 'monitor_2'):
            restarter.restart(target)
            connection.request.assert_called_with(
                'POST', f'/containers/tptest-123abc-{target}/restart?t=0')
        self.assertEqual(connect.call_count, 4)
        for target in ('gateway', 'monitor_0', 'classifier_99', 'tptest-123abc-classifier_0', '../classifier_0'):
            with self.subTest(target=target), self.assertRaises(ValueError):
                restarter.restart(target)
        self.assertEqual(connect.call_count, 4, 'Rejected targets must never open the Docker socket')

    def test_mapping_rejects_production_other_project_and_misrouted_names(self):
        for actual in ('classifier_0', 'otherproject-classifier_0', 'tptest-123abc-image_cache_0'):
            with self.subTest(actual=actual):
                environment = self.environment.copy()
                mapping = json.loads(environment['TEST_RESTART_TARGETS'])
                mapping['classifier_0'] = actual
                environment['TEST_RESTART_TARGETS'] = json.dumps(mapping)
                with self.assertRaises(ValueError):
                    RestartTargets(environment)

    def test_mapping_must_include_peers_and_must_not_include_extra_targets(self):
        for change in ('missing_peer', 'extra_worker'):
            with self.subTest(change=change):
                environment = self.environment.copy()
                mapping = json.loads(environment['TEST_RESTART_TARGETS'])
                if change == 'missing_peer':
                    del mapping['monitor_2']
                else:
                    mapping['gateway'] = 'tptest-123abc-gateway'
                environment['TEST_RESTART_TARGETS'] = json.dumps(mapping)
                with self.assertRaises(ValueError):
                    RestartTargets(environment)

    def test_missing_fixture_targets_fail_before_startup(self):
        for missing in ('classifier_0', 'monitor_2'):
            with self.subTest(missing=missing):
                services = fixture()
                del services[missing]
                with self.assertRaises(ValueError):
                    isolate_restart_targets(services, 'tptest-123abc')

    def test_chaos_is_rejected_without_a_safe_target_boundary(self):
        services = fixture()
        services['chaos_monkey'] = {'environment': {'CHAOS_TARGETS': 'classifier_0'}}
        with self.assertRaises(ValueError):
            isolate_restart_targets(services, 'tptest-123abc')

    def test_invalid_project_rejected(self):
        for project in ('', '../production', 'bad/project', 'white space'):
            with self.subTest(project=project), self.assertRaises(ValueError):
                isolate_restart_targets(fixture(), project)

    def test_wrapper_does_not_start_production_main_on_invalid_config(self):
        with patch.dict(monitor_runtime.os.environ, {}, clear=True), patch.object(monitor_runtime.runpy, 'run_path') as run:
            with self.assertRaises(KeyError):
                monitor_runtime.main()
        run.assert_not_called()

    def test_optional_pong_trace_preserves_handling_and_logs_each_target_once(self):
        class FakeMonitor:
            handle = Mock(return_value='handled')
            _submit_restart = Mock(return_value=None)

        original = FakeMonitor.handle
        monitor_runtime.install_heartbeat_trace(FakeMonitor)
        monitor = FakeMonitor()
        messages = [b'PING worker_0:1', b'PONG worker_0:1 ok', b'PONG worker_0:2 ok', b'PONG worker_1:1 ok']
        with patch('tests.monitor_runtime.time.time', return_value=123), patch('builtins.print') as output:
            for message in messages:
                self.assertEqual(monitor.handle(message, ('127.0.0.1', 9000)), 'handled')
        self.assertEqual(original.call_count, len(messages))
        self.assertEqual([call.args[0] for call in output.call_args_list], [
            'test_heartbeat first_pong target=worker_0 time=123.000000',
            'test_heartbeat first_pong target=worker_1 time=123.000000'])

    def test_optional_trace_records_dns_once_after_restart_admission(self):
        future = object()

        class FakeMonitor:
            handle = Mock()
            _submit_restart = Mock(side_effect=[None, future, future])
            _transport = SimpleNamespace(_lock=threading.Lock(), _addresses={'worker_0': '172.20.0.3'},
                                         _resolving=set(), _resolved_at={'worker_0': 5})
            _last_seen = {}
            _clock = staticmethod(lambda: 12)

        monitor_runtime.install_heartbeat_trace(FakeMonitor)
        monitor = FakeMonitor()
        with patch('tests.monitor_runtime.time.time', return_value=123), patch('builtins.print') as output:
            self.assertIsNone(monitor._submit_restart('worker_0', 'leadership'))
            output.assert_not_called()
            self.assertIs(monitor._submit_restart('worker_0', 'leadership'), future)
            self.assertIs(monitor._submit_restart('worker_0', 'leadership'), future)
        output.assert_called_once_with('test_heartbeat restart_dns target=worker_0 address=172.20.0.3 '
                                       'resolving=False resolved_age=7 last_seen=None time=123.000000', flush=True)

    def test_cleanup_stops_chaos_then_monitors_with_separate_budget(self):
        services = copy.deepcopy(self.services)
        services['chaos_monkey'] = {}
        compose = ['docker', 'compose', '-p', 'tptest-123abc', '-f', '/test/compose.json']
        with patch('tests.runtime_config.subprocess.run') as run:
            stop_supervisors(compose, services)
        self.assertEqual(run.call_args_list[0].args[0], compose + ['stop', '-t', '10', 'chaos_monkey'])
        self.assertEqual(run.call_args_list[1].args[0], compose +
                         ['stop', '-t', '35', 'monitor_0', 'monitor_1', 'monitor_2'])
        self.assertEqual(run.call_args_list[1].kwargs, {'check': True, 'timeout': 50})

    def test_cleanup_failure_propagates_before_worker_teardown(self):
        with patch('tests.runtime_config.subprocess.run',
                   side_effect=subprocess.CalledProcessError(1, ['docker', 'compose', 'stop'])) as run:
            with self.assertRaises(subprocess.CalledProcessError):
                stop_supervisors(['docker', 'compose'], self.services)
        self.assertEqual(run.call_count, 1)


class MonitorSmokeChecks(unittest.TestCase):
    def test_full_scale_fixture_preserves_membership_without_production_mounts(self):
        workers = [f'worker_{index}' for index in range(48)]
        configured = {name: {} for name in workers}
        for index in range(3):
            configured[f'monitor_{index}'] = {
                'environment': {'MONITOR_ID': str(index), 'MONITOR_AMOUNT': '3',
                                'WATCHED_NODES': ','.join(workers)}}
        services, observed_workers, monitors = heartbeat_fixture(
            {'services': configured}, 'tpsmoke-123', 'monitor:test')
        self.assertEqual(observed_workers, workers)
        self.assertEqual(monitors, ['monitor_0', 'monitor_1', 'monitor_2'])
        self.assertEqual(len(services), 51)
        for name in workers:
            self.assertNotIn('volumes', services[name])
            self.assertEqual(services[name]['environment']['HEARTBEAT_NAME'], name)
        for name in monitors:
            mapping = json.loads(services[name]['environment']['TEST_RESTART_TARGETS'])
            self.assertEqual(len(mapping), 50)
            self.assertTrue(all(actual == services[logical]['container_name'] for logical, actual in mapping.items()))
            self.assertEqual(services[name]['depends_on'],
                             {worker: {'condition': 'service_started'} for worker in workers})

    def test_worker_trace_preserves_named_heartbeat_filtering(self):
        from common.heartbeat import heartbeat_server

        namespace = {}
        with patch.object(heartbeat_server, 'pong_reply', heartbeat_server.pong_reply), \
                patch('common.heartbeat.HeartbeatServer'), patch('signal.signal'), \
                patch('threading.Event'), patch('builtins.print') as output:
            exec(WORKER, namespace)
            output.reset_mock()
            reply = namespace['traced_reply']
            self.assertIsNone(reply(b'PING worker_1:1', 'ok', 'worker_0'))
            output.assert_not_called()
            self.assertEqual(reply(b'PING worker_0:1', 'ok', 'worker_0'), b'PONG worker_0:1 ok')
            self.assertEqual(reply(b'PING worker_0:2', 'ok', 'worker_0'), b'PONG worker_0:2 ok')
            output.assert_called_once()

    def test_narrow_monitor_dependencies_follow_reduced_membership_and_keep_broker_health(self):
        environment = {'WATCHED_NODES': 'classifier_0, image_cache_0', 'MONITOR_AMOUNT': '3'}
        self.assertEqual(monitor_dependencies(environment, rabbitmq=True), {
            'classifier_0': {'condition': 'service_started'},
            'image_cache_0': {'condition': 'service_started'},
            'rabbitmq': {'condition': 'service_healthy'},
        })

    def test_smoke_counts_admission_actions_separately_from_other_warnings(self):
        logs = ('WARNING Monitor 2: reinicio admitido para classifier_0 (sin PONG 10.2s)\n'
                'WARNING Monitor 2: reinicio de classifier_0 resultado desconocido\n'
                'INFO Monitor 2: reinicio confirmado para classifier_0 en 0.1s; gracia 30.0s\n'
                'WARNING unrelated warning\n')
        self.assertEqual(admissions(logs), {'classifier_0': 1})

    def test_stopped_state_does_not_count_as_a_process_restart(self):
        before = {'worker_0': {'StartedAt': 'first', 'Running': True}}
        stopped = {'worker_0': {'StartedAt': 'first', 'Running': False}}
        restarted = {'worker_0': {'StartedAt': 'second', 'Running': True}}
        self.assertEqual(started_changes(before, stopped, before), {})
        self.assertEqual(set(started_changes(before, restarted, before)), {'worker_0'})

    def test_recovery_poll_tolerates_one_inspect_timeout_then_recovers(self):
        now = [0]
        calls = []
        report = {'inspect_timeout_count': 0}

        def snapshot(targets, timeout):
            calls.append((targets, timeout))
            if len(calls) == 1:
                now[0] += timeout
                raise subprocess.TimeoutExpired(['docker', 'inspect'], timeout)
            return {'worker_0': {'Running': True, 'StartedAt': 'new-start'}}

        with patch('tests.run_monitor_check.time.monotonic', side_effect=lambda: now[0]):
            wait_for_restart(snapshot, 'worker_0', 'old-start', report)
        self.assertEqual(calls, [(['worker_0'], 30), (['worker_0'], 30)])
        self.assertEqual(report['inspect_timeout_count'], 1)

    def test_recovery_poll_caps_repeated_inspect_timeouts_at_overall_deadline(self):
        now = [0]
        budgets = []
        report = {'inspect_timeout_count': 0}

        def snapshot(targets, timeout):
            budgets.append(timeout)
            now[0] += timeout
            raise subprocess.TimeoutExpired(['docker', 'inspect'], timeout)

        with patch('tests.run_monitor_check.time.monotonic', side_effect=lambda: now[0]):
            with self.assertRaises(TimeoutError):
                wait_for_restart(snapshot, 'worker_0', 'old-start', report)
        self.assertEqual(budgets, [30, 30, 15])
        self.assertEqual(now[0], 75)
        self.assertEqual(report['inspect_timeout_count'], 3)


if __name__ == '__main__':
    unittest.main()
