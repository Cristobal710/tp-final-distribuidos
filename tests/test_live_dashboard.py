import copy
import unittest
from unittest.mock import patch

from src.tools.compose.generate_compose import COUNT_KEYS
from src.tools.live_dashboard.collector import Collector, DockerReader
from src.tools.live_dashboard.config import docker_defaults
from src.tools.live_dashboard.topology import build_topology, choose_observer

COUNTS = {key: 1 for key in COUNT_KEYS}
SOURCES = {name: {'ok': True, 'age_seconds': 0, 'error': None} for name in ('docker', 'monitors', 'rabbitmq')}


def leader(identifier=0, age=0):
    return {'schema_version': 1, 'instance_id': f'boot-{identifier}', 'monitor_id': identifier,
            'name': f'monitor_{identifier}', 'role': 'lider', 'leader_id': identifier,
            'snapshot_age_seconds': age, 'last_tick_age_seconds': age, 'ping_interval_seconds': 1,
            'leadership_age_seconds': 1, 'timeout_seconds': 10, 'stopping': False,
            'nodes': {'classifier_0': {'state': 'ok', 'heartbeat_age_seconds': 1,
                      'observed_in_generation': True, 'grace_remaining_seconds': 0, 'restart_pending': False}}}


def container(name, state='running', env=None):
    return {'service': name, 'id': name, 'name': name, 'env': env or {}, 'addresses': ['172.18.0.3'],
            'state': {'Status': state, 'Running': state == 'running', 'ExitCode': 0}}


class DashboardTopologyTests(unittest.TestCase):
    def graph(self, containers=None, queues=None, reports=None, sources=None, counts=None):
        return build_topology(counts or COUNTS, containers or [container('classifier_0')],
                              queues or [], reports if reports is not None else [leader()], sources or SOURCES)

    def node(self, graph, name):
        return next(n for n in graph['nodes'] if n['label'] == name)

    def test_only_fresh_uncontested_leader_is_authoritative(self):
        self.assertEqual(choose_observer([leader()])[0]['status'], 'leader')
        self.assertEqual(choose_observer([leader(age=20)])[0]['status'], 'unavailable')
        self.assertEqual(choose_observer([leader(0), leader(1)])[0]['status'], 'conflict')
        follower = leader(1) | {'role': 'seguidor', 'leader_id': 2}
        self.assertEqual(choose_observer([leader(), follower])[0]['status'], 'electing')
        self.assertEqual(choose_observer([leader()], elapsed=6)[0]['status'], 'unavailable')

    def test_no_leader_means_unknown_workers_not_container_health(self):
        graph = self.graph(reports=[])
        self.assertEqual(self.node(graph, 'classifier_0')['status'], 'unknown')

    def test_recovery_unresponsive_grace_and_container_states(self):
        report = leader()
        report['nodes']['classifier_0']['state'] = 'recuperando'
        self.assertEqual(self.node(self.graph(reports=[report]), 'classifier_0')['status'], 'recovering')
        report['nodes']['classifier_0']['heartbeat_age_seconds'] = 20
        self.assertEqual(self.node(self.graph(reports=[report]), 'classifier_0')['status'], 'unresponsive')
        report['nodes']['classifier_0'].update(observed_in_generation=False, grace_remaining_seconds=30)
        self.assertEqual(self.node(self.graph(reports=[report]), 'classifier_0')['status'], 'warming_up')
        report['nodes']['classifier_0']['grace_remaining_seconds'] = 0
        report['leadership_age_seconds'] = 40
        self.assertEqual(self.node(self.graph(reports=[report]), 'classifier_0')['status'], 'unresponsive')
        self.assertEqual(self.node(self.graph(containers=[container('classifier_0', 'exited')]), 'classifier_0')['status'], 'exited')
        paused = container('classifier_0')
        paused['state']['Paused'] = True
        self.assertEqual(self.node(self.graph(containers=[paused]), 'classifier_0')['status'], 'paused')

    def test_monitor_probe_window_does_not_report_worker_failure(self):
        report = leader()
        report['nodes']['classifier_0']['heartbeat_age_seconds'] = 30
        report['probe_remaining_seconds'] = 8
        node = self.node(self.graph(reports=[report]), 'classifier_0')
        self.assertEqual(node['status'], 'unknown')
        self.assertEqual(node['details']['probe_remaining_seconds'], 8)

    def test_queue_backlog_is_not_empty_and_outages_keep_counts_stale(self):
        queue = {'name': 'clasificacion', 'vhost': '/', 'state': 'running', 'messages_ready': 7,
                 'messages_unacknowledged': 2, 'messages': 9, 'consumers': 0}
        node = self.node(self.graph(queues=[queue]), 'clasificacion')
        self.assertEqual(node['status'], 'no_consumers')
        self.assertEqual(node['metrics']['total'], 9)
        sources = copy.deepcopy(SOURCES)
        sources['rabbitmq']['ok'] = False
        stale = self.node(self.graph(queues=[queue], sources=sources), 'clasificacion')
        self.assertEqual(stale['status'], 'stale')
        self.assertEqual(stale['metrics']['total'], 9)
        self.assertEqual(self.node(self.graph(), 'clasificacion')['status'], 'missing')
        queue.pop('messages')
        self.assertEqual(self.node(self.graph(queues=[queue]), 'clasificacion')['status'], 'unknown')

    def test_topology_has_shards_results_controls_tcp_and_monitor_links(self):
        graph = self.graph(counts=COUNTS | {'WORD_COUNTER_AMOUNT': 2, 'CLASSIFIER_AMOUNT': 2, 'MONITOR_AMOUNT': 2})
        ids = {n['id'] for n in graph['nodes']}
        for edge in graph['edges']:
            self.assertIn(edge['source'], ids)
            self.assertIn(edge['target'], ids)
        self.assertIn('service:classifier_1', ids)
        self.assertIn('queue:/:palabras.1', ids)
        self.assertIn('queue:/:promedio_final.0', ids)
        self.assertIn('queue:/:control_clasificador.1', ids)
        self.assertEqual({e['layer'] for e in graph['edges']}, {'data', 'control', 'tcp', 'election', 'supervision'})
        self.assertTrue(any(e['source'] == 'service:image_cache_0' and e['target'] == 'service:image_downloader_0'
                            and e['layer'] == 'tcp' for e in graph['edges']))
        self.assertTrue(any(e['source'] == 'queue:/:resultados.0' and e['target'] == 'service:gateway' for e in graph['edges']))

    def test_runtime_names_and_queue_overrides_are_used(self):
        graph = self.graph(containers=[container('classifier_0', env={'TEXT_QUEUE': 'custom-text'}),
                                       container('classifier_1'), container('client_1')])
        self.assertIn('service:client_1', {n['id'] for n in graph['nodes']})
        self.assertIn('queue:/:custom-text', {n['id'] for n in graph['nodes']})
        self.assertEqual(docker_defaults('text_processor')['WORDS_QUEUE_PREFIX'], 'palabras')
        self.assertFalse(self.node(graph, 'classifier_1')['details']['configured'])


class DashboardCollectionTests(unittest.TestCase):
    def test_failures_preserve_last_success_and_expire_leadership(self):
        now = [100]
        collector = Collector('test', clock=lambda: now[0])
        collector.collect_once('monitors', lambda: [leader()])
        self.assertEqual(collector.snapshot()['observer']['leader'], 'monitor_0')
        now[0] += 20
        self.assertEqual(collector.snapshot()['observer']['status'], 'unavailable')
        def fail():
            raise RuntimeError('fixture outage')
        collector.collect_once('monitors', fail)
        self.assertFalse(collector.snapshot()['sources']['monitors']['ok'])
        self.assertEqual(collector._read('monitors')['value'][0]['name'], 'monitor_0')

    def test_docker_filters_project_and_refreshes_addresses_after_recreation(self):
        reader = DockerReader('isolated-project')
        rows = [{'Id': 'a', 'State': 'running', 'Status': 'Up',
                 'Labels': {'com.docker.compose.service': 'monitor_0'},
                 'NetworkSettings': {'Networks': {'default': {'IPAddress': '172.18.0.2'}}}}]
        paths = []
        def get(path):
            paths.append(path)
            if path.startswith('/containers/json'):
                return rows
            return {'Name': '/actual-monitor', 'Config': {'Env': ['MONITOR_STATUS_PORT=9101']},
                    'State': {'Status': 'running', 'Running': True}}
        with patch.object(reader, '_get', side_effect=get):
            self.assertEqual(reader.containers()[0]['addresses'], ['172.18.0.2'])
            rows[0]['Status'] = 'Up 10 seconds'
            reader.containers()
            self.assertEqual(paths.count('/containers/a/json'), 1)
            rows[0]['Id'] = 'b'
            rows[0]['NetworkSettings']['Networks']['default']['IPAddress'] = '172.18.0.4'
            self.assertEqual(reader.containers()[0]['addresses'], ['172.18.0.4'])
        self.assertIn('isolated-project', paths[0])
        self.assertIn('/containers/b/json', paths)
        self.assertEqual(set(reader._inspected), {'b'})

    def test_monitor_poll_only_uses_http_status_and_validates_identity(self):
        urls = []
        def request(url, **kwargs):
            urls.append(url)
            return leader()
        collector = Collector('test', request=request)
        collector.collect_once('docker', lambda: [container('monitor_0')])
        self.assertEqual(collector._monitors()[0]['name'], 'monitor_0')
        self.assertEqual(urls, ['http://172.18.0.3:9101/status'])
        collector.request = lambda *args, **kwargs: leader(1)
        with self.assertRaises(RuntimeError):
            collector._monitors()

    def test_queue_pagination_and_projection_use_no_message_endpoints(self):
        urls = []
        def request(url, **kwargs):
            urls.append(url)
            return {'items': [{'name': 'first' if len(urls) == 1 else 'second'}], 'page_count': 2}
        collector = Collector('test', request=request)
        self.assertEqual([q['name'] for q in collector._queues()], ['first', 'second'])
        self.assertTrue(all('/api/queues/%2F?' in url and 'columns=' in url for url in urls))
        self.assertTrue('page=2' in urls[1])
