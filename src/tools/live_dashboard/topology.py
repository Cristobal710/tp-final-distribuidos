"""Configured routes, enriched with current observations, never message probes."""
import math

from ..compose.generate_compose import NODES
from .config import docker_defaults

STAGES = {
    'client': (0, 0), 'gateway': (300, 0), 'rabbitmq': (300, -900),
    'classifier': (900, 0), 'filter_biography': (1500, -600),
    'image_downloader': (2100, -600), 'image_cache': (2700, -600),
    'text_processor': (1500, 400), 'word_counter': (2100, 400),
    'join_q3': (2700, 200), 'top20': (2700, 950),
    'average': (2100, 1700), 'comparator': (2700, 1700), 'monitor': (1500, -1500),
}
QUEUE_POSITIONS = {
    'clasificacion': (600, 0), 'bio': (1200, -600), 'texto': (1200, 400),
    'imagenes': (1800, -600), 'q2_cache_requests': (2400, -600),
    'palabras': (1800, 400), 'join_q3': (2400, 200), 'top20': (2400, 950),
    'promedio': (1800, 1700), 'comparacion': (2400, 1400),
    'promedio_final': (2400, 2000), 'resultados': (300, -450),
}
WORKERS = {name for name, _, _ in NODES}


def number(value, default=0):
    try:
        result = float(value)
        return result if math.isfinite(result) and result >= 0 else default
    except (ValueError, TypeError):
        return default


def choose_observer(reports, elapsed=0):
    """Only one fresh leader can be authoritative for worker observations."""
    fresh = []
    for report in reports:
        limit = max(5, 3 * number(report.get('ping_interval_seconds'), 1))
        if (not report.get('stopping') and
                number(report.get('snapshot_age_seconds'), math.inf) + elapsed <= limit and
                number(report.get('last_tick_age_seconds'), math.inf) + elapsed <= limit):
            fresh.append(report)
    leaders = [r for r in fresh if r.get('role') == 'lider' and r.get('leader_id') == r.get('monitor_id')]
    if len(leaders) > 1:
        return {'status': 'conflict', 'leader': None, 'detail': 'Multiple monitors report leadership.'}, None
    if not leaders:
        status = 'electing' if fresh else 'unavailable'
        detail = 'Waiting for a fresh elected monitor.' if fresh else 'No fresh monitor-loop observations available.'
        return {'status': status, 'leader': None, 'detail': detail}, None
    leader = leaders[0]
    if any(r.get('role') == 'seguidor' and r.get('leader_id') not in (None, leader['monitor_id']) for r in fresh):
        return {'status': 'electing', 'leader': None, 'detail': 'Monitor leadership reports disagree.'}, None
    warming = any(not n.get('observed_in_generation') and not name.startswith('monitor_') and
                  (number(n.get('grace_remaining_seconds')) > elapsed or
                   number(leader.get('leadership_age_seconds')) + elapsed <= number(leader.get('timeout_seconds'), 10))
                  for name, n in leader.get('nodes', {}).items())
    return {'status': 'warming_up' if warming else 'leader', 'leader': leader['name'],
            'detail': 'Waiting for existing heartbeat cycles.' if warming else 'Using the elected monitor’s observations.'}, leader


def build_topology(counts, containers, queues, reports, sources, monitor_elapsed=0, vhost='/'):
    by_name = {c['service']: c for c in containers}
    expected = {f'{group}_{i}': group for group, _, _ in NODES
                for i in range(counts[f'{group.upper()}_AMOUNT'])}
    expected.update({f'monitor_{i}': 'monitor' for i in range(counts['MONITOR_AMOUNT'])})
    expected.update({'gateway': 'gateway', 'rabbitmq': 'rabbitmq', 'client_0': 'client'})
    configured = set(expected)
    for name, c in by_name.items():
        group = name.rsplit('_', 1)[0]
        if group in STAGES or name in STAGES:
            expected.setdefault(name, group if group in STAGES else name)
    observer, leader = choose_observer(reports if sources['monitors']['ok'] else [], monitor_elapsed)
    graph, edges, queue_nodes = {}, {}, {}
    defaults = {group: docker_defaults(group) for group in set(expected.values())}

    def env(name, key, fallback):
        return by_name.get(name, {}).get('env', {}).get(key, defaults[expected[name]].get(key, fallback))

    def service_id(name):
        return f'service:{name}'

    def edge(source, target, label, layer='data', observed=None):
        key = f'{layer}:{source}>{target}:{label}'
        edges[key] = {'id': key, 'source': source, 'target': target, 'label': label,
                      'layer': layer, 'observed': observed}

    def queue(name, family, layer='data'):
        key = f'queue:{vhost}:{name}'
        if key not in queue_nodes:
            x, y = QUEUE_POSITIONS.get(family, (3300, 0))
            if family.startswith('control_'):
                target_group = {'control_clasificador': 'classifier', 'control_filter_biography': 'filter_biography',
                                'control_text_processor': 'text_processor',
                                'control_image_downloader': 'image_downloader'}.get(family, 'monitor')
                x, y = STAGES[target_group]
                x, y = x + 220, y + 380
            shard = int(name.rsplit('.', 1)[1]) if name.rsplit('.', 1)[-1].isdigit() else 0
            queue_nodes[key] = {'id': key, 'label': name, 'kind': 'queue', 'group': f'queue:{family}',
                                'status': 'unknown', 'metrics': None, 'details': {'vhost': vhost, 'layer': layer,
                                'configured': True}, 'position': {'x': x, 'y': y + shard * 100}}
            edge(service_id('rabbitmq'), key, 'hosts', 'control')
        return key

    def consume(name, qname, family, layer='data'):
        edge(queue(qname, family, layer), service_id(name), 'consumes', layer)

    def publish(name, qname, family, layer='data', label='publishes'):
        edge(service_id(name), queue(qname, family, layer), label, layer)

    role_reports = {r.get('name'): r for r in reports}
    for name, group in expected.items():
        container = by_name.get(name)
        details = {'observation': 'container', 'container_state': None, 'exit_code': None,
                   'configured': name in configured, 'docker_stale': not sources['docker']['ok']}
        status = 'unknown'
        if sources['docker']['ok']:
            if not container:
                status = 'not_started'
            else:
                state = container.get('state', {})
                state_name = state.get('Status', 'unknown')
                details.update(container_state=state_name, exit_code=state.get('ExitCode'),
                               container_name=container.get('name'), container_id=container.get('id'),
                               started_at=state.get('StartedAt'))
                status = {'created': 'not_started', 'restarting': 'restarting', 'dead': 'exited',
                          'removing': 'exited'}.get(state_name, state_name)
                if status == 'exited' and state.get('ExitCode', 0) != 0:
                    details['failed'] = True
                if state.get('Paused'):
                    status = 'paused'
        if group in WORKERS and status not in ('paused', 'exited', 'not_started', 'restarting'):
            details['observation'] = 'monitor heartbeat'
            observation = leader.get('nodes', {}).get(name) if leader else None
            if observation:
                details.update(observation)
                details['monitor'] = leader['name']
                details['grace_remaining_seconds'] = max(0, number(observation.get('grace_remaining_seconds')) - monitor_elapsed)
                details['monitor_receive_backlog'] = leader.get('receive_backlog', False)
                details['probe_remaining_seconds'] = max(0, number(leader.get('probe_remaining_seconds')) - monitor_elapsed)
                details['heartbeat_age_seconds'] = (None if observation.get('heartbeat_age_seconds') is None else
                    observation['heartbeat_age_seconds'] + monitor_elapsed)
                if not observation.get('observed_in_generation'):
                    status = ('warming_up' if number(observation.get('grace_remaining_seconds')) > monitor_elapsed or
                              number(leader.get('leadership_age_seconds')) + monitor_elapsed <= number(leader.get('timeout_seconds'), 10)
                              else 'unresponsive')
                elif number(details['heartbeat_age_seconds'], math.inf) > number(leader.get('timeout_seconds'), 10):
                    status = 'unresponsive'
                else:
                    status = {'ok': 'responding', 'recuperando': 'recovering'}.get(observation.get('state'), 'unknown')
                if observation.get('restart_pending'):
                    status = 'restarting'
                elif status == 'unresponsive' and (details['monitor_receive_backlog'] or details['probe_remaining_seconds'] > 0):
                    status = 'unknown'
                    details['reason'] = 'Monitor is catching up or waiting for its existing probe window.'
            else:
                status = 'unknown'
                details['reason'] = 'Not in the elected monitor’s watch list.' if leader else observer['detail']
        elif group == 'monitor' and status not in ('paused', 'exited', 'not_started', 'restarting'):
            report = role_reports.get(name)
            if sources['monitors']['ok'] and report and choose_observer([report], monitor_elapsed)[0]['status'] != 'unavailable':
                status = {'lider': 'leader', 'seguidor': 'follower', 'eligiendo': 'electing'}.get(report['role'], 'unknown')
                details.update(role=report['role'], leader_id=report.get('leader_id'),
                               snapshot_age_seconds=report['snapshot_age_seconds'] + monitor_elapsed)
            else:
                status = 'stale'
        x, y = STAGES[group]
        index = int(name.rsplit('_', 1)[-1]) if name.rsplit('_', 1)[-1].isdigit() else 0
        graph[service_id(name)] = {'id': service_id(name), 'label': name, 'kind': 'service', 'group': group,
                                   'status': status, 'metrics': None, 'details': details,
                                   'position': {'x': x, 'y': y + index * 110}}

    members = lambda group: [name for name, kind in expected.items() if kind == group]
    gateways = members('gateway')
    results = [f"{env(g, 'RESULTS_QUEUE_PREFIX', 'resultados')}.{env(g, 'GATEWAY_ID', '0')}" for g in gateways]
    for name in members('client'):
        target = env(name, 'SERVER_HOST', 'gateway')
        if target in expected:
            edge(service_id(name), service_id(target), 'TCP articles', 'tcp')
            edge(service_id(target), service_id(name), 'TCP results', 'tcp')
    for name in gateways:
        publish(name, env(name, 'CLASSIFICATION_QUEUE', 'clasificacion'), 'clasificacion')
        consume(name, f"{env(name, 'RESULTS_QUEUE_PREFIX', 'resultados')}.{env(name, 'GATEWAY_ID', '0')}", 'resultados')
    input_specs = {'classifier': ('CLASSIFICATION_QUEUE', 'clasificacion'),
                   'filter_biography': ('BIO_QUEUE', 'bio'), 'image_downloader': ('IMAGES_QUEUE', 'imagenes'),
                   'image_cache': ('Q2_CACHE_REQUEST_QUEUE', 'q2_cache_requests'),
                   'text_processor': ('TEXT_QUEUE', 'texto')}
    sharded_inputs = {'word_counter': ('WORDS_QUEUE_PREFIX', 'palabras'), 'average': ('AVERAGE_QUEUE_PREFIX', 'promedio'),
                      'comparator': ('COMPARISON_QUEUE_PREFIX', 'comparacion'),
                      'join_q3': ('JOIN_Q3_QUEUE_PREFIX', 'join_q3'), 'top20': ('TOP20_QUEUE_PREFIX', 'top20')}
    for group, (key, family) in input_specs.items():
        for name in members(group):
            consume(name, env(name, key, family), family)
    for group, (key, family) in sharded_inputs.items():
        for name in members(group):
            consume(name, f"{env(name, key, family)}.{name.rsplit('_', 1)[-1]}", family)
    for name in members('comparator'):
        consume(name, f"{env(name, 'FINAL_AVERAGE_QUEUE_PREFIX', 'promedio_final')}.{name.rsplit('_', 1)[-1]}", 'promedio_final')
    for name in members('classifier'):
        publish(name, env(name, 'BIO_QUEUE', 'bio'), 'bio')
        publish(name, env(name, 'TEXT_QUEUE', 'texto'), 'texto')
    for name in members('filter_biography'):
        publish(name, env(name, 'IMAGES_QUEUE', 'imagenes'), 'imagenes')
    for name in members('image_downloader'):
        publish(name, env(name, 'Q2_CACHE_REQUEST_QUEUE', 'q2_cache_requests'), 'q2_cache_requests')
        publish(name, env(name, 'Q2_CACHE_REQUEST_QUEUE', 'q2_cache_requests'), 'q2_cache_requests', 'control', 'END marker')
    destinations = {'text_processor': [('word_counter', 'WORDS_QUEUE_PREFIX', 'palabras'),
                                       ('average', 'AVERAGE_QUEUE_PREFIX', 'promedio'),
                                       ('comparator', 'COMPARISON_QUEUE_PREFIX', 'comparacion')],
                    'word_counter': [('join_q3', 'JOIN_Q3_QUEUE_PREFIX', 'join_q3'), ('top20', 'TOP20_QUEUE_PREFIX', 'top20')],
                    'average': [('comparator', 'FINAL_AVERAGE_QUEUE_PREFIX', 'promedio_final')]}
    for group, routes in destinations.items():
        for name in members(group):
            for target_group, key, family in routes:
                for target in members(target_group):
                    publish(name, f"{env(name, key, family)}.{target.rsplit('_', 1)[-1]}", family)
    for group in ('classifier', 'filter_biography', 'image_downloader', 'join_q3', 'top20', 'comparator'):
        for name in members(group):
            for gateway in gateways:
                publish(name, f"{env(name, 'RESULTS_QUEUE_PREFIX', 'resultados')}.{env(gateway, 'GATEWAY_ID', '0')}", 'resultados')
    controls = {'classifier': 'control_clasificador', 'filter_biography': 'control_filter_biography',
                'text_processor': 'control_text_processor', 'image_downloader': 'control_image_downloader'}
    for group, family in controls.items():
        producers = members('image_cache') if group == 'image_downloader' else members(group)
        for target in members(group):
            qname = f"{env(target, 'CONTROL_EXCHANGE', family)}.{target.rsplit('_', 1)[-1]}"
            consume(target, qname, family, 'control')
            for name in producers:
                publish(name, qname, family, 'control')
    for cache in members('image_cache'):
        for downloader in members('image_downloader'):
            edge(service_id(cache), service_id(downloader), 'TCP image transfer', 'tcp')
    for group in ('image_cache', 'monitor'):
        for a in members(group):
            for b in members(group):
                if a != b:
                    edge(service_id(a), service_id(b), 'Bully election', 'election')
    for monitor in members('monitor'):
        for name, group in expected.items():
            if group in WORKERS:
                edge(service_id(monitor), service_id(name), 'existing heartbeat', 'supervision',
                     monitor == observer.get('leader') if observer.get('leader') else None)
        for peer in members('monitor'):
            if monitor != peer:
                report = role_reports.get(monitor, {})
                peer_id = int(peer.rsplit('_', 1)[-1])
                active = monitor == observer.get('leader') or report.get('leader_id') == peer_id
                edge(service_id(monitor), service_id(peer), 'existing monitor heartbeat', 'supervision',
                     active if observer.get('leader') else None)

    actual = {(q.get('vhost', vhost), q['name']): q for q in queues}
    for (queue_vhost, name), q in actual.items():
        if queue_vhost == vhost and f'queue:{vhost}:{name}' not in queue_nodes:
            key = queue(name, 'unmapped')
            queue_nodes[key]['details']['configured'] = False
            queue_nodes[key]['position']['y'] = 100 * sum(1 for n in queue_nodes.values() if not n['details']['configured'])
    for node in queue_nodes.values():
        q = actual.get((vhost, node['label']))
        if q is None:
            node['status'] = 'missing' if sources['rabbitmq']['ok'] else 'unknown'
            node['metrics'] = dict.fromkeys(('ready', 'unacknowledged', 'total', 'consumers'))
        else:
            metrics = {'ready': q.get('messages_ready'), 'unacknowledged': q.get('messages_unacknowledged'),
                       'total': q.get('messages'), 'consumers': q.get('consumers')}
            node['metrics'] = metrics
            node['details'].update(broker_state=q.get('state'), observation='RabbitMQ management',
                                   age_seconds=sources['rabbitmq']['age_seconds'])
            if not sources['rabbitmq']['ok']:
                node['status'] = 'stale'
            elif any(type(metrics[k]) is not int for k in ('ready', 'unacknowledged', 'total', 'consumers')):
                node['status'] = 'unknown'
            elif q.get('state') not in (None, 'running', 'idle'):
                node['status'] = 'unavailable'
            elif metrics['ready'] > 0 and metrics['consumers'] == 0:
                node['status'] = 'no_consumers'
            elif metrics['ready'] > 0:
                node['status'] = 'waiting'
            elif metrics['unacknowledged'] > 0:
                node['status'] = 'in_flight'
            else:
                node['status'] = 'empty'
    graph.update(queue_nodes)
    return {'observer': observer, 'nodes': list(graph.values()), 'edges': list(edges.values())}
