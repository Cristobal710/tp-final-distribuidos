"""Test-only crash barriers and loopback names for real worker subprocesses."""
import json
import os
from pathlib import Path
import socket
import threading

NODE = os.environ.get('Q2_TEST_NODE', '')
PHASE = os.environ.get('Q2_CRASH_PHASE', '')
MARKER = os.environ.get('Q2_CRASH_MARKER')
TRACE = os.environ.get('Q2_CRASH_TRACE')
LOCK = threading.Lock()


def address(name):
    if isinstance(name, str) and name.startswith('image_cache_'):
        return '127.0.0.' + str(2 + int(name.rsplit('_', 1)[1]))
    if name == 'image_downloader_0':
        return '127.0.0.1'
    return name


def trace(event, **fields):
    if TRACE:
        with LOCK, open(TRACE, 'a') as target:
            target.write(json.dumps(dict(event=event, **fields)) + '\n')
            target.flush()
            os.fsync(target.fileno())


def barrier(name):
    if PHASE == name and MARKER:
        Path(MARKER).write_text(name)
        threading.Event().wait()


if NODE:
    original_getaddrinfo = socket.getaddrinfo

    def getaddrinfo(host, *args, **kwargs):
        return original_getaddrinfo(address(host), *args, **kwargs)

    socket.getaddrinfo = getaddrinfo
    from common.election.transport import UdpTransport
    from common.heartbeat import HeartbeatServer
    udp_init = UdpTransport.__init__
    heartbeat_init = HeartbeatServer.__init__

    def init_udp(self, port, host='', **kwargs):
        kwargs['resolve'] = lambda name: socket.gethostbyname(address(name))
        return udp_init(self, port, host=host or address(NODE), **kwargs)

    def init_heartbeat(self, port, host=''):
        return heartbeat_init(self, port, host=host or address(NODE))

    UdpTransport.__init__ = init_udp
    HeartbeatServer.__init__ = init_heartbeat

    from common.storage import JsonlRecoveryLog
    from common.protocol import image_stream, q2_stream
    from common.middleware import MessageMiddlewareQueueRabbitMQ, MessageMiddlewareMarkerRabbitMQ
    append = JsonlRecoveryLog.append
    queue_send = MessageMiddlewareQueueRabbitMQ.send
    marker_send = MessageMiddlewareMarkerRabbitMQ.send
    send_file, receive_file = image_stream.send_file, image_stream.receive_file

    def append_record(self, client_id, record):
        kind = record.get('type', record.get('event'))
        barrier('before_' + kind)
        append(self, client_id, record)
        trace('commit', record=kind, client_id=client_id, job_id=record.get('job_id'))
        barrier('after_' + kind)

    def publish(self, body):
        queue_send(self, body)
        if q2_stream.is_frame(body):
            kind, descriptor, _, index = q2_stream.decode_frame(body)
            trace('publish', kind=kind, client_id=descriptor['client_id'], job_id=descriptor['job_id'], index=index)

    def publish_marker(self, body):
        marker_send(self, body)
        kind, descriptor, _, _ = q2_stream.decode_frame(body)
        trace('publish', kind=kind, client_id=descriptor['client_id'], job_id=descriptor['job_id'])

    def transfer_send(*args, **kwargs):
        if NODE.startswith('image_cache_'):
            barrier('cache_get_stream')
        return send_file(*args, **kwargs)

    def transfer_receive(*args, **kwargs):
        if NODE.startswith('image_cache_'):
            barrier('cache_set_stream')
        return receive_file(*args, **kwargs)

    JsonlRecoveryLog.append = append_record
    MessageMiddlewareQueueRabbitMQ.send = publish
    MessageMiddlewareMarkerRabbitMQ.send = publish_marker
    image_stream.send_file = transfer_send
    image_stream.receive_file = transfer_receive
