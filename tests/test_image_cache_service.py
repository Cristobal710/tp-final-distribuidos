import hashlib
import errno
from pathlib import Path
import queue
import socket
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

from common.heartbeat import HeartbeatServer, OK, RECOVERING
from common.protocol import cache_protocol as rpc, image_stream, q2_stream
from common.storage.image_store import file_digest
from nodes.image_cache.cache_service import ImageCacheService
from nodes.image_cache.cache_state import CacheStorage


def wait_for(predicate, seconds=5):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.01)
    raise AssertionError('Condition did not become true')


class _Consumer:
    def __init__(self, broker):
        self.broker, self.stop_event, self.callbacks = broker, threading.Event(), queue.Queue()
        self.thread_id = None

    def start_consuming(self, callback, *, can_accept):
        self.thread_id = threading.get_ident()
        while not self.stop_event.is_set():
            try:
                self.callbacks.get_nowait()()
            except queue.Empty:
                pass
            if not can_accept():
                time.sleep(0.005)
                continue
            try:
                body, received = self.broker.input.get(timeout=0.01)
            except queue.Empty:
                continue

            def ack(received=received):
                assert threading.get_ident() == self.thread_id
                received.set()

            callback(body, ack, lambda: None)

    def run_in_consumer_thread(self, callback):
        self.callbacks.put(callback)

    def stop_consuming(self):
        self.stop_event.set()

    def close(self):
        self.stop_event.set()

    def resume_consuming(self):
        pass


class _Broker:
    def __init__(self):
        self.input, self.output = queue.Queue(), queue.Queue()

    def open_consumer(self):
        return _Consumer(self)

    def publisher(self, requester):
        broker = self

        class Publisher:
            def send(self, body):
                broker.output.put(rpc.decode(body))

            def close(self):
                pass

        return Publisher()

    def send(self, request):
        received = threading.Event()
        self.input.put((rpc.encode(request) if isinstance(request, dict) else request, received))
        return received

    def reply(self, request):
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            result = self.output.get(timeout=5)
            if result['request_id'] == request['request_id']:
                return result
        raise AssertionError('No cache reply')


class ImageCacheServiceTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.volume = self.root / 'cache'
        CacheStorage.initialize(self.volume)
        self.broker = _Broker()
        self.elected = threading.Event()
        self.elected.set()
        self.source = self.root / 'source'
        self.data = b'bounded-image-bytes' * 10000
        self.source.write_bytes(self.data)
        self.digest = hashlib.sha256(self.data).hexdigest()
        self.listener = socket.socket()
        self.listener.bind(('127.0.0.1', 0))
        self.listener.listen()
        self.listener.settimeout(0.1)
        self.addCleanup(self.listener.close)
        self.peer_stop = threading.Event()
        self.release_upload = threading.Event()
        self.release_upload.set()
        self.connections, self.received, self.errors = [], [], []
        self.peer = threading.Thread(target=self._peer)
        self.peer.start()
        self.service, self.worker = None, None
        self.addCleanup(self._cleanup)
        self._start()
        self.register = rpc.request('SET', 'JOB', 'client', 'b0:b:i0', 0, action='REGISTER',
                                     job=dict(name='Ada', article_url='article', image_url='image'))
        self.broker.send(self.register)
        self.assertEqual(self.broker.reply(self.register)['status'], 'JOB')

    def _start(self, on_ready=None):
        self.service = ImageCacheService(CacheStorage(self.volume), self.broker.open_consumer,
                                         self.broker.publisher, lambda replica: self.listener.getsockname(),
                                         self.elected, downloader_amount=1, idle_seconds=1, on_ready=on_ready)

        def run():
            try:
                self.service.run()
            except BaseException as error:
                self.errors.append(error)

        self.worker = threading.Thread(target=run)
        self.worker.start()
        wait_for(lambda: self.service.serving)

    def _stop(self):
        self.service.stop()
        self.worker.join(5)
        self.assertFalse(self.worker.is_alive(), 'cache workers must stop before releasing flock')
        self.assertFalse(self.service.storage.owned)

    def _cleanup(self):
        self.release_upload.set()
        if self.service is not None:
            self._stop()
        self.peer_stop.set()
        self.peer.join(5)

    def _peer(self):
        while not self.peer_stop.is_set():
            try:
                connection, _ = self.listener.accept()
            except socket.timeout:
                continue
            with connection:
                connection.settimeout(2)
                try:
                    header = image_stream.receive_header(connection)
                    self.connections.append(header)
                    if header['direction'] == 'SET':
                        image_stream.send_header(connection, header)
                        self.release_upload.wait(5)
                        image_stream.send_file(connection, self.source, len(self.data))
                    else:
                        destination = self.root / ('received-' + header['request_id'])
                        image_stream.receive_file(connection, destination, header['size'], header['sha256'])
                        self.received.append(destination)
                except (OSError, ConnectionError):
                    pass

    def upload(self):
        return rpc.request('SET', 'IMAGE', 'client', 'b0:b:i0', 0, image_url='image',
                            size=len(self.data), sha256=self.digest)

    def test_heartbeat_answers_during_blocked_work_and_reports_demotion_and_recovery(self):
        self._stop()
        heartbeat = HeartbeatServer(0, host='127.0.0.1', name='cache-test')
        heartbeat.set_state(RECOVERING)
        heartbeat.start()
        self.addCleanup(heartbeat.stop)
        self._start(on_ready=lambda ready: heartbeat.set_state(OK if ready else RECOVERING))

        def probe(expected):
            with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as connection:
                connection.settimeout(2)
                connection.sendto(b'PING cache-test:health', ('127.0.0.1', heartbeat.port))
                self.assertEqual(connection.recvfrom(1024)[0], f'PONG cache-test:health {expected}'.encode())

        probe(OK)
        entered, release = threading.Event(), threading.Event()
        self.addCleanup(release.set)
        register = self.service.state.register

        def blocked(request):
            entered.set()
            if not release.wait(5):
                raise AssertionError('Test did not release cache work')
            return register(request)

        request = dict(self.register, job_id='b0:b:i1', request_id='blocked-job')
        with patch.object(self.service.state, 'register', side_effect=blocked):
            self.broker.send(request)
            try:
                self.assertTrue(entered.wait(3))
                probe(OK)
            finally:
                release.set()
            self.assertEqual(self.broker.reply(request)['status'], 'JOB')

        self.service.set_elected(False)
        wait_for(lambda: heartbeat.state == RECOVERING and not self.service.storage.owned)
        probe(RECOVERING)
        self.service.set_elected(True)
        wait_for(lambda: heartbeat.state == OK)
        probe(OK)
        self.assertEqual(self.errors, [])

    def test_demotion_during_upload_hashing_cancels_before_committing_the_file(self):
        cancelled = threading.Event()

        def demote_before_hashing(path, progress=None):
            self.service.set_elected(False)
            try:
                return file_digest(path, progress=progress)
            except ConnectionAbortedError:
                cancelled.set()
                raise

        with patch('common.storage.image_store.file_digest', side_effect=demote_before_hashing):
            self.broker.send(self.upload())
            self.assertTrue(cancelled.wait(3), 'Hashing must still check for leadership loss')
            wait_for(lambda: not self.service.storage.owned)
        self.assertEqual(list((self.volume / 'blobs').iterdir()), [])
        self.assertEqual(list((self.volume / 'tmp').iterdir()), [])
        self.assertTrue(self.broker.output.empty(), 'A cancelled upload must not return SET_OK')
        self.assertEqual(self.errors, [])

    def test_set_get_and_marker_use_one_consumer_and_bounded_file_transport(self):
        upload = self.upload()
        self.broker.send(upload)
        response = self.broker.reply(upload)
        self.assertEqual((response['status'], response['sha256']), ('SET_OK', self.digest))
        read = rpc.request('GET', 'IMAGE', 'client', 'b0:b:i0', 0, image_url='image')
        self.broker.send(read)
        self.assertEqual(self.broker.reply(read)['status'], 'HIT')
        wait_for(lambda: bool(self.received))
        self.assertEqual(self.received[0].read_bytes(), self.data)
        descriptor = q2_stream.make_descriptor('client', 0, 'b0:b:i0', 0, 'Ada', 'article',
                                                size=len(self.data), sha256=self.digest)
        observed = self.broker.send(q2_stream.encode_frame('END', descriptor))
        self.assertTrue(observed.wait(3))
        lookup = rpc.request('GET', 'JOB', 'client', 'b0:b:i0', 0)
        self.broker.send(lookup)
        self.assertEqual(self.broker.reply(lookup)['publication_state'], 'BODY_PUBLISHED')
        self.assertEqual(self.errors, [])

    def test_early_acked_upload_is_retried_by_requester_after_leadership_loss(self):
        self.release_upload.clear()
        upload = self.upload()
        acknowledged = self.broker.send(upload)
        self.assertTrue(acknowledged.wait(3))
        wait_for(lambda: len(self.connections) == 1)
        self._stop()
        self.release_upload.set()
        self._start()
        # No cache replay initiates another pull; only a new request does.
        lookup = rpc.request('GET', 'IMAGE', 'client', 'b0:b:i0', 0, image_url='image')
        self.broker.send(lookup)
        self.assertEqual(self.broker.reply(lookup)['status'], 'MISS')
        self.assertEqual(len(self.connections), 1)
        retry = self.upload()
        self.broker.send(retry)
        self.assertEqual(self.broker.reply(retry)['status'], 'SET_OK')
        self.assertEqual(len(self.connections), 2)
        self.assertEqual(self.errors, [])

    def test_failed_request_cannot_change_registered_job(self):
        wrong = dict(self.upload(), image_url='other')
        self.broker.send(wrong)
        self.assertEqual(self.broker.reply(wrong)['status'], 'ERROR')
        self.assertEqual(self.connections, [])

    def test_low_space_rejects_only_new_uploads_and_preserves_job_and_publication_work(self):
        committed = self.upload()
        self.broker.send(committed)
        self.assertEqual(self.broker.reply(committed)['status'], 'SET_OK')
        registration = dict(self.register, job_id='b0:b:i1', request_id='second-job')
        self.broker.send(registration)
        self.assertEqual(self.broker.reply(registration)['owner_id'], 0)
        refused = dict(self.upload(), job_id='b0:b:i1')
        with patch.object(self.service.state.images, 'check_space',
                          side_effect=OSError(errno.ENOSPC, 'reserved disk space')) as check:
            self.broker.send(refused)
            self.assertEqual(self.broker.reply(refused)['status'], 'BUSY')
            self.assertEqual(len(self.connections), 1, 'A refused upload must not start TCP')
            self.assertIsNone(self.service.state.committed_upload(refused))
            status = rpc.request('GET', 'JOB', 'client', 'b0:b:i1', 0)
            self.broker.send(status)
            reply = self.broker.reply(status)
            self.assertEqual((reply['owner_id'], reply['publication_state']), (0, 'UNCONFIRMED'))
            replay = self.upload()
            self.broker.send(replay)
            self.assertEqual(self.broker.reply(replay)['status'], 'SET_OK')
            lookup = rpc.request('GET', 'IMAGE', 'client', 'b0:b:i0', 0, image_url='image')
            self.broker.send(lookup)
            self.assertEqual(self.broker.reply(lookup)['status'], 'HIT')
            wait_for(lambda: bool(self.received))
            descriptor = q2_stream.make_descriptor('client', 0, 'b0:b:i0', 0, 'Ada', 'article',
                                                    size=len(self.data), sha256=self.digest)
            observed = self.broker.send(q2_stream.encode_frame('END', descriptor))
            self.assertTrue(observed.wait(3))
            check.assert_called_once_with(len(self.data))
        self._stop()
        self._start()
        self.broker.send(status)
        self.assertEqual(self.broker.reply(status)['owner_id'], 0, 'Disk pressure must not lose registered work')
        status = rpc.request('GET', 'JOB', 'client', 'b0:b:i0', 0)
        self.broker.send(status)
        self.assertEqual(self.broker.reply(status)['publication_state'], 'BODY_PUBLISHED')

    def test_new_request_id_waits_for_existing_upload_commit_without_sending_another_file(self):
        entered, release = threading.Event(), threading.Event()
        self.addCleanup(release.set)
        commit = self.service.state.images.commit

        def delayed(*args, **kwargs):
            entered.set()
            if not release.wait(5):
                raise TimeoutError('test did not release commit')
            return commit(*args, **kwargs)

        with patch.object(self.service.state.images, 'commit', side_effect=delayed):
            original = self.upload()
            self.broker.send(original)
            self.assertTrue(entered.wait(3))
            retry = self.upload()
            self.broker.send(retry)
            self.assertEqual(self.broker.reply(retry)['status'], 'BUSY')
            conflicting = dict(self.upload(), size=len(self.data) + 1)
            self.broker.send(conflicting)
            self.assertEqual(self.broker.reply(conflicting)['status'], 'ERROR')
            self.assertEqual(len(self.connections), 1)
            release.set()
            self.assertEqual(self.broker.reply(original)['status'], 'SET_OK')
        retry = self.upload()
        self.broker.send(retry)
        self.assertEqual(self.broker.reply(retry)['status'], 'SET_OK')
        self.assertEqual(len(self.connections), 1)

    def test_unexpected_storage_error_is_visible_and_does_not_ack_the_request(self):
        with patch.object(self.service.state.images, 'check_space',
                          side_effect=OSError(errno.EIO, 'storage failure')):
            acknowledged = self.broker.send(self.upload())
            wait_for(lambda: bool(self.errors))
            self.worker.join(3)
            self.assertFalse(self.worker.is_alive())
            self.assertEqual(self.errors[0].errno, errno.EIO)
            self.assertFalse(acknowledged.is_set())
            self.assertFalse(self.service.storage.owned)
            self.assertEqual(self.connections, [])


if __name__ == '__main__':
    unittest.main()
