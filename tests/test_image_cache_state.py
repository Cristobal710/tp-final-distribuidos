from concurrent.futures import ThreadPoolExecutor
import fcntl
import hashlib
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import threading
import unittest
from unittest.mock import patch

from common.protocol import cache_protocol as rpc, q2_stream
from common.protocol.external import ProtocolError
from nodes.image_cache.cache_state import CacheStorage, GLOBAL_KEY


class ImageCacheStateTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.path = Path(self.temporary.name) / 'cache'
        CacheStorage.initialize(self.path)
        self.storage = CacheStorage(self.path)
        self.assertTrue(self.storage.acquire())
        self.addCleanup(self.storage.release)
        self.state = self.storage.recover()
        self.request = rpc.request('SET', 'JOB', 'c1', 'b0:b:i0', 0, action='REGISTER',
                                   job=dict(name='Ada', article_url='article', image_url='image'))
        self.state.register(self.request)

    def recover(self):
        self.storage.release()
        self.assertTrue(self.storage.acquire())
        self.state = self.storage.recover()
        return self.state

    def image_request(self, data=b'image', job_id='b0:b:i0'):
        return rpc.request('SET', 'IMAGE', 'c1', job_id, 0, image_url='image', size=len(data),
                           sha256=hashlib.sha256(data).hexdigest())

    def store(self, request, data):
        reference = self.state.images.write_chunks([data])
        return self.state.commit_upload(request, reference)

    def descriptor(self, data=b'image', gateway_id=0):
        return q2_stream.make_descriptor('c1', gateway_id, 'b0:b:i0', 0, 'Ada', 'article',
                                         size=len(data), sha256=hashlib.sha256(data).hexdigest())

    def test_second_candidate_cannot_recover_or_mutate_shared_volume(self):
        second = CacheStorage(self.path)
        self.addCleanup(second.release)
        self.assertFalse(second.acquire())
        with self.assertRaises(RuntimeError):
            second.recover()
        self.storage.release()
        self.assertTrue(second.acquire())
        state = second.recover()
        self.assertEqual(state.status(self.request)['owner_id'], 0)

    def test_missing_volume_never_becomes_an_empty_cache(self):
        missing = CacheStorage(self.path.parent / 'missing')
        with self.assertRaises(RuntimeError):
            missing.acquire()
        self.assertFalse(missing.directory.exists())
        unmarked = self.path.parent / 'unmarked'
        unmarked.mkdir()
        (unmarked / 'important').write_text('existing data')
        with self.assertRaises(RuntimeError):
            CacheStorage.initialize(unmarked)
        self.assertFalse((unmarked / 'volume.json').exists())

    def test_initialized_volume_skips_setup_while_leader_owns_lock(self):
        marker = self.path / 'volume.json'
        before = (marker.read_bytes(), marker.stat().st_mtime_ns)
        with patch('nodes.image_cache.cache_state.fcntl.flock', side_effect=AssertionError('already initialized')):
            self.assertFalse(CacheStorage.initialize(self.path))
        self.assertEqual((marker.read_bytes(), marker.stat().st_mtime_ns), before)
        self.assertEqual(self.state.status(self.request)['owner_id'], 0)
        self.assertTrue(self.storage.owned)

    def test_concurrent_first_starters_never_read_a_partial_marker(self):
        fresh = self.path.parent / 'concurrent'
        barrier = threading.Barrier(4)
        writing, finish = threading.Event(), threading.Event()
        dump = json.dump

        def slow_dump(value, target, **options):
            target.write('{"format":')
            target.flush()
            writing.set()
            if not finish.wait(3):
                raise TimeoutError('Test did not release marker writer')
            target.seek(0)
            target.truncate()
            dump(value, target, **options)

        def initialize():
            barrier.wait(timeout=3)
            return CacheStorage.initialize(fresh)

        with ThreadPoolExecutor(max_workers=4) as workers, patch(
                'nodes.image_cache.cache_state.json.dump', side_effect=slow_dump):
            pending = [workers.submit(initialize) for _ in range(4)]
            try:
                self.assertTrue(writing.wait(3))
                self.assertFalse((fresh / 'volume.json').exists())
            finally:
                finish.set()
            self.assertEqual(sorted(future.result(timeout=5) for future in pending), [False, False, False, True])
        self.assertEqual(json.loads((fresh / 'volume.json').read_text()), {'format': 2, 'kind': 'q2-image-cache'})
        self.assertEqual({path.name for path in fresh.iterdir()}, {'init.lock', 'volume.json'})

    def test_invalid_marker_and_required_mount_are_not_reinitialized(self):
        for number, invalid in enumerate(('{', '{"format": 1}')):
            with self.subTest(invalid=invalid):
                directory = self.path.parent / f'invalid-{number}'
                directory.mkdir()
                marker = directory / 'volume.json'
                marker.write_text(invalid)
                with self.assertRaises(RuntimeError):
                    CacheStorage.initialize(directory)
                self.assertEqual(marker.read_text(), invalid)
                self.assertEqual(list(directory.iterdir()), [marker])
        with patch('nodes.image_cache.cache_state.os.path.ismount', return_value=False):
            with self.assertRaisesRegex(RuntimeError, 'required shared mount'):
                CacheStorage.initialize(self.path, require_mount=True)
        missing = self.path.parent / 'missing-mount'
        with self.assertRaisesRegex(RuntimeError, 'volume is missing'):
            CacheStorage.initialize(missing, require_mount=True)
        self.assertFalse(missing.exists())

    def test_missing_marker_with_held_lock_has_a_bounded_wait(self):
        directory = self.path.parent / 'held'
        directory.mkdir()
        important = directory / 'important'
        important.write_text('preserve')
        with (directory / 'init.lock').open('a+b') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            with patch('nodes.image_cache.cache_state.INITIALIZE_WAIT_SECONDS', 0.02):
                with self.assertRaisesRegex(RuntimeError, 'marker is missing'):
                    CacheStorage.initialize(directory)
        self.assertEqual(important.read_text(), 'preserve')
        self.assertFalse((directory / 'volume.json').exists())

    def test_first_initialization_recovers_only_its_temporary_marker(self):
        directory = self.path.parent / 'interrupted'
        directory.mkdir()
        (directory / '.volume.json.tmp').write_text('{"format":')
        self.assertTrue(CacheStorage.initialize(directory))
        self.assertFalse((directory / '.volume.json.tmp').exists())
        self.assertFalse(CacheStorage.initialize(directory))

    def test_owner_survives_recovery_and_duplicate_registration(self):
        self.recover()
        duplicate = dict(self.request, requester_id=1, request_id='fresh')
        self.assertEqual(self.state.register(duplicate)['owner_id'], 0)
        changed = dict(duplicate, job=dict(self.request['job'], name='Other'))
        with self.assertRaises(ProtocolError):
            self.state.register(changed)

    def test_uncommitted_upload_is_lost_but_requester_can_retry_same_bytes(self):
        request = self.image_request()
        temporary = self.state.images.new_temp()
        temporary.write_bytes(b'partial')
        self.recover()
        self.assertFalse(temporary.exists())
        self.assertIsNone(self.state.lookup(request))
        self.store(request, b'image')
        self.recover()
        self.assertEqual(self.state.lookup(request)['sha256'], request['sha256'])

    def test_rename_without_log_commit_never_becomes_a_hit(self):
        request = self.image_request()
        reference = self.state.images.write_chunks([b'image'])
        self.recover()
        self.assertIsNone(self.state.lookup(request))
        self.assertFalse(self.state.images.path(reference).exists())
        self.store(request, b'image')
        self.assertIsNotNone(self.state.lookup(request))

    def test_failed_journal_append_cannot_expose_a_blob(self):
        request = self.image_request()
        reference = self.state.images.write_chunks([b'image'])
        with patch.object(self.state.global_log, 'append', side_effect=OSError('disk full')):
            with self.assertRaises(OSError):
                self.state.commit_upload(request, reference)
        self.assertIsNone(self.state.lookup(request))
        self.recover()
        self.assertIsNone(self.state.lookup(request))

    def test_committed_upload_reconstructs_reply_without_another_mutation(self):
        request = self.image_request()
        record = self.store(request, b'image')
        self.recover()
        retry = dict(request, request_id='new-connection')
        with patch.object(self.state.global_log, 'append', side_effect=AssertionError('duplicate append')):
            self.assertEqual(self.state.committed_upload(retry), record)
            self.assertEqual(self.state.commit_upload(retry, record['reference']), record)

    def test_recovery_rejects_missing_or_invalid_blob_fingerprints(self):
        record = self.store(self.image_request(), b'image')
        invalid = dict(record)
        invalid.pop('fingerprint')
        for broken in (invalid, dict(record, fingerprint='invalid')):
            with self.subTest(record=broken), \
                    patch.object(self.state.global_log, 'recover', return_value=iter([(GLOBAL_KEY, broken)])):
                with self.assertRaises((KeyError, ProtocolError)):
                    self.state.recover()
                self.assertEqual(self.state.blobs, {})

    def test_first_url_binding_wins_but_pinned_digest_remains_accessible(self):
        first = self.image_request()
        self.store(first, b'image')
        registration = dict(self.request, job_id='b0:b:i1', request_id='other-job')
        self.state.register(registration)
        second = self.image_request(b'updated image', 'b0:b:i1')
        committed = self.store(second, b'updated image')
        self.assertEqual(committed['mapped_sha256'], first['sha256'])
        lookup = dict(second)
        lookup.pop('sha256')
        self.assertEqual(self.state.lookup(lookup)['sha256'], first['sha256'])
        self.assertEqual(self.state.lookup(second)['sha256'], second['sha256'])
        self.recover()
        self.assertEqual(self.state.lookup(lookup)['sha256'], first['sha256'])

    def test_marker_is_durable_body_evidence_and_never_final_publication(self):
        descriptor = self.descriptor()
        self.assertTrue(self.state.observe(descriptor, gateway_ids={0}))
        self.recover()
        status = self.state.status(self.request)
        self.assertEqual(status['publication_state'], 'BODY_PUBLISHED')
        self.assertEqual(status['evidence'], q2_stream.publication_evidence(descriptor))
        with patch.object(self.state.clients_log, 'append', side_effect=AssertionError('duplicate append')):
            self.assertFalse(self.state.observe(descriptor))

    def test_final_publication_can_precede_marker_and_does_not_regress(self):
        descriptor = self.descriptor()
        final = rpc.request('SET', 'JOB', 'c1', 'b0:b:i0', 0, action='PUBLISHED_TO_GATEWAY_QUEUE',
                            evidence=q2_stream.publication_evidence(descriptor))
        self.state.publish(final)
        self.recover()
        self.assertFalse(self.state.observe(descriptor))
        self.assertEqual(self.state.status(final)['publication_state'], 'PUBLISHED_TO_GATEWAY_QUEUE')
        with self.assertRaises(ProtocolError):
            self.state.observe(self.descriptor(gateway_id=1))

    def test_marker_cannot_change_destination_owner_row_or_bytes(self):
        descriptor = self.descriptor()
        with self.assertRaises(ProtocolError):
            self.state.observe(descriptor, gateway_ids={1})
        self.state.observe(descriptor)
        with self.assertRaises(ProtocolError):
            self.state.observe(self.descriptor(b'changed'))
        other_owner = q2_stream.make_descriptor('c1', 0, 'b0:b:i0', 1, 'Ada', 'article',
                                                size=5, sha256=hashlib.sha256(b'image').hexdigest())
        with self.assertRaises(ProtocolError):
            self.state.observe(other_owner)

    def test_failed_marker_append_leaves_unknown_for_redelivery(self):
        with patch.object(self.state.clients_log, 'append', side_effect=OSError('fsync failure')):
            with self.assertRaises(OSError):
                self.state.observe(self.descriptor())
        self.assertEqual(self.state.status(self.request)['publication_state'], 'UNCONFIRMED')
        self.recover()
        self.state.observe(self.descriptor())
        self.assertEqual(self.state.status(self.request)['publication_state'], 'BODY_PUBLISHED')

    def test_stopped_process_keeps_lock_until_killed(self):
        self.storage.release()
        script = (
            'import sys,time; from nodes.image_cache.cache_state import CacheStorage; '
            's=CacheStorage(sys.argv[1]); assert s.acquire(); print("ready",flush=True); time.sleep(60)'
        )
        environment = dict(os.environ, PYTHONPATH=str(Path(__file__).resolve().parents[1] / 'src'))
        process = subprocess.Popen([sys.executable, '-c', script, str(self.path)],
                                   stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=environment)
        try:
            self.assertEqual(process.stdout.readline().strip(), 'ready')
            process.send_signal(signal.SIGSTOP)
            self.assertFalse(self.storage.acquire())
            process.kill()
            process.wait(timeout=5)
            self.assertTrue(self.storage.acquire())
            self.assertEqual(self.storage.recover().status(self.request)['owner_id'], 0)
        finally:
            if process.poll() is None:
                process.kill()
                process.wait(timeout=5)
            process.stdout.close()
            process.stderr.close()


if __name__ == '__main__':
    unittest.main()
