"""Behavioral checks for cancellation at the blocking cache boundaries."""
import fcntl
import os
from pathlib import Path
import select
import subprocess
import sys
import tempfile
import threading
import unittest
from unittest.mock import Mock, patch

from common.storage.file_lock import acquire_lock
from common.election import UdpTransport
from nodes.image_cache.cache_service import ImageCacheService
from nodes.image_cache.cache_state import CacheStorage


class FileLockWaitTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.path = Path(self.temporary.name) / 'lock'
        self.owner = self.path.open('a+b')
        self.candidate = self.path.open('a+b')
        self.addCleanup(self.owner.close)
        self.addCleanup(self.candidate.close)
        fcntl.flock(self.owner, fcntl.LOCK_EX)
        self.condition = threading.Condition()
        self.cancelled = threading.Event()
        self.spawned = threading.Event()
        self.processes, self.results, self.errors = [], [], []

    def wait_in_thread(self):
        popen = subprocess.Popen

        def spawned(*args, **kwargs):
            process = popen(*args, **kwargs)
            self.processes.append(process)
            self.spawned.set()
            return process

        def acquire():
            try:
                self.results.append(acquire_lock(self.candidate, self.condition, self.cancelled.is_set))
            except BaseException as error:
                self.errors.append(error)

        with patch('common.storage.file_lock.subprocess.Popen', side_effect=spawned):
            thread = threading.Thread(target=acquire)
            thread.start()
            self.assertTrue(self.spawned.wait(3))
        self.addCleanup(lambda: thread.join(3))
        self.addCleanup(self.cancel)
        return thread

    def cancel(self):
        with self.condition:
            self.cancelled.set()
            self.condition.notify_all()

    def test_cancelled_wait_does_not_acquire_after_owner_releases(self):
        thread = self.wait_in_thread()
        self.cancel()
        thread.join(3)
        self.assertFalse(thread.is_alive())
        self.assertEqual(self.results, [False])
        self.assertEqual(self.errors, [])
        self.assertIsNotNone(self.processes[0].returncode)
        self.owner.close()
        with self.path.open('a+b') as next_owner:
            fcntl.flock(next_owner, fcntl.LOCK_EX | fcntl.LOCK_NB)

    def test_granted_lock_survives_helper_exit_until_parent_closes_descriptor(self):
        thread = self.wait_in_thread()
        self.owner.close()
        thread.join(3)
        self.assertFalse(thread.is_alive())
        self.assertEqual(self.results, [True])
        self.assertEqual(self.errors, [])
        self.assertEqual(self.processes[0].returncode, 0)
        with self.path.open('a+b') as contender:
            with self.assertRaises(BlockingIOError):
                fcntl.flock(contender, fcntl.LOCK_EX | fcntl.LOCK_NB)
            self.candidate.close()
            fcntl.flock(contender, fcntl.LOCK_EX | fcntl.LOCK_NB)

    def test_deadline_cancels_and_reaps_contended_acquisition(self):
        with self.assertRaises(TimeoutError):
            acquire_lock(self.candidate, self.condition, timeout=0.02)
        self.owner.close()
        with self.path.open('a+b') as contender:
            fcntl.flock(contender, fcntl.LOCK_EX | fcntl.LOCK_NB)

    def test_cancellation_rejects_a_grant_that_has_not_been_observed(self):
        thread = self.wait_in_thread()
        with self.condition:
            self.owner.close()
            # The reader cannot publish the grant while this condition is held.
            self.assertEqual(self.processes[0].wait(timeout=3), 0)
            self.cancel()
        thread.join(3)
        self.assertFalse(thread.is_alive())
        self.assertEqual(self.results, [False])
        self.assertEqual(self.errors, [])
        with self.path.open('a+b') as contender:
            fcntl.flock(contender, fcntl.LOCK_EX | fcntl.LOCK_NB)

    @unittest.skipUnless(hasattr(os, 'pidfd_open'), 'Linux process lifetime check')
    def test_helper_dies_with_its_parent_while_lock_is_contended(self):
        code = '''
import subprocess,sys,threading
from common.storage.file_lock import acquire_lock
popen = subprocess.Popen
def spawned(*args, **kwargs):
    child = popen(*args, **kwargs)
    print(child.pid, flush=True)
    return child
subprocess.Popen = spawned
with open(sys.argv[1], 'a+b') as descriptor:
    acquire_lock(descriptor, threading.Condition())
'''
        environment = dict(os.environ, PYTHONPATH=str(Path(__file__).resolve().parents[1] / 'src'))
        parent = subprocess.Popen([sys.executable, '-c', code, str(self.path)],
                                  stdout=subprocess.PIPE, text=True, env=environment)
        try:
            self.assertTrue(select.select([parent.stdout], [], [], 3)[0])
            helper_pid = int(parent.stdout.readline())
            pidfd = os.pidfd_open(helper_pid)
            try:
                parent.kill()
                parent.wait()
                self.assertTrue(select.select([pidfd], [], [], 3)[0], 'orphaned lock helper')
            finally:
                os.close(pidfd)
        finally:
            if parent.poll() is None:
                parent.kill()
            parent.wait()
            parent.stdout.close()


class SocketWakeupTest(unittest.TestCase):
    def test_election_wakeup_is_retained_before_receiver_starts_waiting(self):
        transport = UdpTransport(0, host='127.0.0.1')
        self.addCleanup(transport.close)
        transport.wake()
        completed = threading.Event()
        worker = threading.Thread(target=lambda: (transport.receive(60), completed.set()))
        worker.start()
        try:
            self.assertTrue(completed.wait(2))
        finally:
            transport.wake()
            worker.join(3)
        self.assertFalse(worker.is_alive())


class CacheLifecycleWaitTest(unittest.TestCase):
    def service(self, directory):
        elected = threading.Event()
        elected.set()
        service = ImageCacheService(CacheStorage(directory), Mock(), Mock(), Mock(), elected,
                                    downloader_amount=1)
        return service

    def test_stop_interrupts_standby_without_an_election(self):
        with tempfile.TemporaryDirectory() as directory:
            CacheStorage.initialize(directory)
            service = self.service(directory)
            service.set_elected(False)
            waiting = threading.Event()
            wait = service._lifecycle.wait

            def standby(timeout=None):
                waiting.set()
                return wait(timeout)

            with patch.object(service._lifecycle, 'wait', side_effect=standby):
                worker = threading.Thread(target=service.run)
                worker.start()
                try:
                    self.assertTrue(waiting.wait(3))
                finally:
                    service.stop()
                    worker.join(3)
            self.assertFalse(worker.is_alive())
            self.assertFalse(service.storage.owned)

    def test_demotion_cancels_contended_ownership_before_replay(self):
        with tempfile.TemporaryDirectory() as directory:
            CacheStorage.initialize(directory)
            owner = CacheStorage(directory)
            self.assertTrue(owner.acquire())
            self.addCleanup(owner.release)
            service = self.service(directory)
            spawned, cancelled = threading.Event(), threading.Event()
            popen = subprocess.Popen
            acquire = service.storage.acquire

            def child(*args, **kwargs):
                process = popen(*args, **kwargs)
                spawned.set()
                return process

            def ownership(**kwargs):
                result = acquire(**kwargs)
                if not result:
                    cancelled.set()
                return result

            with patch('common.storage.file_lock.subprocess.Popen', side_effect=child), \
                    patch.object(service.storage, 'acquire', side_effect=ownership), \
                    patch.object(service.storage, 'recover') as recover:
                worker = threading.Thread(target=service.run)
                worker.start()
                try:
                    self.assertTrue(spawned.wait(3))
                    service.set_elected(False)
                    self.assertTrue(cancelled.wait(3))
                    self.assertFalse(service.storage.owned)
                    recover.assert_not_called()
                finally:
                    service.stop()
                    worker.join(3)
            self.assertFalse(worker.is_alive())
