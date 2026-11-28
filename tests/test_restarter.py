import threading
import time
import unittest
from concurrent.futures import CancelledError

from restarter import BackgroundRestarter, DockerRestarter


class FakeResponse:

    def __init__(self, status, body=b""):
        self.status = status
        self.body = body

    def read(self):
        return self.body


class FakeConnection:

    def __init__(self, status, body=b""):
        self.response = FakeResponse(status, body)
        self.requests = []
        self.closed = False

    def request(self, method, path):
        self.requests.append((method, path))

    def getresponse(self):
        return self.response

    def close(self):
        self.closed = True


class DockerRestarterTest(unittest.TestCase):

    def test_asks_docker_to_restart_the_container_by_name(self):
        connection = FakeConnection(204)
        DockerRestarter("/sock", connect=lambda: connection).restart("word_counter_1")
        self.assertEqual(connection.requests, [("POST", "/containers/word_counter_1/restart?t=0")])
        self.assertTrue(connection.closed)

    def test_fails_when_docker_does_not_restart_it(self):
        connection = FakeConnection(404, b"no such container")
        with self.assertRaises(RuntimeError):
            DockerRestarter("/sock", connect=lambda: connection).restart("nadie")
        self.assertTrue(connection.closed)

    def test_timeout_is_propagated_and_connection_is_closed(self):
        connection = FakeConnection(204)

        def timeout():
            raise TimeoutError("Docker did not confirm")

        connection.getresponse = timeout
        with self.assertRaises(TimeoutError):
            DockerRestarter("/sock", connect=lambda: connection).restart("top20_0")
        self.assertTrue(connection.closed)


class BackgroundRestarterTest(unittest.TestCase):

    def test_restarts_in_another_thread_and_skips_a_restart_already_running(self):
        release = threading.Event()
        restarted = []

        def restart(name):
            restarted.append(name)
            release.wait(5)

        restarter = BackgroundRestarter(restart)
        self.addCleanup(restarter.close)
        self.addCleanup(release.set)
        first = restarter("top20_0")
        self.assertIsNone(restarter("top20_0"))
        other = restarter("average_0")
        release.set()
        first.result(5)
        other.result(5)
        self.assertEqual(sorted(restarted), ["average_0", "top20_0"])
        again = restarter("top20_0")
        again.result(5)
        self.assertEqual(restarted.count("top20_0"), 2)

    def test_a_failed_restart_does_not_stop_the_next_ones(self):
        def restart(name):
            raise RuntimeError("docker caido")

        restarter = BackgroundRestarter(restart)
        self.addCleanup(restarter.close)
        with self.assertRaisesRegex(RuntimeError, "docker caido"):
            restarter("top20_0").result(5)
        again = restarter("top20_0")
        self.assertIsNotNone(again)
        with self.assertRaises(RuntimeError):
            again.result(5)

    def test_a_large_silent_group_admits_only_two_requests_without_queueing(self):
        release = threading.Event()
        restarted = []

        def restart(name):
            restarted.append(name)
            release.wait(5)

        restarter = BackgroundRestarter(restart)
        self.addCleanup(restarter.close)
        self.addCleanup(release.set)
        handles = [restarter(f"worker_{i}") for i in range(48)]
        self.assertEqual(sum(handle is not None for handle in handles), 2)
        release.set()
        for handle in handles:
            if handle is not None:
                handle.result(5)
        self.assertEqual(sorted(restarted), ["worker_0", "worker_1"])
        restarter("worker_2").result(5)
        self.assertEqual(restarted[-1], "worker_2")

    def test_rechecks_eligibility_after_admission_before_dispatch(self):
        release = threading.Event()
        eligible = threading.Event()
        eligible.set()
        restarted = []

        class PausedRestarter(BackgroundRestarter):
            def _run(self, *args):
                release.wait(5)
                super()._run(*args)

        restarter = PausedRestarter(restarted.append)
        self.addCleanup(restarter.close)
        self.addCleanup(release.set)
        handle = restarter.submit("top20_0", eligible.is_set)
        eligible.clear()
        release.set()
        with self.assertRaises(CancelledError):
            handle.result(5)
        self.assertTrue(restarter.close(5))
        self.assertTrue(handle.cancelled())
        self.assertEqual(restarted, [])

    def test_close_is_bounded_and_disables_new_admission(self):
        entered, release = threading.Event(), threading.Event()

        def restart(name):
            entered.set()
            release.wait(5)

        restarter = BackgroundRestarter(restart)
        self.addCleanup(restarter.close)
        self.addCleanup(release.set)
        handle = restarter("top20_0")
        self.assertTrue(entered.wait(5))
        started = time.monotonic()
        self.assertFalse(restarter.close(0.02))
        self.assertLess(time.monotonic() - started, 0.5)
        self.assertIsNone(restarter("average_0"))
        release.set()
        handle.result(5)
        self.assertTrue(restarter.close(5))

    def test_rejects_invalid_concurrency_limits(self):
        for limit in (0, -1, 1.5, True):
            with self.assertRaises(ValueError):
                BackgroundRestarter(print, max_concurrent=limit)


if __name__ == "__main__":
    unittest.main()
