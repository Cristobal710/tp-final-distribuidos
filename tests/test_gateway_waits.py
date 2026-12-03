"""Completion, disconnect and shutdown wake the gateway without periodic checks."""
import socket
import threading
import unittest
from unittest.mock import Mock, patch

from common.protocol.external import ProtocolError
from results import Results
from server import Server


class GatewayWaitTest(unittest.TestCase):
    def setUp(self):
        self.gateway, self.client = socket.socketpair()
        self.addCleanup(self.gateway.close)
        self.addCleanup(self.client.close)
        self.results = Results(lambda: None, {query: 1 for query in range(1, 6)})
        self.addCleanup(self.results.close)
        self.server = Server("localhost", 0, 0, lambda: None, self.results)
        self.session = self.results.register("client", self.gateway)

    def start(self):
        waiting = threading.Event()
        answers, errors = [], []
        wait = self.session.wakeup.wait

        def socket_wait(connection, timeout=None):
            self.assertIsNone(timeout)
            waiting.set()
            return wait(connection, timeout)

        def run():
            try:
                answers.append(self.server._wait_results("client", self.gateway, self.session))
            except BaseException as error:
                errors.append(error)

        patcher = patch.object(self.session.wakeup, "wait", side_effect=socket_wait)
        spy = patcher.start()
        self.addCleanup(patcher.stop)
        thread = threading.Thread(target=run, daemon=True)
        self.addCleanup(self.stop, thread)
        thread.start()
        return thread, waiting, answers, errors, spy

    def stop(self, thread):
        self.server.stop()
        thread.join(2)
        self.assertFalse(thread.is_alive(), "gateway missed a wakeup")

    def test_idle_wait_wakes_on_completion(self):
        thread, waiting, answers, errors, _ = self.start()
        self.assertTrue(waiting.wait(2))
        with self.session.lock:
            self.session.finish()
        thread.join(2)
        self.assertEqual(answers, [True])
        self.assertEqual(errors, [])

    def test_completion_before_wait_needs_no_socket_event(self):
        self.session.finish()
        thread, _, answers, errors, spy = self.start()
        thread.join(2)
        self.assertEqual(answers, [True])
        self.assertEqual(errors, [])
        spy.assert_not_called()

    def test_stop_wakes_idle_wait_without_marking_session_complete(self):
        thread, waiting, answers, errors, _ = self.start()
        self.assertTrue(waiting.wait(2))
        self.stop(thread)
        self.assertEqual(answers, [False])
        self.assertEqual(errors, [])
        self.assertFalse(self.session.done.is_set())

    def test_disconnect_waits_for_the_sender_that_is_finishing_all_done(self):
        with self.session.lock:
            thread, waiting, answers, errors, _ = self.start()
            self.assertTrue(waiting.wait(2))
            self.client.close()
            self.session.finish()
        thread.join(2)
        self.assertEqual(answers, [True])
        self.assertEqual(errors, [])

    def test_disconnect_before_completion_is_aborted(self):
        thread, waiting, answers, errors, _ = self.start()
        self.assertTrue(waiting.wait(2))
        self.client.close()
        thread.join(2)
        self.assertEqual(answers, [False])
        self.assertEqual(errors, [])

    def test_unexpected_input_is_rejected_instead_of_spinning_on_readability(self):
        thread, waiting, answers, errors, spy = self.start()
        self.assertTrue(waiting.wait(2))
        self.client.sendall(b"unexpected")
        thread.join(2)
        self.assertEqual(answers, [])
        self.assertEqual(len(errors), 1)
        self.assertIsInstance(errors[0], ProtocolError)
        self.assertEqual(spy.call_count, 1)

    def test_unregister_releases_wakeup_and_tolerates_late_completion(self):
        self.results.unregister("client")
        self.assertEqual(self.session.wakeup._reader.fileno(), -1)
        self.assertEqual(self.session.wakeup._writer.fileno(), -1)
        self.session.finish()

    def test_server_shutdown_releases_a_waiter_behind_a_blocked_sender(self):
        listening, stopped, sending, readable = (threading.Event() for _ in range(4))
        listener = Mock()
        listener.shutdown.side_effect = lambda _: stopped.set()
        listener.close.side_effect = stopped.set

        def accept():
            listening.set()
            stopped.wait(2)
            raise OSError("listener stopped")

        listener.accept.side_effect = accept
        wait = self.session.wakeup.wait

        def observe_socket(connection, timeout=None):
            result = wait(connection, timeout)
            if result:
                readable.set()
            return result

        def send():
            with self.session.lock:
                sending.set()
                try:
                    self.gateway.sendall(b"x" * (1024 * 1024))
                except OSError:
                    pass

        self.gateway.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 4096)
        sender = threading.Thread(target=send, daemon=True)
        runner = threading.Thread(target=self.server.run, daemon=True)
        with patch("server.socket.create_server", return_value=listener), patch.object(self.results, "start"), \
                patch.object(self.session.wakeup, "wait", side_effect=observe_socket):
            runner.start()
            sender.start()
            try:
                self.assertTrue(listening.wait(2))
                self.assertTrue(sending.wait(2))
                waiter, _, answers, errors, _ = self.start()
                with self.server._lock:
                    self.server._clients.append((waiter, self.gateway))
                self.client.shutdown(socket.SHUT_WR)
                self.assertTrue(readable.wait(2))
            finally:
                self.server.stop()
                runner.join(2)
                sender.join(2)
        self.assertFalse(runner.is_alive())
        self.assertFalse(sender.is_alive())
        self.assertEqual(answers, [False])
        self.assertEqual(errors, [])


if __name__ == "__main__":
    unittest.main()
