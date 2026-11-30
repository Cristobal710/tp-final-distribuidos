import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from common.protocol import internal
from common.storage import JsonlRecoveryLog
from tests.q2_fakes import drain_filter, make_filter, noop
from tests.test_filter_biography import bio


class FilterRecoveryTest(unittest.TestCase):
    def test_replay_without_redelivery_and_other_replica_produces_identical_outputs(self):
        with tempfile.TemporaryDirectory() as directory:
            worker = make_filter(self, directory)
            body = internal.encode_bios("c", 0, [bio()] * 3, "b7:b")
            worker._on_message(body, Mock(), Mock())
            expected = [item.body for item in worker._outbox.items()]
            worker._send_one()
            restarted = make_filter(self, directory)
            self.assertEqual([item.body for item in restarted._outbox.items()], expected[1:])
            restarted._on_message(body, Mock(), Mock())
            self.assertEqual(len(restarted._outbox.items()), len(expected) - 1)
            drain_filter(restarted)
            other = make_filter(self)
            other._on_message(body, Mock(), Mock())
            self.assertEqual([item.body for item in other._outbox.items()], expected)

    def test_append_failure_does_not_ack_and_committed_before_failed_ack_replays(self):
        worker = make_filter(self)
        body = internal.encode_bios("c", 0, [bio()], "b0:b")
        ack = Mock()
        with patch.object(worker._log, "append", side_effect=OSError("disk")), self.assertRaises(OSError):
            worker._on_message(body, ack, Mock())
        ack.assert_not_called()
        with tempfile.TemporaryDirectory() as directory:
            worker = make_filter(self, directory)
            with self.assertRaises(ConnectionError):
                worker._on_message(body, Mock(side_effect=ConnectionError("ack")), Mock())
            restarted = make_filter(self, directory)
            self.assertEqual(len(restarted._outbox.items()), 2)
            path = next(Path(directory).glob("*.jsonl"))
            with path.open("ab") as file:
                file.write(b'{"incomplete"')
            self.assertEqual(len(make_filter(self, directory)._outbox.items()), 2)

    def test_conflicting_duplicate_and_changed_config_stop_replay(self):
        with tempfile.TemporaryDirectory() as directory:
            worker = make_filter(self, directory)
            worker._on_message(internal.encode_bios("c", 0, [bio()], "b0:b"), noop, noop)
            with self.assertRaises(ValueError):
                worker._on_message(internal.encode_bios("c", 0, [bio("Other")], "b0:b"), noop, noop)
            with self.assertRaises(ValueError):
                make_filter(self, directory, max_rows=1)

    def test_an_abort_while_sending_drops_the_client_without_confirming_its_output(self):
        with tempfile.TemporaryDirectory() as directory:
            worker = make_filter(self, directory)
            worker._on_message(internal.encode_bios("c", 0, [bio()], "b0:b"), noop, noop)
            entered, release = threading.Event(), threading.Event()
            worker.test_images.send = lambda body: (entered.set(), release.wait(3))
            sender = threading.Thread(target=worker._send_one)
            sender.start()
            self.assertTrue(entered.wait(1))
            done = Mock()
            try:
                worker.abort("c", done)
            finally:
                release.set()
                sender.join(3)
            done.assert_called_once_with()
            self.assertFalse(sender.is_alive())
            self.assertIsNone(worker._outbox.peek())
            self.assertEqual(worker._clients, {})
            ack = Mock()
            worker._on_message(internal.encode_bios("c", 0, [bio()], "b1:b"), ack, noop)
            ack.assert_called_once_with()
            self.assertIsNone(worker._outbox.peek())
            self.assertEqual(list(JsonlRecoveryLog(directory).recover()), [("c", None)])
            self.assertIn("c", make_filter(self, directory)._finished)

    def test_the_end_of_a_client_announced_by_the_gateway_closes_it_and_deletes_its_journal(self):
        with tempfile.TemporaryDirectory() as directory:
            worker = make_filter(self, directory)
            worker._on_message(internal.encode_bios("c", 0, [bio()], "b0:b"), noop, noop)
            done = Mock()
            worker.client_done("c", internal.encode_client_done("c", 0), done)
            done.assert_called_once_with()
            worker._send_one()
            self.assertIn("c", worker._finished)
            self.assertEqual(list(JsonlRecoveryLog(directory).recover()), [("c", None)])

    def test_client_done_waits_for_active_sender_and_retires_remaining_outputs(self):
        with tempfile.TemporaryDirectory() as directory:
            worker = make_filter(self, directory)
            worker._on_message(internal.encode_bios("c", 0, [bio()], "b0:b"), noop, noop)
            entered, release = threading.Event(), threading.Event()
            worker.test_images.send = lambda body: (entered.set(), release.wait(3))
            sender = threading.Thread(target=worker._send_one)
            sender.start()
            self.assertTrue(entered.wait(1))
            try:
                worker._on_control_message(internal.encode_client_done("c", 0), noop, noop)
                self.assertTrue(worker._clients["c"].closing)
                self.assertIsNone(worker._outbox.peek())
                self.assertNotIn("c", worker._finished)
            finally:
                release.set()
                sender.join(3)
            self.assertFalse(sender.is_alive())
            worker._send_one()
            self.assertIn("c", worker._finished)
            self.assertEqual(list(JsonlRecoveryLog(directory).recover()), [("c", None)])
