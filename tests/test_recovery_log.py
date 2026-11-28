import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from common.publisher.output_queue import OutputQueue
from common.storage import JsonlRecoveryLog


class LogFixture(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.log = JsonlRecoveryLog(self.directory.name)
        self.assertEqual(list(self.log.recover()), [])

    def reboot(self):
        self.log = JsonlRecoveryLog(self.directory.name)
        return list(self.log.recover())

    def client_path(self):
        return next(p for p in Path(self.directory.name).glob("*.jsonl") if p.name != "finished_clients.jsonl")


class RecoveryLogTest(LogFixture):
    def test_clients_are_separate_ordered_and_ids_cannot_escape_directory(self):
        self.log.append("../client", {"text": "uno;dos\n三"})
        self.log.append("other", {"n": 1})
        self.log.append("../client", {"n": 2})
        self.assertEqual([r for c, r in self.reboot() if c == "../client"],
                         [{"text": "uno;dos\n三"}, {"n": 2}])
        self.assertEqual(len(list(Path(self.directory.name).glob("*.jsonl"))), 2)

    def test_every_partial_tail_is_repaired_before_append(self):
        self.log.append("client", {"n": 1})
        path = self.client_path()
        first = path.read_bytes()
        self.log.append("client", {"n": 2, "text": "é"})
        second = path.read_bytes()[len(first):]
        for offset in range(len(second)):
            path.write_bytes(first + second[:offset])
            self.assertEqual(self.reboot(), [("client", {"n": 1})])
            self.log.append("client", {"n": 3})
            self.assertEqual(self.reboot(), [("client", {"n": 1}), ("client", {"n": 3})])

    def test_complete_corruption_is_not_ignored_even_on_last_line(self):
        self.log.append("client", {"n": 1})
        path = self.client_path()
        data = path.read_bytes()
        path.write_bytes(data.replace(b'"n":1', b'"n":2'))
        with self.assertRaisesRegex(ValueError, "corrupto"):
            self.reboot()

    def test_missing_middle_record_is_detected(self):
        for n in range(3):
            self.log.append("client", {"n": n})
        path = self.client_path()
        lines = path.read_bytes().splitlines(keepends=True)
        path.write_bytes(lines[0] + lines[2])
        with self.assertRaises(ValueError):
            self.reboot()

    def test_finish_marker_survives_a_crash_before_unlink(self):
        self.log.append("client", {"n": 1})
        with patch.object(Path, "unlink", side_effect=OSError("crash")):
            with self.assertRaises(OSError):
                self.log.finish("client")
        self.client_path().write_bytes(b"damaged leftover\n")
        self.assertEqual(self.reboot(), [("client", None)])
        with self.assertRaises(ValueError):
            self.log.append("client", {})
        self.log.finish("client")
        self.log.finish("client")
        self.assertEqual(self.reboot(), [("client", None)])
        self.assertEqual([p.name for p in Path(self.directory.name).glob("*.jsonl")], ["finished_clients.jsonl"])

    def test_failed_fsync_poison_requires_recovery_and_may_have_committed(self):
        with patch("common.storage.jsonl_recovery_log.os.fsync", side_effect=OSError("disk")):
            with self.assertRaises(OSError):
                self.log.append("client", {"n": 1})
        with self.assertRaises(RuntimeError):
            self.log.append("client", {"n": 2})
        self.assertEqual(self.reboot(), [("client", {"n": 1})])
        self.log.append("client", {"n": 2})

    def test_valid_json_is_required_and_recovery_cannot_be_skipped(self):
        self.log.append("client", {"mapping": {2: "two", 10: "ten"}})
        self.assertEqual(self.reboot(), [("client", {"mapping": {"2": "two", "10": "ten"}})])
        with self.assertRaises(ValueError):
            self.log.append("client", {"invalid": object()})
        with self.assertRaises(ValueError):
            self.log.append("client", {"invalid": float("nan")})
        with self.assertRaises(RuntimeError):
            JsonlRecoveryLog(self.directory.name).append("client", {})


class RecoveryLogReadTest(LogFixture):
    def test_read_gives_the_records_of_one_client_in_order(self):
        self.log.append("a", {"n": 1})
        self.log.append("b", {"n": 2})
        self.log.append("a", {"n": 3})
        self.assertEqual(list(self.log.read("a")), [{"n": 1}, {"n": 3}])
        self.assertEqual(list(self.log.read("b")), [{"n": 2}])

    def test_read_includes_what_was_written_before_and_after_a_restart(self):
        self.log.append("a", {"n": 1})
        self.reboot()
        self.log.append("a", {"n": 2})
        self.assertEqual(list(self.log.read("a")), [{"n": 1}, {"n": 2}])

    def test_an_unknown_or_finished_client_has_no_records(self):
        self.log.append("a", {"n": 1})
        self.log.finish("a")
        self.assertEqual(list(self.log.read("a")), [])
        self.assertEqual(list(self.log.read("never")), [])

    def test_read_needs_the_log_to_be_recovered(self):
        log = JsonlRecoveryLog(self.directory.name)
        with self.assertRaises(RuntimeError):
            list(log.read("a"))

    def test_read_does_not_ignore_a_corrupt_record(self):
        self.log.append("a", {"n": 1})
        path = self.client_path()
        path.write_bytes(path.read_bytes().replace(b'"n":1', b'"n":2'))
        with self.assertRaises(ValueError):
            list(self.log.read("a"))

    def test_read_rejects_a_journal_that_belongs_to_another_client(self):
        self.log.append("a", {"n": 1})
        (Path(self.directory.name) / self.log._path("b").name).write_bytes(self.client_path().read_bytes())
        with self.assertRaises(ValueError):
            list(self.log.read("b"))


class OutputQueueTest(LogFixture):
    def test_pending_outputs_replay_exact_bodies_and_confirmations_per_route(self):
        record = {"type": "INPUT_COMMITTED", "outputs": [
            {"msg_id": "eof", "destination": route, "body": '{"v":"ñ;\\n"}'} for route in ("control.0", "control.1")
        ]}
        queue = OutputQueue(self.log)
        self.log.append("client", record)
        queue.apply("client", record)
        first = queue.peek()
        self.assertEqual(first, queue.peek())
        queue.confirm("client", "eof", "control.0")
        restored = OutputQueue(self.log)
        for client_id, event in self.log.recover():
            restored.apply(client_id, event)
        self.assertEqual(restored.peek().destination, "control.1")
        self.assertEqual(restored.peek().body, first.body)
        self.assertEqual(restored.pending_bytes, len(first.body))
        restored.confirm("client", "eof", "control.1")
        self.assertIsNone(restored.peek())
        self.assertFalse(restored.has_pending("client"))

    def test_confirm_disk_failure_keeps_pending_output(self):
        queue = OutputQueue(self.log)
        queue.apply("client", {"type": "INPUT_COMMITTED", "outputs": [
            {"msg_id": "b0", "destination": "text", "body": "payload"},
        ]})
        with patch.object(self.log, "append", side_effect=OSError("disk")):
            with self.assertRaises(OSError):
                queue.confirm("client", "b0", "text")
        self.assertEqual(queue.peek().body, b"payload")


if __name__ == "__main__":
    unittest.main()
