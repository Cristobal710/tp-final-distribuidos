import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from common.protocol import external, internal
from common.storage import PayloadStore
from result_payload import OversizedResult, result_chunks


class PayloadStoreTest(unittest.TestCase):
    def test_bytes_are_complete_checked_and_orphans_removed(self):
        with tempfile.TemporaryDirectory() as directory:
            store = PayloadStore(directory)
            first = store.save("c", "a", [b"one", b"two"])
            second = store.save("c", "b", [b"orphan"])
            (Path(directory) / first["path"]).with_suffix(".tmp").write_bytes(b"partial")
            store.reconcile([first])
            self.assertEqual(store.read(first), b"onetwo")
            self.assertFalse((Path(directory) / second["path"]).exists())
            self.assertEqual(len(list(Path(directory).glob("*/*"))), 1)
            store.delete(first)
            store.delete(first)
            store.reconcile([])
            self.assertFalse(list(Path(directory).iterdir()))

    def test_path_traversal_and_symlinks_are_rejected(self):
        with tempfile.TemporaryDirectory() as directory, tempfile.TemporaryDirectory() as outside:
            store = PayloadStore(directory)
            reference = store.save("c", "a", [b"body"])
            with self.assertRaises(ValueError):
                store.read(dict(reference, path="../outside"))
            path = Path(directory) / reference["path"]
            path.unlink()
            target = Path(outside) / "file"
            target.write_bytes(b"body")
            path.symlink_to(target)
            with self.assertRaises(ValueError):
                store.read(reference)

    def test_file_fsync_precedes_rename_and_directory_fsync(self):
        with tempfile.TemporaryDirectory() as directory:
            store = PayloadStore(directory)
            events = []
            import os
            original = os.replace
            with patch("common.storage.payload_store.os.fsync", side_effect=lambda fd: events.append("fsync")), \
                    patch("common.storage.payload_store.os.replace", side_effect=lambda a, b: (events.append("rename"), original(a, b))):
                store.save("c", "a", [b"body"])
            self.assertEqual(events[-3:], ["fsync", "rename", "fsync"])

    def test_bounded_serialization_matches_wire_and_internal_external_limits(self):
        args = ("c", 0, "b0:b:i0", "é", "url", bytes(range(256)))
        body = b"".join(result_chunks(*args, 2000))
        value = internal.decode(body)[1]
        self.assertEqual(bytes(value["rows"][0][2]), bytes(range(256)))
        self.assertEqual(body, internal.encode_q2_outcome("c", 0, "b0:b:i0", "success", [["é", "url", list(range(256))]]))
        with self.assertRaises(OversizedResult):
            b"".join(result_chunks(*args, len(body) - 1))
        with patch.object(external, "MAX_VALUE_SIZE", 100), self.assertRaises(OversizedResult):
            b"".join(result_chunks(*args, 2000))
        with tempfile.TemporaryDirectory() as directory:
            store = PayloadStore(directory)
            with self.assertRaises(OversizedResult):
                store.save("c", "a", result_chunks(*args, 200))
            self.assertFalse(list(Path(directory).glob("*/*")))
