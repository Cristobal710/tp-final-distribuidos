import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from common.storage import PayloadStore


class PayloadStoreTest(unittest.TestCase):
    def test_failed_input_stream_leaves_no_partial_payload(self):
        def chunks():
            yield b'partial'
            raise OSError('source failed')

        with tempfile.TemporaryDirectory() as directory:
            store = PayloadStore(directory)
            with self.assertRaisesRegex(OSError, 'source failed'):
                store.save('c', 'a', chunks())
            self.assertFalse(list(Path(directory).glob('*/*')))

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
