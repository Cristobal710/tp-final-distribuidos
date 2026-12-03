import contextlib
from concurrent.futures import ThreadPoolExecutor
import importlib.util
import json
import os
from pathlib import Path
from types import SimpleNamespace
import tempfile
import unittest
from unittest.mock import Mock, patch
from zipfile import BadZipFile, ZIP_DEFLATED, ZipFile

import pyarrow as pa
import pyarrow.parquet as pq

from dataset import KaggleDataset, ZipDataset, read_rows
from tests.test_client import PATTERNS, not_found, write_parquet


def load_client_main():
    path = Path(__file__).resolve().parents[1] / "src/client/main.py"
    spec = importlib.util.spec_from_file_location("zip_test_client_main", path)
    module = importlib.util.module_from_spec(spec)
    environment = dict(
        SERVER_HOST="gateway", SERVER_PORT="5678", KAGGLE_DATASET="test/dataset",
        DATASET_FILE_PATTERNS=",".join(PATTERNS), DATASET_FILES_PER_PATTERN="0",
        DATASET_ROWS_PER_PATTERN="0", CLIENT_COLUMNS="name,in_language", PARQUET_ROWS_PER_READ="1",
        MAX_BATCH_ROWS="100", MAX_BATCH_BYTES="1048576", CONNECT_ATTEMPTS="1", CONNECT_RETRY_SECONDS="0",
        DOWNLOAD_DIR="/unused", DOWNLOAD_FILES_AHEAD="1", DOWNLOAD_POLL_SECONDS="0.01",
        DOWNLOAD_STOP_TIMEOUT_SECONDS="1", LOCAL_DATASET_DIR="", LOCAL_DATASET_ZIP="",
    )
    with patch.dict(os.environ, environment):
        spec.loader.exec_module(module)
    return module


class ZipDatasetTest(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        self.archive = self.root / "dataset.zip"
        self.members = {}
        for language, pattern in zip(("en", "fr"), PATTERNS):
            for index in range(2):
                path = self.root / f"{language}-{index}.parquet"
                write_parquet(path, [{"name": f"{language}-{index * 2 + row}",
                                      "in_language": {"identifier": language}} for row in range(2)])
                self.members[pattern.format(index)] = path.read_bytes()
        # ZIP entry order must not affect the dataset's numbered file order.
        with ZipFile(self.archive, "w", compression=ZIP_DEFLATED) as archive:
            for name, data in reversed(list(self.members.items())):
                archive.writestr(name, data)
            archive.writestr("README.txt", "ignore this")

    def rows(self, dataset, limit=0):
        module = load_client_main()
        module.DATASET_ROWS_PER_PATTERN = limit
        return list(module.rows_of(dataset, SimpleNamespace(stopped=False)))

    def test_same_rows_and_per_language_limits_as_downloaded_files(self):
        def download(dataset, path, output_dir):
            if path not in self.members:
                raise not_found()
            target = Path(output_dir) / path
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(self.members[path])
            return str(target)

        for limit in (0, 1, 3, 100):
            with self.subTest(limit=limit), tempfile.TemporaryDirectory() as downloads:
                kaggle = KaggleDataset(downloads, "test/dataset", PATTERNS, 0, 1, 0.01, 1, download=download)
                actual = self.rows(ZipDataset(self.archive, PATTERNS), limit)
                self.assertEqual(actual, self.rows(kaggle, limit))
                count = min(limit or 4, 4)
                self.assertEqual([row["name"] for row in actual],
                                 [f"{language}-{i}" for language in ("en", "fr") for i in range(count)])

    def test_clients_read_independently_with_different_limits(self):
        modules = [load_client_main(), load_client_main()]
        for module, limit in zip(modules, (3, 1)):
            module.DATASET_ROWS_PER_PATTERN = limit
        with ThreadPoolExecutor(max_workers=2) as clients:
            results = list(clients.map(lambda module: list(module.rows_of(
                ZipDataset(self.archive, PATTERNS), SimpleNamespace(stopped=False))), modules))
        self.assertEqual([[row["name"] for row in rows] for rows in results],
                         [["en-0", "en-1", "en-2", "fr-0", "fr-1", "fr-2"], ["en-0", "fr-0"]])

    def test_file_limit_and_skip_pattern_do_not_extract_members(self):
        with patch.object(ZipFile, "extract", side_effect=AssertionError("extraction")), \
                patch.object(ZipFile, "extractall", side_effect=AssertionError("extraction")):
            dataset = ZipDataset(self.archive, PATTERNS, files_per_pattern=1)
            names = []
            for pattern, name, source in dataset.files():
                self.assertEqual(len(list(read_rows(source))), 2)
                names.append(name)
            self.assertEqual(names, [pattern.format(0) for pattern in PATTERNS])
            dataset = ZipDataset(self.archive, PATTERNS)
            names = []
            for pattern, name, source in dataset.files():
                names.append(name)
                dataset.skip_pattern(pattern)
            self.assertEqual(names, [pattern.format(0) for pattern in PATTERNS])

    def test_early_stop_closes_the_current_member(self):
        with contextlib.closing(ZipDataset(self.archive, PATTERNS).files()) as files:
            _, _, source = next(files)
            self.assertFalse(source.closed)
        self.assertTrue(source.closed)

    def test_missing_invalid_or_incomplete_input_fails(self):
        with self.assertRaises(FileNotFoundError):
            list(ZipDataset(self.root / "missing.zip", PATTERNS).files())
        invalid = self.root / "invalid.zip"
        invalid.write_bytes(b"not a ZIP")
        with self.assertRaises(BadZipFile):
            list(ZipDataset(invalid, PATTERNS).files())
        with ZipFile(invalid, "w") as archive:
            archive.writestr(PATTERNS[0].format(0), self.members[PATTERNS[0].format(0)])
        with self.assertRaisesRegex(ValueError, "frwiki"):
            self.rows(ZipDataset(invalid, PATTERNS))

    def test_invalid_parquet_and_missing_columns_are_not_skipped(self):
        for data, error in ((b"invalid parquet", pa.ArrowInvalid),
                            (self.parquet_without_required_columns(), ValueError)):
            with self.subTest(data_size=len(data)):
                with ZipFile(self.archive, "w") as archive:
                    for pattern in PATTERNS:
                        archive.writestr(pattern.format(0), data)
                with self.assertRaises(error):
                    self.rows(ZipDataset(self.archive, PATTERNS))

    def parquet_without_required_columns(self):
        output = pa.BufferOutputStream()
        pq.write_table(pa.table({"unrelated": [1]}), output)
        return output.getvalue().to_pybytes()

    def test_client_selects_zip_without_kaggle_or_temporary_downloads(self):
        module = load_client_main()
        module.LOCAL_DATASET_ZIP = str(self.archive)
        module.LOCAL_DATASET_DIR = "/unused-folder-source"
        module.DATASET_ROWS_PER_PATTERN = 3
        module.RESULT_DIR = str(self.root)
        client = Mock(stopped=False, sent_rows=6, sent_batches=1)
        received = []
        client.send_rows.side_effect = lambda rows: received.extend(rows)
        receiver = Mock(rows=0, messages=0, finished_queries={1, 2, 3, 4, 5}, all_done=True, ident=None)
        with patch.object(module, "Client", return_value=client), \
                patch.object(module, "ResultReceiver", return_value=receiver), \
                patch.object(module, "KaggleDataset", side_effect=AssertionError("Kaggle")), \
                patch.object(module.tempfile, "mkdtemp", side_effect=AssertionError("temporary downloads")), \
                patch.object(module.logging, "basicConfig"), \
                patch.object(module.signal, "signal"):
            self.assertEqual(module.main(), 0)
        self.assertEqual([row["name"] for row in received],
                         ["en-0", "en-1", "en-2", "fr-0", "fr-1", "fr-2"])
        self.assertEqual(json.loads((self.root / "summary.json").read_text())["sent_rows"], 6)
