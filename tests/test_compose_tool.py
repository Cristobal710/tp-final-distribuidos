import contextlib
import io
import os
from pathlib import Path
import re
import tempfile
import unittest
from unittest.mock import patch
from zipfile import ZipFile

import generate_compose
from generate_compose import COMPOSE_FILE, COUNT_KEYS, COUNTS_FILE, read_clients, read_counts, render

BASE = {key: 2 for key in COUNT_KEYS} | {"JOIN_Q3_AMOUNT": 1, "TOP20_AMOUNT": 1}


def services_of(compose):
    return re.findall(r"^  ([a-z_0-9]+):$", compose, re.MULTILINE)


def amounts_of(compose, key):
    return set(re.findall(rf"^      {key}: (\d+)$", compose, re.MULTILINE))


class GenerateComposeTest(unittest.TestCase):

    def write_counts(self, text):
        path = os.path.join(tempfile.mkdtemp(), "nodes.env")
        with open(path, "w", encoding="utf-8") as file:
            file.write(text)
        return path

    def test_the_compose_of_the_repo_is_the_generated_one(self):
        with open(COMPOSE_FILE, encoding="utf-8") as file:
            compose = file.read()
        local_zip = "      LOCAL_DATASET_ZIP: /datasets/distr_dataset.zip\n" in compose
        self.assertEqual(compose, render(read_counts(COUNTS_FILE),
                                         read_clients(COUNTS_FILE, local_zip=local_zip), local_zip))

    def test_changing_a_count_adds_the_instances_and_updates_every_service(self):
        compose = render(BASE | {"CLASSIFIER_AMOUNT": 3})
        self.assertIn("classifier_2", services_of(compose))
        self.assertNotIn("classifier_3", services_of(compose))
        self.assertEqual(amounts_of(compose, "CLASSIFIER_AMOUNT"), {"3"})
        self.assertEqual(compose.count("CLASSIFIER_AMOUNT: 3"), 3 + 2 + 1)
        self.assertIn("CLASSIFIER_ID: 2", compose)

    def test_every_count_reaches_all_the_services_that_use_it(self):
        counts = {key: 3 for key in COUNT_KEYS}
        compose = render(counts)
        for key in COUNT_KEYS:
            self.assertLessEqual(amounts_of(compose, key), {"3"})
        self.assertEqual(len(services_of(compose)), 2 + 3 * len(COUNT_KEYS) + 3)

    def test_lowering_a_count_removes_the_instances_with_the_highest_id(self):
        services = services_of(render(BASE | {"WORD_COUNTER_AMOUNT": 1}))
        self.assertIn("word_counter_0", services)
        self.assertNotIn("word_counter_1", services)

    def test_cache_replicas_share_storage_and_downloaders_keep_private_state(self):
        compose = render(BASE | {"IMAGE_DOWNLOADER_AMOUNT": 3, "IMAGE_CACHE_AMOUNT": 2})
        self.assertEqual(compose.count("./.state/q2_cache:/data/cache"), 2)
        self.assertEqual(compose.count("DOWNLOAD_INTERVAL_SECONDS: ${DOWNLOAD_INTERVAL_SECONDS:-0}"), 3)
        self.assertNotIn("IMAGE_CACHE_DIR", compose)
        self.assertNotIn("/cache/q2", compose)
        self.assertIn("image_cache_1", services_of(compose))
        self.assertNotIn("image_cache_2", services_of(compose))
        for replica in range(3):
            self.assertIn(f"./.state/image_downloader_{replica}:/data", compose)
        self.assertNotIn("IMAGE_CACHE_MAX_BYTES", compose)
        self.assertEqual(compose.count("IMAGE_DISK_RESERVE_BYTES: ${IMAGE_DISK_RESERVE_BYTES:-67108864}"), 6)

    def test_each_classifier_has_its_own_persistent_directory(self):
        compose = render(BASE | {"CLASSIFIER_AMOUNT": 3})
        for replica in range(3):
            self.assertIn(f"./.state/classifier_{replica}:/data", compose)
        # Nodos con estado: 3 clasificadores, 2 filtros, 2 descargadores, 2 average, 2 comparator,
        # 2 procesadores de texto, 2 contadores de palabras, 1 join y 1 top 20.
        self.assertEqual(compose.count("      DATA_DIR: /data"), 3 + 2 + 2 + 2 + 2 + 2 + 2 + 1 + 1)

    def test_each_word_counter_join_and_top_has_its_own_persistent_directory_and_outbox_limit(self):
        compose = render(BASE | {"WORD_COUNTER_AMOUNT": 3, "JOIN_Q3_AMOUNT": 2, "TOP20_AMOUNT": 2})
        for name, amount in (("word_counter", 3), ("join_q3", 2), ("top20", 2)):
            for replica in range(amount):
                self.assertIn(f"./.state/{name}_{replica}:/data", compose)
        # 2 clasificadores, 2 filtros, 2 descargadores, 2 procesadores, 3 contadores, 2 joins y 2 tops.
        self.assertEqual(compose.count("      OUTBOX_MAX_PENDING_BYTES: "), 2 + 2 + 2 + 3 + 2 + 2 + 2)

    def test_each_text_processor_has_persistent_state_and_an_outbox_limit(self):
        compose = render(BASE | {"TEXT_PROCESSOR_AMOUNT": 3})
        for index in range(3):
            block = compose.split(f"  text_processor_{index}:\n", 1)[1].split("\n\n", 1)[0]
            self.assertIn(f"./.state/text_processor_{index}:/data", block)
            self.assertIn("DATA_DIR: /data", block)
            self.assertIn("OUTBOX_MAX_PENDING_BYTES: ${OUTBOX_MAX_PENDING_BYTES:-67108864}", block)

    def test_every_node_knows_its_own_name_for_the_heartbeat(self):
        compose = render(BASE)
        names = re.findall(r"^    container_name: (.+)$", compose, re.MULTILINE)
        nodes = [name for name in names if not name.startswith(("rabbitmq", "gateway", "monitor_", "client_",
                                                                 "chaos_monkey"))]
        self.assertEqual(re.findall(r"^      HEARTBEAT_NAME: (.+)$", compose, re.MULTILINE), nodes)

    def test_q5_nodes_keep_their_journal_in_their_own_directory(self):
        compose = render(BASE | {"AVERAGE_AMOUNT": 3, "COMPARATOR_AMOUNT": 2})
        for name in ("average_0", "average_1", "average_2", "comparator_0", "comparator_1"):
            self.assertIn(f"./.state/{name}:/data", compose)

    def test_monitors_watch_every_node_and_can_restart_them(self):
        compose = render(BASE | {"MONITOR_AMOUNT": 3, "TOP20_AMOUNT": 2})
        self.assertIn("monitor_2", services_of(compose))
        self.assertNotIn("monitor_3", services_of(compose))
        self.assertEqual(compose.count("- /var/run/docker.sock:/var/run/docker.sock"), 3 + 1)
        watched = set(re.findall(r"^      WATCHED_NODES: (.*)$", compose, re.MULTILINE))
        self.assertEqual(len(watched), 1)
        nodes = watched.pop().split(",")
        expected = [name for name in services_of(compose)
                    if name not in ("rabbitmq", "gateway", "client_0", "expected", "chaos_monkey")
                    and not name.startswith("monitor_")]
        self.assertEqual(nodes, expected)
        self.assertIn("top20_1", nodes)
        self.assertEqual(amounts_of(compose, "MONITOR_AMOUNT"), {"3"})

    def test_the_chaos_monkey_only_runs_when_asked_and_never_kills_the_gateway_rabbitmq_or_clients(self):
        compose = render(BASE | {"MONITOR_AMOUNT": 3})
        block = compose.split("  chaos_monkey:\n", 1)[1].split("\n\n", 1)[0]
        self.assertIn("profiles: [chaos]", block)
        self.assertIn("- /var/run/docker.sock:/var/run/docker.sock", block)
        targets = re.search(r"CHAOS_TARGETS: \$\{CHAOS_TARGETS:-(.*)\}", block).group(1).split(",")
        nodes = re.search(r"^      WATCHED_NODES: (.*)$", compose, re.MULTILINE).group(1).split(",")
        self.assertEqual(targets, nodes + ["monitor_0", "monitor_1", "monitor_2"])
        for untouchable in ("gateway", "rabbitmq", "client_0", "expected", "chaos_monkey"):
            self.assertNotIn(untouchable, targets)

    def test_monitors_wait_for_current_workers_without_peer_dependencies(self):
        for amount in (1, 3):
            with self.subTest(amount=amount):
                compose = render(BASE | {"MONITOR_AMOUNT": amount, "CLASSIFIER_AMOUNT": amount})
                for index in range(amount):
                    block = compose.split(f"  monitor_{index}:\n", 1)[1].split("\n\n", 1)[0]
                    watched = re.search(r"WATCHED_NODES: (.*)", block).group(1).split(',')
                    dependencies = block.split('    depends_on:\n', 1)[1].split('    environment:\n', 1)[0]
                    observed = dict(re.findall(r"      (\w+):\n        condition: (\w+)", dependencies))
                    self.assertEqual(observed, {'rabbitmq': 'service_healthy',
                                                **{name: 'service_started' for name in watched}})
                    self.assertNotIn('restart:', dependencies)

    def test_restart_settings_only_apply_to_monitors(self):
        compose = render(BASE | {"MONITOR_AMOUNT": 3})
        for name in services_of(compose):
            block = compose.split(f"  {name}:\n", 1)[1].split("\n\n", 1)[0]
            for setting, default in (("PING_INTERVAL_SECONDS", 1), ("MISSED_PINGS", 10),
                                     ("RESTART_GRACE_SECONDS", 30), ("MAX_CONCURRENT_RESTARTS", 2)):
                mapping = f"{setting}: ${{MONITOR_{setting}:-{default}}}"
                self.assertEqual(mapping in block, name.startswith('monitor_'), name)
            if name.startswith('monitor_'):
                self.assertIn('stop_grace_period: 35s', block)

    def test_reads_the_counts_skipping_comments_and_blank_lines(self):
        text = "# cantidades\n\n" + "".join(f"{key}=4\n" for key in COUNT_KEYS)
        self.assertEqual(read_counts(self.write_counts(text)), {key: 4 for key in COUNT_KEYS})

    def test_rejects_a_missing_or_unknown_node(self):
        keys = sorted(COUNT_KEYS)
        for text in ("".join(f"{key}=1\n" for key in keys[1:]),
                     "".join(f"{key}=1\n" for key in keys) + "OTRO_AMOUNT=1\n"):
            with self.assertRaises(ValueError):
                read_counts(self.write_counts(text))

    def test_rejects_invalid_amounts(self):
        for value in ("0", "-1", "dos", ""):
            text = "".join(f"{key}=1\n" for key in sorted(COUNT_KEYS)[1:]) + f"{sorted(COUNT_KEYS)[0]}={value}\n"
            with self.assertRaises(ValueError):
                read_counts(self.write_counts(text))


class GenerateClientsTest(unittest.TestCase):

    def setUp(self):
        self.datasets = tempfile.mkdtemp()
        for name in ("client_0", "client_1"):
            os.mkdir(os.path.join(self.datasets, name))

    def block(self, compose, name):
        return compose.split(f"  {name}:\n", 1)[1].split("\n\n", 1)[0]

    def clients(self, *entries, amount=None):
        lines = [f"{key}=2" for key in sorted(COUNT_KEYS)] + [f"CLIENT_AMOUNT={len(entries) if amount is None else amount}"]
        for index, (source, rows) in enumerate(entries):
            lines += [f"CLIENT_{index}_DATA={source}", f"CLIENT_{index}_ROWS={rows}"]
        path = os.path.join(tempfile.mkdtemp(), "nodes.env")
        with open(path, "w", encoding="utf-8") as file:
            file.write("\n".join(lines) + "\n")
        return read_clients(path, self.datasets)

    def test_by_default_there_is_one_client_that_downloads_everything_from_kaggle(self):
        compose = render(BASE)
        clients = [name for name in services_of(compose) if name.startswith("client_")]
        self.assertEqual(clients, ["client_0"])
        block = self.block(compose, "client_0")
        self.assertIn("DATASET_ROWS_PER_PATTERN: 0", block)
        self.assertNotIn("LOCAL_DATASET_DIR", block)
        self.assertNotIn("./datasets", block)

    def test_each_client_gets_its_own_source_rows_and_results(self):
        compose = render(BASE, self.clients(("kaggle", 1000), ("client_0", 0), ("client_1", 5)))
        self.assertEqual([name for name in services_of(compose) if name.startswith("client_")],
                         ["client_0", "client_1", "client_2"])
        kaggle, first, second = (self.block(compose, f"client_{index}") for index in range(3))
        self.assertIn("DATASET_ROWS_PER_PATTERN: 1000", kaggle)
        self.assertNotIn("LOCAL_DATASET_DIR", kaggle)
        self.assertIn("LOCAL_DATASET_DIR: /datasets/client_0", first)
        self.assertIn("- ./datasets:/datasets:ro", first)
        self.assertIn("DATASET_ROWS_PER_PATTERN: 5", second)
        self.assertIn("LOCAL_DATASET_DIR: /datasets/client_1", second)
        for index in range(3):
            self.assertIn(f"- ./results/client_{index}:/results", self.block(compose, f"client_{index}"))

    def test_reads_each_client_from_the_env_next_to_the_node_counts(self):
        self.assertEqual(self.clients(("client_1", 7), ("kaggle", 0)), [("client_1", 7), ("kaggle", 0)])

    def test_clients_are_never_watched_or_killed(self):
        compose = render(BASE, self.clients(("kaggle", 0), ("kaggle", 0), ("client_0", 0)))
        nodes = re.search(r"^      WATCHED_NODES: (.*)$", compose, re.MULTILINE).group(1)
        targets = re.search(r"CHAOS_TARGETS: \$\{CHAOS_TARGETS:-(.*)\}", compose).group(1)
        self.assertNotIn("client_", nodes + targets)

    def test_rejects_invalid_clients(self):
        cases = ((0, [("kaggle", 0)]), ("dos", [("kaggle", 0)]), (2, [("kaggle", 0)]), (1, [("kaggle", 0), ("kaggle", 0)]),
                 (1, [("kaggle", -1)]), (1, [("kaggle", "mil")]), (1, [("otro", 0)]), (1, [("../client_0", 0)]),
                 (1, [("", 0)]))
        for amount, entries in cases:
            with self.subTest(amount=amount, entries=entries), self.assertRaises(ValueError):
                self.clients(*entries, amount=amount)

    def test_the_node_counts_ignore_the_client_keys(self):
        path = os.path.join(tempfile.mkdtemp(), "nodes.env")
        with open(path, "w", encoding="utf-8") as file:
            file.write("".join(f"{key}=3\n" for key in COUNT_KEYS) + "CLIENT_AMOUNT=1\nCLIENT_0_DATA=kaggle\nCLIENT_0_ROWS=0\n")
        self.assertEqual(read_counts(path), {key: 3 for key in COUNT_KEYS})


class GenerateLocalZipTest(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        self.archive = self.root / "dataset.zip"
        self.counts = self.root / "nodes.env"
        self.output = self.root / "compose.yaml"
        self.configuration = "".join(f"{key}=2\n" for key in sorted(COUNT_KEYS)) + (
            "CLIENT_AMOUNT=2\nCLIENT_0_DATA=kaggle\nCLIENT_0_ROWS=1000\n"
            "CLIENT_1_DATA=unavailable_folder\nCLIENT_1_ROWS=3\n")
        self.counts.write_text(self.configuration)
        self.output.write_text("previous compose\n")

    def write_archive(self, languages=("en", "fr")):
        with ZipFile(self.archive, "w") as archive:
            for language in languages:
                archive.writestr(f"{language}wiki/data/{language}wiki_namespace_0_00000.parquet", b"PAR1")

    def generate(self):
        with patch.multiple(generate_compose, COUNTS_FILE=str(self.counts), COMPOSE_FILE=str(self.output),
                            LOCAL_ZIP_FILE=str(self.archive)), contextlib.redirect_stderr(io.StringIO()) as error:
            status = generate_compose.main(["--local-zip"])
        return status, error.getvalue()

    def test_every_client_uses_the_zip_and_keeps_its_own_rows_and_results(self):
        self.write_archive()
        status, error = self.generate()
        self.assertEqual(status, 0, error)
        compose = self.output.read_text()
        for index, rows in enumerate((1000, 3)):
            block = compose.split(f"  client_{index}:\n", 1)[1].split("\n\n", 1)[0]
            self.assertIn("LOCAL_DATASET_ZIP: /datasets/distr_dataset.zip", block)
            self.assertIn("- ./datasets/distr_dataset.zip:/datasets/distr_dataset.zip:ro", block)
            self.assertNotIn("LOCAL_DATASET_DIR", block)
            self.assertIn(f"DATASET_ROWS_PER_PATTERN: {rows}", block)
            self.assertIn(f"- ./results/client_{index}:/results", block)
        self.assertEqual(self.counts.read_text(), self.configuration)
        with self.assertRaises(ValueError):
            read_clients(self.counts, self.root)

    def test_missing_invalid_and_truncated_zip_do_not_overwrite_compose(self):
        for state in ("missing", "invalid", "truncated"):
            with self.subTest(state=state):
                if state == "invalid":
                    self.archive.write_bytes(b"not a ZIP")
                elif state == "truncated":
                    self.write_archive()
                    self.archive.write_bytes(self.archive.read_bytes()[:-22])
                status, error = self.generate()
                self.assertEqual(status, 1)
                self.assertTrue(error)
                self.assertEqual(self.output.read_text(), "previous compose\n")

    def test_missing_language_fails_before_overwriting_compose(self):
        for languages, missing in ((("en",), "frwiki"), (("fr",), "enwiki")):
            with self.subTest(languages=languages):
                self.write_archive(languages)
                status, error = self.generate()
                self.assertEqual(status, 1)
                self.assertIn(missing, error)
                self.assertEqual(self.output.read_text(), "previous compose\n")


if __name__ == "__main__":
    unittest.main()
