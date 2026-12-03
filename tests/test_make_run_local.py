import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest
from zipfile import ZipFile

from generate_compose import COUNT_KEYS


@unittest.skipUnless(shutil.which("make"), "Requires make")
class MakeRunLocalTest(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        repository = Path(__file__).resolve().parents[1]
        shutil.copyfile(repository / "Makefile", self.root / "Makefile")
        generator = Path("src/tools/compose/generate_compose.py")
        (self.root / generator).parent.mkdir(parents=True)
        shutil.copyfile(repository / generator, self.root / generator)
        (self.root / "datasets").mkdir()
        self.archive = self.root / "datasets/distr_dataset.zip"
        with ZipFile(self.archive, "w") as archive:
            for language in ("en", "fr"):
                archive.writestr(f"{language}wiki/data/{language}wiki_namespace_0_00000.parquet", b"PAR1")
        self.config = "".join(f"{key}=1\n" for key in sorted(COUNT_KEYS)) + (
            "CLIENT_AMOUNT=2\nCLIENT_0_DATA=kaggle\nCLIENT_0_ROWS=3\n"
            "CLIENT_1_DATA=unused_folder\nCLIENT_1_ROWS=1\n")
        (self.root / "nodes.env").write_text(self.config)
        (self.root / "docker-compose.yaml").write_text("previous compose\n")
        self.log = self.root / "docker-calls.jsonl"
        executable = self.root / "docker"
        executable.write_text(
            "#!/usr/bin/env python3\n"
            "import json, os, sys\n"
            "args = sys.argv[1:]\n"
            "with open(os.environ['DOCKER_TEST_LOG'], 'a') as log:\n"
            "    log.write(json.dumps(args) + '\\n')\n"
            "action = next((s for s in ('config', 'up', 'logs', 'wait', 'run') if s in args), '')\n"
            "if action == os.environ.get('DOCKER_TEST_FAILURE'):\n"
            "    sys.exit(42)\n"
            "if action == 'config':\n"
            "    print(os.environ.get('DOCKER_TEST_SERVICES', 'rabbitmq\\nclient_0\\nclient_1'))\n"
            "if action == 'wait':\n"
            "    codes = json.loads(os.environ.get('DOCKER_TEST_CODES', '{}'))\n"
            "    for client in args[1:]:\n"
            "        print(codes.get(client, 0))\n")
        executable.chmod(0o755)

    def run_make(self, **environment):
        env = dict(os.environ, PATH=str(self.root) + os.pathsep + os.environ["PATH"],
                   DOCKER_TEST_LOG=str(self.log), DOCKER_TEST_FAILURE="")
        env.pop("DATASET_ROWS_PER_PATTERN", None)
        env.update(environment)
        return subprocess.run(["make", "run_local"], cwd=self.root, env=env,
                              capture_output=True, text=True, timeout=10)

    def calls(self):
        return [json.loads(line) for line in self.log.read_text().splitlines()] if self.log.exists() else []

    def test_cleans_follows_and_waits_for_every_configured_client(self):
        result = self.run_make()
        self.assertEqual(result.returncode, 0, result.stderr)
        calls = self.calls()
        self.assertEqual(calls[0][-2:], ["config", "--services"])
        self.assertEqual(calls[1][-3:], ["-rf", "/results/client_0", "/results/client_1"])
        self.assertIn("up", calls[2])
        self.assertIn("--build", calls[2])
        self.assertIn("--detach", calls[2])
        self.assertEqual(calls[3][-4:], ["logs", "--follow", "client_0", "client_1"])
        self.assertEqual(calls[4], ["wait", "client_0", "client_1"])
        compose = (self.root / "docker-compose.yaml").read_text()
        self.assertEqual(compose.count("LOCAL_DATASET_ZIP: /datasets/distr_dataset.zip"), 2)
        self.assertIn("DATASET_ROWS_PER_PATTERN: 3", compose)
        self.assertIn("DATASET_ROWS_PER_PATTERN: 1", compose)
        self.assertEqual((self.root / "nodes.env").read_text(), self.config)

    def test_host_row_limit_overrides_every_client_without_changing_nodes_env(self):
        for limit in ("200000", "0"):
            with self.subTest(limit=limit):
                result = self.run_make(DATASET_ROWS_PER_PATTERN=limit)
                self.assertEqual(result.returncode, 0, result.stderr)
                compose = (self.root / "docker-compose.yaml").read_text()
                for index in range(2):
                    block = compose.split(f"  client_{index}:\n", 1)[1].split("\n\n", 1)[0]
                    self.assertIn(f"DATASET_ROWS_PER_PATTERN: {limit}\n", block)
                self.assertEqual((self.root / "nodes.env").read_text(), self.config)

    def test_invalid_host_row_limit_stops_before_compose_or_docker_changes(self):
        for limit in ("-1", "200k", "1.5", ""):
            with self.subTest(limit=limit):
                result = self.run_make(DATASET_ROWS_PER_PATTERN=limit)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("DATASET_ROWS_PER_PATTERN", result.stderr)
                self.assertEqual(self.calls(), [])
                self.assertEqual((self.root / "docker-compose.yaml").read_text(), "previous compose\n")

    def test_failure_of_any_client_fails_the_command(self):
        for client in ("client_0", "client_1"):
            with self.subTest(client=client):
                result = self.run_make(DOCKER_TEST_CODES=json.dumps({client: 7}))
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(self.calls()[-1], ["wait", "client_0", "client_1"])

    def test_invalid_archive_stops_before_compose_or_docker_changes(self):
        self.archive.write_bytes(b"incomplete ZIP")
        result = self.run_make()
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(self.calls(), [])
        self.assertEqual((self.root / "docker-compose.yaml").read_text(), "previous compose\n")

    def test_docker_errors_are_propagated_and_log_errors_still_wait(self):
        for action in ("config", "run", "up", "logs", "wait"):
            with self.subTest(action=action):
                self.log.unlink(missing_ok=True)
                result = self.run_make(DOCKER_TEST_FAILURE=action)
                self.assertNotEqual(result.returncode, 0)
                calls = self.calls()
                if action == "config":
                    self.assertEqual(len(calls), 1)
                if action == "logs":
                    self.assertEqual(calls[-1], ["wait", "client_0", "client_1"])

    def test_one_client_and_empty_client_list(self):
        result = self.run_make(DOCKER_TEST_SERVICES="rabbitmq\nclient_0")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.calls()[-1], ["wait", "client_0"])
        self.log.unlink()
        result = self.run_make(DOCKER_TEST_SERVICES="rabbitmq")
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(len(self.calls()), 1)
