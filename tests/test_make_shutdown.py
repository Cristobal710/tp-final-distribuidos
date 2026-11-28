import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest


@unittest.skipUnless(shutil.which('make'), 'Make shutdown recipe is tested on a host with make installed')
class MakeShutdownTest(unittest.TestCase):
    def test_down_stops_supervision_before_workers_even_without_monitors(self):
        root = Path(__file__).resolve().parents[1]
        monitored = 'rabbitmq\nmonitor_0\nmonitor_2\nimage_cache_0\n'
        for services, failure in ((monitored, ''), ('rabbitmq\n', ''),
                                  (monitored, 'config'), (monitored, 'monitor-stop')):
            with self.subTest(services=services, failure=failure), tempfile.TemporaryDirectory() as directory:
                directory = Path(directory)
                executable = directory / 'docker'
                executable.write_text('#!/usr/bin/env python3\n'
                                      'import json, os, sys\n'
                                      'with open(os.environ["DOCKER_TEST_LOG"], "a") as log:\n'
                                      '    log.write(json.dumps(sys.argv[1:]) + "\\n")\n'
                                      'failure = os.environ["DOCKER_TEST_FAILURE"]\n'
                                      'if (failure == "config" and "config" in sys.argv or\n'
                                      '    failure == "monitor-stop" and "35" in sys.argv):\n'
                                      '    sys.exit(42)\n'
                                      'if sys.argv[-2:] == ["config", "--services"]:\n'
                                      '    print(os.environ["DOCKER_TEST_SERVICES"])\n')
                executable.chmod(0o755)
                log = directory / 'calls'
                environment = dict(os.environ, PATH=str(directory) + os.pathsep + os.environ['PATH'],
                                   DOCKER_TEST_LOG=str(log), DOCKER_TEST_SERVICES=services,
                                   DOCKER_TEST_FAILURE=failure)
                result = subprocess.run(['make', 'down'], cwd=root, env=environment,
                                        capture_output=True, text=True, timeout=10)
                self.assertEqual(result.returncode == 0, not failure, result.stderr)
                calls = [json.loads(line) for line in log.read_text().splitlines()]
                actions = [call[call.index('stop'):] if 'stop' in call else ['down']
                           for call in calls if 'stop' in call or 'down' in call]
                expected = [['stop', '-t', '5', 'chaos_monkey']]
                if 'monitor_0' in services and failure != 'config':
                    expected.append(['stop', '-t', '35', 'monitor_0', 'monitor_2'])
                if not failure:
                    expected.extend([['stop', '-t', '5'], ['down']])
                self.assertEqual(actions, expected)
