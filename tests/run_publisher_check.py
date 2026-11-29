"""Run healthy and injected-failure publisher regressions in an isolated Docker network."""
from datetime import datetime, timezone
import os
import re
import subprocess
import time
import uuid

from tests.full_suite.run import ROOT, command


UNEXPECTED = re.compile(
    r"missed heartbeats|ConnectionResetError|StreamLostError|Unexpected connection close|Traceback|\bERROR\b",
    re.IGNORECASE,
)


def wait_broker(name):
    deadline = time.monotonic() + 90
    while True:
        # A root probe can create a root-owned Erlang cookie before broker startup.
        ready = command(["docker", "exec", "--user", "rabbitmq", name, "rabbitmq-diagnostics", "-q", "check_running"],
                        capture=True, check=False, timeout=15)
        if ready.returncode == 0:
            return
        if time.monotonic() >= deadline:
            raise TimeoutError(f"Publisher regression broker did not start: {ready.stdout}")
        time.sleep(2)


def wait_file(path, process, timeout=60):
    deadline = time.monotonic() + timeout
    while not path.exists():
        if process.poll() is not None:
            raise AssertionError(f"Recovery check exited with {process.returncode} before {path.name}")
        if time.monotonic() >= deadline:
            raise TimeoutError(f"Recovery check did not reach {path.name}")
        time.sleep(0.1)


def check_recovery(name, output, arguments):
    failure = output / "failure"
    failure.mkdir()
    container = name + "-recovery"
    arguments = [*arguments, "-v", f"{failure}:/failure", "-e", "PUBLISHER_FAILURE_DIR=/failure"]
    with (output / "client-failure.log").open("w") as log:
        process = subprocess.Popen(
            ["docker", "run", "--rm", "--name", container, *arguments,
             "tp-gateway", "-m", "tests.rabbitmq_publisher_check"],
            cwd=ROOT, stdout=log, stderr=subprocess.STDOUT,
        )
        try:
            wait_file(failure / "ready", process)
            command(["docker", "stop", "--time", "10", name], capture=True, timeout=30)
            wait_file(failure / "disconnected", process)
            command(["docker", "start", name], capture=True, timeout=30)
            wait_broker(name)
            (failure / "resume").touch()
            if process.wait(timeout=45) != 0:
                raise AssertionError(f"Broker recovery check failed; see {output / 'client-failure.log'}")
        finally:
            command(["docker", "rm", "-f", container], capture=True, check=False, timeout=30)
            process.wait(timeout=15)


def main():
    name = "tppublisher" + uuid.uuid4().hex[:12]
    run_id = datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S") + "-" + name[-12:]
    output = ROOT / ".artifacts" / "publisher" / run_id
    output.mkdir(parents=True)
    print(f"Publisher regression artifacts: {output}", flush=True)
    command(["docker", "compose", "build", "gateway", "rabbitmq"])
    command(["docker", "network", "create", name], capture=True)
    arguments = ["--network", name, "--user", f"{os.getuid()}:{os.getgid()}",
                 "-e", f"RABBITMQ_TEST_HOST={name}", "-v", f"{ROOT}:/repo:ro", "-w", "/repo",
                 "--entrypoint", "python3"]
    try:
        command(["docker", "run", "-d", "--name", name, "--hostname", name,
                 "--network", name, "tp-rabbitmq"], capture=True)
        wait_broker(name)
        with (output / "client-healthy.log").open("w") as log:
            healthy = command(["docker", "run", "--rm", "--name", name + "-check", *arguments,
                               "tp-gateway", "-m", "tests.rabbitmq_publisher_check"],
                              stdout=log, timeout=120, check=False)
        broker = command(["docker", "logs", name], capture=True, check=False, timeout=30).stdout
        (output / "broker-healthy.log").write_text(broker)
        client = (output / "client-healthy.log").read_text()
        print(client, end="", flush=True)
        if healthy.returncode:
            raise AssertionError(f"Healthy publisher check failed; see {output}")
        if match := UNEXPECTED.search(client + "\n" + broker):
            raise AssertionError(f"Unexpected healthy-phase error: {match.group(0)}; see {output}")
        print("PASS: no heartbeat closures or client errors during healthy phase", flush=True)
        # Broker loss is intentional here; its client errors are retained separately from healthy logs.
        check_recovery(name, output, arguments)
        print((output / "client-failure.log").read_text(), end="", flush=True)
    finally:
        broker = command(["docker", "logs", name], capture=True, check=False, timeout=30)
        (output / "broker.log").write_text(broker.stdout)
        command(["docker", "rm", "-fv", name + "-check", name + "-recovery", name],
                capture=True, check=False, timeout=30)
        command(["docker", "network", "rm", name], capture=True, check=False, timeout=30)


if __name__ == "__main__":
    main()
