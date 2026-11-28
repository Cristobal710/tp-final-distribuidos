import argparse
import time
import uuid

from tests.full_suite.run import ROOT, command


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--no-build", action="store_true")
    parser.add_argument("--publisher-check", action="store_true")
    parser.add_argument("--skip-large", action="store_true", help="omit the streamed image larger than 64 MiB")
    arguments = parser.parse_args()
    name = "tpq2recovery" + uuid.uuid4().hex[:12]
    if not arguments.no_build:
        command(["docker", "compose", "build", "gateway", "rabbitmq"])
    command(["docker", "network", "create", name], capture=True)
    try:
        command(["docker", "run", "-d", "--name", name, "--hostname", name,
                 "--network", name, "tp-rabbitmq"], capture=True)
        deadline = time.monotonic() + 90
        while True:
            ready = command(["docker", "exec", "--user", "rabbitmq", name, "rabbitmq-diagnostics", "-q", "check_running"],
                            capture=True, check=False, timeout=15)
            if ready.returncode == 0:
                break
            if time.monotonic() >= deadline:
                raise TimeoutError("Q2 recovery broker did not start")
            time.sleep(2)
        command(["docker", "run", "--rm", "--name", name + "-check", "--network", name,
                 "--tmpfs", "/tmp:rw,size=2g",
                 "-e", f"RABBITMQ_TEST_HOST={name}", "-v", f"{ROOT}:/repo:ro", "-w", "/repo",
                 "--entrypoint", "python3", "tp-gateway", "-m", "tests.rabbitmq_q2_check",
                 *(["--skip-large"] if arguments.skip_large else [])], timeout=600)
        if arguments.publisher_check:
            command(["docker", "run", "--rm", "--name", name + "-check", "--network", name,
                     "--tmpfs", "/tmp:rw,size=2g",
                     "-e", f"RABBITMQ_TEST_HOST={name}", "-v", f"{ROOT}:/repo:ro", "-w", "/repo",
                     "--entrypoint", "python3", "tp-gateway", "-m", "tests.rabbitmq_publisher_check"], timeout=120)
    finally:
        command(["docker", "rm", "-f", name + "-check", name], capture=True, check=False, timeout=30)
        command(["docker", "network", "rm", name], capture=True, check=False, timeout=30)


if __name__ == "__main__":
    main()
