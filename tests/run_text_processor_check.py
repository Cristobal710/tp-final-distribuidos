"""Run text processor SIGKILL checks with an isolated RabbitMQ and production main.py."""
import argparse
import json
import os
import uuid

from tests.full_suite.run import ROOT, command
from tests.run_publisher_check import wait_broker


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--no-build", action="store_true")
    args = parser.parse_args()
    name = "tptextrecovery" + uuid.uuid4().hex[:12]
    if not args.no_build:
        command(["docker", "compose", "build", "rabbitmq", "text_processor_0"])
    config = json.loads(command(["docker", "compose", "config", "--format", "json"], capture=True).stdout)
    image = config["services"]["text_processor_0"].get("image", config["name"] + "-text_processor_0")
    command(["docker", "network", "create", name], capture=True)
    try:
        command(["docker", "run", "-d", "--name", name, "--hostname", name,
                 "--network", name, "tp-rabbitmq"], capture=True)
        wait_broker(name)
        command(["docker", "run", "--rm", "--name", name + "-check", "--network", name,
                 "--user", f"{os.getuid()}:{os.getgid()}", "-e", f"RABBITMQ_TEST_HOST={name}",
                 "-v", f"{ROOT}:/repo:ro", "-w", "/repo", "--entrypoint", "python3",
                 image, "-m", "tests.rabbitmq_text_processor_check"], timeout=180)
    finally:
        command(["docker", "rm", "-fv", name + "-check", name], capture=True, check=False, timeout=30)
        command(["docker", "network", "rm", name], capture=True, check=False, timeout=30)


if __name__ == "__main__":
    main()
