import logging
import os
import signal
import sys

from monitor import Monitor
from restarter import BackgroundRestarter, DockerRestarter
from transport import UdpTransport

MONITOR_ID = int(os.environ["MONITOR_ID"])
MONITOR_AMOUNT = int(os.environ["MONITOR_AMOUNT"])
WATCHED_NODES = [name.strip() for name in os.environ["WATCHED_NODES"].split(",") if name.strip()]
HEARTBEAT_PORT = int(os.environ["HEARTBEAT_PORT"])
PING_INTERVAL_SECONDS = float(os.environ["PING_INTERVAL_SECONDS"])
MISSED_PINGS = int(os.environ["MISSED_PINGS"])
RESTART_GRACE_SECONDS = float(os.environ["RESTART_GRACE_SECONDS"])
ELECTION_TIMEOUT_SECONDS = float(os.environ["ELECTION_TIMEOUT_SECONDS"])
DOCKER_SOCKET = os.environ["DOCKER_SOCKET"]
MAX_CONCURRENT_RESTARTS = int(os.environ.get("MAX_CONCURRENT_RESTARTS", "2"))


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    transport = UdpTransport(HEARTBEAT_PORT)
    restart = BackgroundRestarter(DockerRestarter(DOCKER_SOCKET).restart, MAX_CONCURRENT_RESTARTS)
    monitors = [f"monitor_{index}" for index in range(MONITOR_AMOUNT)]
    monitor = Monitor(
        MONITOR_ID, monitors, WATCHED_NODES, transport, restart,
        ping_interval=PING_INTERVAL_SECONDS, missed_pings=MISSED_PINGS,
        grace_seconds=RESTART_GRACE_SECONDS, election_timeout=ELECTION_TIMEOUT_SECONDS,
    )
    signal.signal(signal.SIGTERM, lambda signum, frame: monitor.stop())
    signal.signal(signal.SIGINT, lambda signum, frame: monitor.stop())
    try:
        monitor.run()
    finally:
        monitor.stop()
        if not restart.close(timeout=30):
            logging.warning("Tiempo de cierre agotado; algun reinicio sigue sin confirmar")
        transport.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
