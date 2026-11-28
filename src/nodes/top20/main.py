import os
import sys
from pathlib import Path

from common.heartbeat.heartbeat_server import OK
from common.middleware import MessageMiddlewareQueueRabbitMQ
from common.storage import JsonlRecoveryLog
from q3q4.bootstrap import publisher_of, run_stage, start_node
from top20 import Top20

TOP20_ID = int(os.environ["TOP20_ID"])
WORD_COUNTER_AMOUNT = int(os.environ["WORD_COUNTER_AMOUNT"])
RABBITMQ_HOST = os.environ["RABBITMQ_HOST"]
TOP20_QUEUE_PREFIX = os.environ["TOP20_QUEUE_PREFIX"]
RESULTS_QUEUE_PREFIX = os.environ["RESULTS_QUEUE_PREFIX"]
TOP_SIZE = int(os.environ["TOP_SIZE"])
IDLE_SECONDS = float(os.environ["PUBLISHER_IDLE_SECONDS"])
DATA_DIR = Path(os.environ["DATA_DIR"])


# Levanta el Top 20 final, que recupera su estado del journal antes de consumir, y lo apaga limpio ante SIGTERM.
def main():
    heartbeat = start_node()
    top = Top20(
        TOP20_ID,
        lambda: MessageMiddlewareQueueRabbitMQ(RABBITMQ_HOST, f"{TOP20_QUEUE_PREFIX}.{TOP20_ID}"),
        lambda destination: publisher_of(RABBITMQ_HOST, destination, IDLE_SECONDS),
        RESULTS_QUEUE_PREFIX, WORD_COUNTER_AMOUNT, TOP_SIZE, JsonlRecoveryLog(DATA_DIR / "journal"),
        max_pending_bytes=int(os.environ["OUTBOX_MAX_PENDING_BYTES"]),
        recovered=lambda: heartbeat.set_state(OK),
    )
    return run_stage(top, heartbeat)


if __name__ == "__main__":
    sys.exit(main())
