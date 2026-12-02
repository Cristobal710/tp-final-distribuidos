import logging
import os
import signal
import sys

from nltk.corpus import stopwords

from common.client_control import listen_client_control
from common.heartbeat import HeartbeatServer
from common.heartbeat.heartbeat_server import OK, RECOVERING
from common.middleware import MessageMiddlewareExchangeRabbitMQ, MessageMiddlewareQueueRabbitMQ, declare_control_queues
from common.publisher import ReconnectingPublisher
from common.storage import JsonlRecoveryLog
from text_processor import TextProcessor
from words_output import WordsOutput
from q5_output import Q5Output

TEXT_PROCESSOR_ID = int(os.environ["TEXT_PROCESSOR_ID"])
TEXT_PROCESSOR_AMOUNT = int(os.environ["TEXT_PROCESSOR_AMOUNT"])
CLASSIFIER_AMOUNT = int(os.environ["CLASSIFIER_AMOUNT"])
WORD_COUNTER_AMOUNT = int(os.environ["WORD_COUNTER_AMOUNT"])
AVERAGE_AMOUNT = int(os.environ["AVERAGE_AMOUNT"])
COMPARATOR_AMOUNT = int(os.environ["COMPARATOR_AMOUNT"])
RABBITMQ_HOST = os.environ["RABBITMQ_HOST"]
TEXT_QUEUE = os.environ["TEXT_QUEUE"]
CONTROL_EXCHANGE = os.environ["CONTROL_EXCHANGE"]
WORDS_QUEUE_PREFIX = os.environ["WORDS_QUEUE_PREFIX"]
AVERAGE_QUEUE_PREFIX = os.environ["AVERAGE_QUEUE_PREFIX"]
COMPARISON_QUEUE_PREFIX = os.environ["COMPARISON_QUEUE_PREFIX"]
MAX_BATCH_ROWS = int(os.environ["MAX_BATCH_ROWS"])
MAX_BATCH_BYTES = int(os.environ["MAX_BATCH_BYTES"])


# Devuelve las stopwords en ingles y en frances, que se sacan de todos los textos.
def load_stop_words():
    return set(stopwords.words("english")) | set(stopwords.words("french"))


# Levanta el Text processor con sus colas, el control y las salidas de Q3, Q4 y Q5.
def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("pika").setLevel(logging.WARNING)
    if not 0 <= TEXT_PROCESSOR_ID < TEXT_PROCESSOR_AMOUNT:
        raise ValueError("Identidad del procesador fuera del grupo")
    heartbeat = HeartbeatServer(int(os.environ["HEARTBEAT_PORT"]))
    heartbeat.set_state(RECOVERING)
    heartbeat.start()
    declare_control_queues(RABBITMQ_HOST, CONTROL_EXCHANGE, TEXT_PROCESSOR_AMOUNT)
    open_text_queue = lambda: MessageMiddlewareQueueRabbitMQ(RABBITMQ_HOST, TEXT_QUEUE)
    open_control_input = lambda: MessageMiddlewareExchangeRabbitMQ(
        RABBITMQ_HOST, CONTROL_EXCHANGE, [f"{CONTROL_EXCHANGE}.{TEXT_PROCESSOR_ID}"],
        queue_name=f"{CONTROL_EXCHANGE}.{TEXT_PROCESSOR_ID}",
    )
    control_outputs = {
        f"{CONTROL_EXCHANGE}.{i}": ReconnectingPublisher(
            lambda i=i: MessageMiddlewareExchangeRabbitMQ(
                RABBITMQ_HOST, CONTROL_EXCHANGE, [f"{CONTROL_EXCHANGE}.{i}"])
        ) for i in range(TEXT_PROCESSOR_AMOUNT)
    }
    shard_queues = [
        ReconnectingPublisher(
            lambda shard=shard: MessageMiddlewareQueueRabbitMQ(RABBITMQ_HOST, f"{WORDS_QUEUE_PREFIX}.{shard}"))
        for shard in range(WORD_COUNTER_AMOUNT)
    ]
    words_output = WordsOutput(WORDS_QUEUE_PREFIX, shard_queues, MAX_BATCH_ROWS, MAX_BATCH_BYTES)
    average_queues = [
        ReconnectingPublisher(
            lambda shard=shard: MessageMiddlewareQueueRabbitMQ(RABBITMQ_HOST, f"{AVERAGE_QUEUE_PREFIX}.{shard}"))
        for shard in range(AVERAGE_AMOUNT)
    ]
    comparison_queues = [
        ReconnectingPublisher(
            lambda target=target: MessageMiddlewareQueueRabbitMQ(RABBITMQ_HOST, f"{COMPARISON_QUEUE_PREFIX}.{target}"))
        for target in range(COMPARATOR_AMOUNT)
    ]
    q5_output = Q5Output(
        AVERAGE_QUEUE_PREFIX, average_queues, COMPARISON_QUEUE_PREFIX, comparison_queues,
        MAX_BATCH_ROWS, MAX_BATCH_BYTES,
    )
    processor = TextProcessor(
        TEXT_PROCESSOR_ID, open_text_queue, open_control_input, control_outputs, [words_output, q5_output],
        CLASSIFIER_AMOUNT, load_stop_words(), JsonlRecoveryLog(os.environ["DATA_DIR"]),
        max_pending_bytes=int(os.environ["OUTBOX_MAX_PENDING_BYTES"]),
        recovered=lambda: heartbeat.set_state(OK),
    )
    signal.signal(signal.SIGTERM, lambda signum, frame: processor.stop())
    client_control = listen_client_control(heartbeat, processor.abort, processor._fail, processor.client_done)
    try:
        processor.run()
    finally:
        client_control.close()
        processor.close()
        heartbeat.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
