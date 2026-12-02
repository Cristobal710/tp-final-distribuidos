import logging
import os
import signal
import sys

from average import Average
from common.client_control import listen_client_control
from common.heartbeat import HeartbeatServer
from common.heartbeat.heartbeat_server import OK, RECOVERING
from common.middleware import MessageMiddlewareQueueRabbitMQ
from common.publisher import ReconnectingPublisher
from common.storage import JsonlRecoveryLog


def close_all(connections):
    for connection in reversed(connections):
        try:
            connection.close()
        except Exception:
            logging.exception("No se pudo cerrar una conexion")


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("pika").setLevel(logging.WARNING)
    heartbeat = HeartbeatServer(int(os.environ["HEARTBEAT_PORT"]))
    heartbeat.set_state(RECOVERING)
    heartbeat.start()
    average_id = int(os.environ["AVERAGE_ID"])
    average_amount = int(os.environ["AVERAGE_AMOUNT"])
    comparator_amount = int(os.environ["COMPARATOR_AMOUNT"])
    processor_amount = int(os.environ["TEXT_PROCESSOR_AMOUNT"])
    if not 0 <= average_id < average_amount or min(comparator_amount, processor_amount) < 1:
        raise ValueError("Configuracion invalida de Average")
    host = os.environ["RABBITMQ_HOST"]
    average_prefix = os.environ["AVERAGE_QUEUE_PREFIX"]
    final_prefix = os.environ["FINAL_AVERAGE_QUEUE_PREFIX"]
    connections = []
    try:
        input_queue = MessageMiddlewareQueueRabbitMQ(host, f"{average_prefix}.{average_id}")
        connections.append(input_queue)
        outputs = [
            ReconnectingPublisher(lambda target=target: MessageMiddlewareQueueRabbitMQ(host, f"{final_prefix}.{target}"))
            for target in range(comparator_amount)
        ]
        worker = Average(average_id, input_queue, outputs, processor_amount,
                         JsonlRecoveryLog(os.environ["DATA_DIR"]), recovered=lambda: heartbeat.set_state(OK))
        connections.append(worker)
        connections.append(listen_client_control(heartbeat, worker.abort, lambda error: worker.stop()))
        signal.signal(signal.SIGTERM, lambda signum, frame: worker.stop())
        worker.run()
    finally:
        close_all(connections)
    return 0


if __name__ == "__main__":
    sys.exit(main())
