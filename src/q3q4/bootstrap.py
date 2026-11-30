import logging
import os
import signal

from common.client_control import listen_client_control
from common.heartbeat import HeartbeatServer
from common.heartbeat.heartbeat_server import RECOVERING
from common.middleware import MessageMiddlewareQueueRabbitMQ
from common.publisher import ReconnectingPublisher


# Deja listo el proceso de un nodo: configura el log y levanta el heartbeat, que avisa que esta recuperando hasta que
# el nodo termine de reproducir su journal. Devuelve el servidor de heartbeat.
def start_node():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("pika").setLevel(logging.WARNING)
    heartbeat = HeartbeatServer(int(os.environ["HEARTBEAT_PORT"]))
    heartbeat.set_state(RECOVERING)
    return heartbeat.start()


# Arma un publicador que abre la cola de salida recien cuando la usa y mantiene sus heartbeats entre envios.
def publisher_of(host, queue_name):
    return ReconnectingPublisher(lambda: MessageMiddlewareQueueRabbitMQ(host, queue_name))


# Corre el nodo hasta que termine o reciba SIGTERM y despues apaga el heartbeat.
def run_stage(stage, heartbeat):
    signal.signal(signal.SIGTERM, lambda signum, frame: stage.stop())
    client_control = listen_client_control(heartbeat, stage.abort, lambda error: stage.stop())
    try:
        stage.run()
    finally:
        client_control.close()
        heartbeat.stop()
    return 0
