import logging
import socket
import threading
import uuid

from common.protocol import articles, external, internal

CLIENT_CONTROL_RETRY_SECONDS = 1


# Acepta clientes por TCP y publica sus articulos en la cola de clasificacion, con un hilo por cliente.
class Server:

    def __init__(self, host, port, gateway_id, open_classification_queue, results=None, client_control=None):
        self._address = (host, port)
        self._gateway_id = gateway_id
        self._open_classification_queue = open_classification_queue
        self._server_socket = None
        self._lock = threading.Lock()
        self._clients = []
        self._stopping = False
        self._stopped = threading.Event()
        self._results = results
        self._client_control = client_control
        if results is not None:
            results.on_failure = self.stop

    # Escucha conexiones y lanza un hilo por cliente hasta que se pida parar.
    def run(self):
        try:
            if self._results is not None:
                self._results.start()
            if self._stopping:
                return
            self._server_socket = socket.create_server(self._address)
            logging.info(f"Escuchando en {self._address[0]}:{self._address[1]}")
            while not self._stopping:
                try:
                    client_socket, address = self._server_socket.accept()
                except OSError:
                    if self._stopping:
                        break
                    raise
                handler = threading.Thread(target=self._handle_client, args=(client_socket, address))
                with self._lock:
                    self._clients.append((handler, client_socket))
                handler.start()
        finally:
            if self._server_socket is not None:
                self._server_socket.close()
            self._stop_clients()
            if self._results is not None:
                self._results.close()
            if self._client_control is not None:
                self._client_control.close()
        logging.info("Gateway detenido")

    # Deja de aceptar clientes, destrabando el accept desde el handler de SIGTERM.
    def stop(self):
        self._stopping = True
        self._stopped.set()
        if self._results is not None:
            self._results.wake_waiters()
        if self._server_socket is None:
            return
        try:
            self._server_socket.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        self._server_socket.close()

    # Corta los sockets de los clientes y espera a que terminen sus hilos.
    def _stop_clients(self):
        with self._lock:
            clients = list(self._clients)
        for _, client_socket in clients:
            try:
                client_socket.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
        for handler, _ in clients:
            handler.join()

    # Recibe los batches de un cliente, se queda con las columnas necesarias y los publica hasta el fin de datos.
    def _handle_client(self, client_socket, address):
        client_id = uuid.uuid4().hex
        logging.info(f"Cliente {client_id} conectado desde {address[0]}:{address[1]}")
        classification_queue = None
        session = self._results.register(client_id, client_socket) if self._results is not None else None
        batches = 0
        completed = False
        with client_socket:
            try:
                classification_queue = self._open_classification_queue()
                while True:
                    msg_type, value = external.receive_message(client_socket)
                    if msg_type == external.MsgType.ARTICLES:
                        self._publish_articles(classification_queue, client_id, f"b{batches}",
                                               articles.decode_batch(value))
                        batches += 1
                    elif msg_type == external.MsgType.END_OF_DATA:
                        if self._results is not None:
                            self._results.finish_input(client_id, batches)
                        self._publish_end_of_data(classification_queue, client_id, batches)
                        classification_queue.close()
                        classification_queue = None
                        completed = session is None or self._wait_results(client_id, client_socket, session)
                        return
            except (ConnectionError, OSError):
                if not self._stopping:
                    logging.error(f"Cliente {client_id}: se cortó la conexión antes del fin de los datos")
            except external.ProtocolError as e:
                logging.error(f"Cliente {client_id}: mensaje inválido: {e}")
            except Exception as e:
                logging.error(f"Cliente {client_id}: no se pudo publicar en clasificacion: {e}")
            finally:
                if classification_queue is not None:
                    classification_queue.close()
                if self._results is not None:
                    self._results.unregister(client_id)
                if completed:
                    self._notify(client_id, internal.encode_client_done(client_id, self._gateway_id), "CLIENT_DONE")
                else:
                    self._notify(client_id, internal.encode_client_abort(client_id, self._gateway_id), "CLIENT_ABORT")

    def _wait_results(self, client_id, client_socket, session):
        while not self._stopping:
            if session.done.is_set():
                return not session.failed
            if not session.wakeup.wait(client_socket):
                continue
            # ALL_DONE can reach the client just before its sender marks done.
            # Serialize with that sender before interpreting the client's EOF.
            with session.lock:
                if session.done.is_set():
                    return not session.failed
                if self._stopping:
                    break
                try:
                    extra = client_socket.recv(1, socket.MSG_PEEK)
                except OSError:
                    extra = b""
                if extra:
                    raise external.ProtocolError("Datos adicionales despues de END_OF_DATA")
                logging.error(f"Cliente {client_id}: se desconectó esperando resultados")
                return False
        return False

    def _notify(self, client_id, message, what):
        if self._client_control is None:
            return
        while not self._stopping:
            try:
                self._client_control.send(message)
                logging.info(f"Cliente {client_id}: {what} publicado")
                return
            except Exception as e:
                logging.warning(f"Cliente {client_id}: {what} pendiente, se reintenta: {e}")
                self._stopped.wait(CLIENT_CONTROL_RETRY_SECONDS)

    # Publica un batch de articulos del cliente en la cola de clasificacion.
    def _publish_articles(self, classification_queue, client_id, msg_id, article_list):
        classification_queue.send(internal.encode_articles(client_id, self._gateway_id, article_list, msg_id))
        logging.info(f"Cliente {client_id}: {len(article_list)} artículos publicados en clasificacion")

    # Publica el fin de datos del cliente en la cola de clasificacion, con la cantidad de batches que publico.
    def _publish_end_of_data(self, classification_queue, client_id, batches):
        origin = f"gateway_{self._gateway_id}"
        classification_queue.send(internal.encode_eof(client_id, self._gateway_id, origin, batches, batches, batches,
                                                       msg_id=f"{origin}:eof"))
        logging.info(f"Cliente {client_id}: EOF publicado en clasificacion ({batches} batches)")
