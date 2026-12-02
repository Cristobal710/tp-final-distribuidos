"""One cache state owner, one broker consumer, bounded TCP/reply workers."""
import logging
import errno
import math
import queue
import socket
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass

from common.protocol import cache_protocol, image_stream, q2_stream
from common.protocol.external import ProtocolError


@dataclass(eq=False)
class _Work:
    request: dict | None
    acknowledge: object
    reject: object
    consumer: object
    pending: int = 0
    response: dict | None = None
    active_key: tuple | None = None


class ImageCacheService:
    def __init__(self, storage, open_queue, open_reply, address_for, elected, *,
                 downloader_amount, gateway_ids=(0,), max_transfers=2, max_pending=64,
                 idle_seconds=30.0, on_ready=None, clock=time.monotonic):
        if (type(max_transfers) is not int or max_transfers < 1
                or type(max_pending) is not int or max_pending < max_transfers
                or type(downloader_amount) is not int or downloader_amount < 1
                or not math.isfinite(idle_seconds) or idle_seconds <= 0):
            raise ValueError("Invalid cache capacity/timeouts")
        self.storage = storage
        self._open_queue, self._open_reply, self._address_for = open_queue, open_reply, address_for
        self.elected, self.stopping = elected, threading.Event()
        self.downloader_amount, self.gateway_ids = downloader_amount, set(gateway_ids)
        self.max_transfers, self.max_pending, self.idle_seconds = max_transfers, max_pending, idle_seconds
        self._on_ready, self._clock = on_ready, clock
        self._progress_lock = threading.Lock()
        self._last_progress = clock()
        self._transfer_progress = {}
        self._sockets, self._socket_lock = set(), threading.Lock()
        self._admission_lock, self._admitted = threading.Lock(), 0
        self._consumer = None
        self._lease_stop = threading.Event()
        self.serving = False

    def stop(self):
        self.stopping.set()
        self._lease_stop.set()
        self._close_sockets()

    def pulse(self):
        with self._progress_lock:
            self._last_progress = self._clock()

    def healthy(self, max_idle):
        now = self._clock()
        with self._progress_lock:
            return (now - self._last_progress <= max_idle
                    and all(now - stamp <= max_idle for stamp in self._transfer_progress.values()))

    def _ready(self, value):
        self.serving = value
        if self._on_ready is not None:
            self._on_ready(value)

    def run(self):
        try:
            while not self.stopping.is_set():
                self.pulse()
                if not self.elected.is_set():
                    self.stopping.wait(0.1)
                    continue
                if not self.storage.acquire():
                    self.stopping.wait(0.2)
                    continue
                try:
                    self._serve_owned()
                finally:
                    self._ready(False)
                    self.storage.release()
                self.stopping.wait(0.5)
        finally:
            self._ready(False)

    def _serve_owned(self):
        self._lease_stop = threading.Event()
        self._events = queue.Queue()
        self._active = {}
        self._publishers = {}
        with self._admission_lock:
            self._admitted = 0
        self.state = self.storage.recover(progress=self.pulse)
        if self.stopping.is_set() or not self.elected.is_set():
            return
        self._transfers = ThreadPoolExecutor(max_workers=self.max_transfers, thread_name_prefix='cache-file')
        self._replies = ThreadPoolExecutor(max_workers=1, thread_name_prefix='cache-reply')
        consumer = threading.Thread(target=self._consume, name='cache-requests')
        consumer.start()
        try:
            while (not self.stopping.is_set() and self.elected.is_set()
                   and not self._lease_stop.is_set()):
                self.pulse()
                try:
                    event, value = self._events.get(timeout=0.2)
                except queue.Empty:
                    continue
                if event == 'ready':
                    self._ready(True)
                elif event == 'disconnected':
                    logging.warning("Consumidor de cache desconectado de RabbitMQ: %s", value)
                    self._lease_stop.set()
                elif event == 'message':
                    self._dispatch(*value)
                elif event == 'completed':
                    self._completed(*value)
        finally:
            self._lease_stop.set()
            self._ready(False)
            if self._consumer is not None:
                try:
                    self._consumer.stop_consuming()
                except Exception:
                    pass
            self._close_sockets()
            consumer.join()
            self._transfers.shutdown(wait=True, cancel_futures=True)
            # Connection lifecycle stays on the same reply-worker thread as send().
            try:
                self._replies.submit(self._close_publishers).result()
            finally:
                self._replies.shutdown(wait=True, cancel_futures=True)
            self._consumer = None
            with self._progress_lock:
                self._transfer_progress.clear()
            self._active.clear()
            self.pulse()

    def _can_accept(self, consumer):
        if self._lease_stop.is_set() or self.stopping.is_set() or not self.elected.is_set():
            consumer.stop_consuming()
            return False
        with self._admission_lock:
            return self._admitted < self.max_pending

    def _consume(self):
        consumer = None
        try:
            consumer = self._open_queue()
            self._consumer = consumer
            if self._lease_stop.is_set() or self.stopping.is_set() or not self.elected.is_set():
                return
            # The callback runs once the consumer loop has registered its
            # exclusive subscription and starts processing connection events.
            consumer.run_in_consumer_thread(lambda: self._events.put(('ready', None)))

            def receive(body, ack, nack):
                with self._admission_lock:
                    self._admitted += 1
                self._events.put(('message', (body, ack, nack, consumer)))

            consumer.start_consuming(receive, can_accept=lambda: self._can_accept(consumer))
        except Exception as error:
            self._events.put(('disconnected', error))
        finally:
            if consumer is not None:
                try:
                    consumer.close()
                except Exception:
                    logging.exception("No se pudo cerrar el consumidor de cache")
            self._events.put(('disconnected', 'consumer stopped'))

    def _broker(self, work, action):
        if self._lease_stop.is_set():
            return
        try:
            work.consumer.run_in_consumer_thread(action)
        except Exception as error:
            logging.warning("No se pudo programar el ACK de cache: %s", error)
            self._lease_stop.set()

    def _release_work(self, work):
        if work.active_key is not None and self._active.get(work.active_key) is work:
            del self._active[work.active_key]
        with self._admission_lock:
            self._admitted -= 1

    def _dispatch(self, body, ack, nack, consumer):
        work = _Work(None, ack, nack, consumer)
        try:
            if q2_stream.is_frame(body):
                kind, descriptor, _, _ = q2_stream.decode_frame(body)
                if kind != 'END':
                    raise ProtocolError("Cache accepts only END publication markers")
                self.state.observe(descriptor, gateway_ids=self.gateway_ids)
                self._broker(work, ack)
                self._release_work(work)
                return
            request = cache_protocol.decode(body)
            if request['type'] != 'Q2_CACHE_REQUEST' or request['requester_id'] >= self.downloader_amount:
                raise ProtocolError("Unknown cache requester")
            work.request = request
            method, resource = request['method'], request['resource']
            if resource == 'JOB':
                if method == 'GET':
                    response = cache_protocol.reply(request, 'JOB', **self.state.status(request))
                elif request['action'] == 'REGISTER':
                    response = cache_protocol.reply(request, 'JOB', **self.state.register(request))
                else:
                    response = cache_protocol.reply(request, 'SET_OK', **self.state.publish(request))
                self._reply(work, response)
                return
            if method == 'SET':
                committed = self.state.committed_upload(request)
                if committed is not None:
                    self._reply(work, self._upload_reply(request, committed))
                    return
            key = (request['requester_id'], request['request_id'])
            active = self._active.get(key)
            if active is not None:
                if active.request != request:
                    raise ProtocolError("A live request ID was reused for different work")
                if method == 'GET':
                    self._reply(work, active.response)
                else:
                    self._broker(work, ack)
                    self._release_work(work)
                return
            if method == 'GET':
                reference = self.state.lookup(request)
                if reference is None:
                    self._reply(work, cache_protocol.reply(request, 'MISS'))
                    return
                work.response = cache_protocol.reply(request, 'HIT', size=reference['size'],
                                                     sha256=reference['sha256'])
                work.active_key = key
                self._active[key] = work
                self._submit(work, 'get', lambda: self._push(work, reference), self._transfers)
                self._reply(work, work.response)
            else:
                operation = cache_protocol.operation_id(request)
                active_upload = next((candidate for candidate in self._active.values()
                                      if candidate.request['method'] == 'SET'
                                      and cache_protocol.operation_id(candidate.request) == operation), None)
                if active_upload is not None:
                    if self.state.upload_fingerprint(active_upload.request) != self.state.upload_fingerprint(request):
                        raise ProtocolError("Image operation changed contents while uploading")
                    self._reply(work, cache_protocol.reply(request, 'BUSY', reason='Upload is still completing'))
                    return
                try:
                    self.state.images.check_space(request['size'])
                except OSError as error:
                    if error.errno != errno.ENOSPC:
                        raise
                    self._reply(work, cache_protocol.reply(request, 'BUSY', reason='Insufficient cache disk space'))
                    return
                work.active_key = key
                self._active[key] = work
                self._submit(work, 'set', lambda: self._pull(work), self._transfers)
                self._broker(work, ack)
                # SET's request is received; completion is only the later SET_OK.
                work.acknowledge = None
        except ProtocolError as error:
            logging.warning("Solicitud o marcador de cache invalido: %s", error)
            if work.request is not None:
                self._reply(work, cache_protocol.reply(work.request, 'ERROR', reason=str(error)[:256]))
            else:
                self._broker(work, ack)
                self._release_work(work)

    @staticmethod
    def _upload_reply(request, record):
        return cache_protocol.reply(request, 'SET_OK', size=record['reference']['size'],
                                    sha256=record['reference']['sha256'],
                                    uploaded_sha256=record['reference']['sha256'],
                                    mapped_sha256=record['mapped_sha256'])

    def _submit(self, work, kind, function, executor):
        work.pending += 1
        future = executor.submit(function)
        future.add_done_callback(lambda done: self._events.put(('completed', (work, kind, done))))

    def _reply(self, work, response):
        work.response = response
        self._submit(work, 'reply', lambda: self._send_reply(work), self._replies)

    def _send_reply(self, work):
        if self._lease_stop.is_set():
            return
        key = ('reply', id(work))
        with self._progress_lock:
            self._transfer_progress[key] = self._clock()
        try:
            requester = work.request['requester_id']
            publisher = self._publishers.get(requester)
            if publisher is None:
                publisher = self._publishers[requester] = self._open_reply(requester)
            publisher.send(cache_protocol.encode(work.response))
        finally:
            with self._progress_lock:
                self._transfer_progress.pop(key, None)

    def _close_publishers(self):
        for publisher in self._publishers.values():
            try:
                publisher.close()
            except Exception:
                logging.exception("No se pudo cerrar el publicador de respuestas de cache")
        self._publishers.clear()

    def _completed(self, work, kind, future):
        work.pending -= 1
        try:
            result = future.result()
        except Exception as error:
            logging.warning("Fallo la operacion de cache %s; el solicitante conserva el trabajo pendiente: %s", kind, error)
            if kind == 'reply':
                self._lease_stop.set()
        else:
            if kind == 'set':
                record = self.state.commit_upload(work.request, result)
                self._reply(work, self._upload_reply(work.request, record))
            elif kind == 'reply' and work.acknowledge is not None:
                self._broker(work, work.acknowledge)
                work.acknowledge = None
        if not work.pending:
            self._release_work(work)

    def _check_cancelled(self):
        if self._lease_stop.is_set() or self.stopping.is_set() or not self.elected.is_set():
            raise ConnectionAbortedError("Cache no longer serves this transfer")

    def _progress(self, work, amount=0):
        self._check_cancelled()
        with self._progress_lock:
            self._transfer_progress[id(work)] = self._clock()

    def _connect(self, work):
        self._progress(work)
        connection = socket.create_connection(self._address_for(work.request['requester_id']), self.idle_seconds)
        connection.settimeout(self.idle_seconds)
        with self._socket_lock:
            self._sockets.add(connection)
        try:
            self._check_cancelled()
        except BaseException:
            self._disconnect(connection)
            raise
        return connection

    def _disconnect(self, connection):
        with self._socket_lock:
            self._sockets.discard(connection)
        connection.close()

    def _close_sockets(self):
        with self._socket_lock:
            for connection in self._sockets:
                try:
                    connection.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass

    @staticmethod
    def _header(request, direction, reference):
        result = {key: request[key] for key in ('version', 'client_id', 'job_id', 'requester_id', 'request_id')}
        result.update(direction=direction, size=reference['size'], sha256=reference['sha256'])
        return result

    def _push(self, work, reference):
        connection = None
        try:
            connection = self._connect(work)
            image_stream.send_header(connection, self._header(work.request, 'GET', reference))
            image_stream.send_file(connection, self.state.images.path(reference), reference['size'],
                                   cancelled=self._lease_stop, progress=lambda n: self._progress(work, n))
        finally:
            if connection is not None:
                self._disconnect(connection)
            with self._progress_lock:
                self._transfer_progress.pop(id(work), None)

    def _pull(self, work):
        connection, temporary = None, None
        try:
            connection = self._connect(work)
            header = self._header(work.request, 'SET', work.request)
            image_stream.send_header(connection, header)
            received = image_stream.receive_header(connection)
            if received != header:
                raise ProtocolError("Upload source does not match the registered request")
            temporary = self.state.images.new_temp()
            image_stream.receive_file(connection, temporary, header['size'], header['sha256'],
                                      cancelled=self._lease_stop, progress=lambda n: self._progress(work, n))
            self._check_cancelled()
            return self.state.images.commit(temporary, expected_size=header['size'],
                                            expected_digest=header['sha256'],
                                            progress=lambda n: self._progress(work, n))
        finally:
            if connection is not None:
                self._disconnect(connection)
            if temporary is not None:
                temporary.unlink(missing_ok=True)
            with self._progress_lock:
                self._transfer_progress.pop(id(work), None)
