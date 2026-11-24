import hashlib
import logging
import threading
from dataclasses import dataclass, field

from common.protocol import external, internal, q2
from common.publisher.output_queue import OutputQueue
from download import DownloadCancelled, DownloadError
from q2_status import GatewayStatus
from result_payload import OversizedResult, result_chunks


@dataclass
class _ClientState:
    gateway_id: int
    requests: dict = field(default_factory=dict)
    jobs: dict = field(default_factory=dict)
    decisions: dict = field(default_factory=dict)
    settled: set = field(default_factory=set)
    recovered: set = field(default_factory=set)
    unsettled_requests: set = field(default_factory=set)
    closing: bool = False
    suspended: bool = False


class ImageDownloader:
    def __init__(self, downloader_id, open_input_queue, open_control_input, open_results_queue,
                 download_image, recovery_log, payload_store, *, max_result_bytes,
                 max_pending_batches=2, max_pending_bytes=64 * 1024 * 1024,
                 status_retry_seconds=5, results_prefix="resultados", recovered=None, retry_seconds=1):
        if (not 0 < max_result_bytes <= external.MAX_VALUE_SIZE or max_pending_batches < 1
                or max_pending_bytes < max_result_bytes or payload_store.max_bytes < max_result_bytes):
            raise ValueError("Limites del descargador invalidos")
        self._origin = f"image_downloader_{downloader_id}"
        self._open_input_queue, self._open_control_input = open_input_queue, open_control_input
        self._input_queue = self._control_input = None
        self._open_results_queue = open_results_queue
        self._results_queues = {}
        self._results_prefix = results_prefix
        self._download_image = download_image
        self._log, self._payloads = recovery_log, payload_store
        self._max_result_bytes = max_result_bytes
        self._max_pending_batches, self._max_pending_bytes = max_pending_batches, max_pending_bytes
        self._config = dict(format=1, max_result_bytes=max_result_bytes, results_prefix=results_prefix)
        self._outbox = OutputQueue(recovery_log, retire_on_client_done=True)
        self._status = GatewayStatus(downloader_id, status_retry_seconds)
        self._clients, self._finished = {}, set()
        self._lock = threading.RLock()
        self._wake = threading.Event()
        self._stopping = threading.Event()
        self._control_ready = threading.Event()
        self._cancelled = threading.Event()
        self._active = None
        self._recovered = recovered
        self._retry_seconds = retry_seconds
        self._error = None
        self._control_thread = threading.Thread(target=self._consume_control, name=self._origin + "-control")
        self._work_thread = threading.Thread(target=self._work_loop, name=self._origin + "-work")

    def recover(self):
        with self._lock:
            self._clients.clear()
            self._finished.clear()
            self._outbox = OutputQueue(self._log, retire_on_client_done=True)
            for client_id, record in self._log.recover():
                if record is None:
                    self._finished.add(client_id)
                else:
                    self._validate_record(client_id, record)
                    self._apply(client_id, record)
            for state in self._clients.values():
                state.recovered = set(state.jobs) - set(state.decisions)
            if len(self._outbox.items()) > 1 or self._outbox.pending_bytes > self._max_pending_bytes:
                raise ValueError("Capacidad de salida recuperada invalida")
            for client_id in self._finished:
                self._log.finish(client_id)
        for client_id in self._finished:
            self._payloads.delete_client(client_id)
        self._finish_closing()
        self._payloads.reconcile(item.body_ref for item in self._outbox.items() if item.body_ref is not None)

    def run(self):
        self.recover()
        self._control_thread.start()
        try:
            if not self._control_ready.wait(30):
                raise TimeoutError("No arranco el control del descargador")
            self._work_thread.start()
            self._input_queue = self._open_input_queue()
            if not self._stopping.is_set():
                if self._recovered:
                    self._recovered()
                self._input_queue.start_consuming(self._on_message, can_accept=self.can_accept)
        finally:
            self.stop()
            self._control_thread.join()
            if self._work_thread.ident is not None:
                self._work_thread.join()
            if self._input_queue is not None:
                self._input_queue.close()
        if self._error:
            raise self._error

    def can_accept(self):
        with self._lock:
            return (not self._stopping.is_set()
                    and sum(len(state.unsettled_requests) for state in self._clients.values()) < self._max_pending_batches)

    @staticmethod
    def _stop_consumer(queue):
        if queue is not None:
            try:
                queue.stop_consuming()
            except Exception:
                logging.exception("No se pudo detener un consumidor")

    def stop(self):
        with self._lock:
            self._stopping.set()
            self._cancelled.set()
        self._status.cancel_all()
        self._wake.set()
        self._stop_consumer(self._input_queue)
        self._stop_consumer(self._control_input)

    def close(self):
        self.stop()

    def _fail(self, error):
        self._error = error
        logging.error("%s detenido para recuperar: %s", self._origin, error)
        self.stop()

    def _consume_control(self):
        try:
            self._control_input = self._open_control_input()
            self._control_input.run_in_consumer_thread(self._control_ready.set)
            if not self._stopping.is_set():
                self._control_input.start_consuming(self._on_control_message)
        except Exception as error:
            self._fail(error)
        finally:
            self._control_ready.set()
            if self._control_input is not None:
                self._control_input.close()

    def _on_control_message(self, message, ack, nack):
        try:
            kind, value = internal.decode(message)
            q2.envelope(value)
            if kind == internal.MsgType.Q2_STATUS_REPLY:
                self._status.deliver(value)
                ack()
                return
            if kind != internal.MsgType.CLIENT_DONE or value.get("msg_id") != f"gateway_{value['gateway_id']}:done":
                raise external.ProtocolError("Control del descargador invalido")
        except external.ProtocolError as error:
            logging.error("Control del descargador descartado: %s", error)
            ack()
            return
        try:
            with self._lock:
                if self._stopping.is_set():
                    return
                self._client_done(value["client_id"], value["gateway_id"], value["msg_id"])
                ack()
        except Exception as error:
            self._fail(error)
            raise

    def _client_done(self, client_id, gateway_id, input_id):
        if self._closing(client_id):
            return
        self._commit(client_id, dict(type="CLIENT_DONE", gateway_id=gateway_id, input_id=input_id))
        if self._active == client_id:
            self._cancelled.set()
        self._status.cancel_client(client_id)
        self._wake.set()

    def _on_message(self, message, ack, nack):
        try:
            kind, value = internal.decode(message)
            if kind != internal.MsgType.IMAGES:
                raise external.ProtocolError("Entrada del descargador invalida")
            q2.images(value)
        except external.ProtocolError as error:
            logging.error("Pedido de imagen descartado: %s", error)
            ack()
            return
        client_id, request_id = value["client_id"], value["msg_id"]
        signature = hashlib.sha256(message).hexdigest()
        try:
            with self._lock:
                if self._stopping.is_set():
                    return
                if self._closing(client_id):
                    ack()
                    return
                state = self._clients.get(client_id)
                if state and state.gateway_id != value["gateway_id"]:
                    raise ValueError("Cambio el gateway del cliente")
                previous = state.requests.get(request_id) if state else None
                if previous is not None:
                    if previous["signature"] != signature:
                        raise ValueError("Cambio el contenido del pedido de imagen")
                else:
                    if not self.can_accept():
                        nack()
                        return
                    jobs = [dict(job_id=job_id, bio_id=value["bio_id"], name=row.name,
                                 url=row.url, image_url=row.image_url)
                            for job_id, row in zip(value["job_ids"], value["images"])]
                    self._commit(client_id, dict(type="INPUT_ACCEPTED", input=["images", request_id],
                                                 input_sha256=signature, gateway_id=value["gateway_id"],
                                                 bio_id=value["bio_id"], jobs=jobs,
                                                 config=self._config, outputs=[]))
                ack()
                self._wake.set()
        except Exception as error:
            self._fail(error)
            raise

    def _validate_record(self, client_id, record):
        kind = record["type"]
        state = self._clients.get(client_id)
        if kind not in ("INPUT_ACCEPTED", "IMAGE_COMPLETED", "JOB_RESOLVED", "OUTPUT_CONFIRMED", "CLIENT_DONE"):
            raise ValueError("Registro del descargador desconocido")
        if client_id in self._finished or state and state.closing:
            raise ValueError("Registro despues de CLIENT_DONE")
        if "gateway_id" in record:
            q2.count(record["gateway_id"])
            if state and state.gateway_id != record["gateway_id"]:
                raise ValueError("Cambio el gateway del cliente")
        if kind == "INPUT_ACCEPTED":
            if record["config"] != self._config:
                raise ValueError("Cambio la configuracion del descargador")
            if state and record["input"][1] in state.requests:
                raise ValueError("Pedido repetido en journal")
            q2.images(dict(client_id=client_id, gateway_id=record["gateway_id"],
                           msg_id=record["input"][1], bio_id=record["bio_id"],
                           job_ids=[job["job_id"] for job in record["jobs"]],
                           rows=[[job["name"], job["url"], job["image_url"]] for job in record["jobs"]]))
            for job in record["jobs"]:
                if job["bio_id"] != record["bio_id"] or state and job["job_id"] in state.jobs and state.jobs[job["job_id"]] != job:
                    raise ValueError("Cambio la descripcion del trabajo")
        elif kind in ("IMAGE_COMPLETED", "JOB_RESOLVED"):
            job_id = record["job_id"]
            if state is None or job_id not in state.jobs or job_id in state.decisions:
                raise ValueError("Decision sin trabajo pendiente")
            if record["outcome"] not in ("success", "skip"):
                raise ValueError("Decision desconocida")
            if kind == "IMAGE_COMPLETED":
                outputs = record["outputs"]
                if self._outbox.peek() is not None or len(outputs) != 1:
                    raise ValueError("Solo se permite una salida pendiente")
                output = outputs[0]
                if (output["msg_id"] != job_id + ":q2"
                        or output["destination"] != f"{self._results_prefix}.{state.gateway_id}"):
                    raise ValueError("Salida Q2 con identidad invalida")
                if record["outcome"] == "success":
                    self._payloads._path(output["body_ref"])
                else:
                    _, value = internal.decode(output["body"].encode("utf-8"))
                    if value["outcome"] != "skip" or value["client_id"] != client_id or value["msg_id"] != output["msg_id"]:
                        raise ValueError("Descarte Q2 inconsistente")
        elif kind == "OUTPUT_CONFIRMED":
            if not self._outbox.contains((client_id, record["msg_id"], record["destination"])):
                raise ValueError("Confirmacion sin salida pendiente")

    def _commit(self, client_id, record):
        self._validate_record(client_id, record)
        self._log.append(client_id, record)
        self._apply(client_id, record)

    def _apply(self, client_id, record):
        kind = record["type"]
        if kind in ("INPUT_ACCEPTED", "CLIENT_DONE"):
            state = self._clients.setdefault(client_id, _ClientState(record["gateway_id"]))
        else:
            state = self._clients[client_id]
        if kind == "INPUT_ACCEPTED":
            state.requests[record["input"][1]] = dict(signature=record["input_sha256"],
                                                     jobs={job["job_id"] for job in record["jobs"]})
            for job in record["jobs"]:
                state.jobs[job["job_id"]] = job
        elif kind in ("IMAGE_COMPLETED", "JOB_RESOLVED"):
            state.decisions[record["job_id"]] = record["outcome"]
            state.recovered.discard(record["job_id"])
            if kind == "JOB_RESOLVED":
                state.settled.add(record["job_id"])
        elif kind == "OUTPUT_CONFIRMED":
            state.settled.add(record["msg_id"][:-3])
        elif kind == "CLIENT_DONE":
            state.closing = True
        self._outbox.apply(client_id, record)
        state.unsettled_requests = {request_id for request_id, request in state.requests.items()
                                    if not state.closing and not request["jobs"] <= state.settled}

    def _closing(self, client_id):
        state = self._clients.get(client_id)
        return client_id in self._finished or state is not None and state.closing

    def _finish_closing(self):
        with self._lock:
            closing = [client_id for client_id, state in self._clients.items()
                       if state.closing and self._active != client_id]
            for client_id in closing:
                self._log.finish(client_id)
                self._finished.add(client_id)
                del self._clients[client_id]
        for client_id in closing:
            self._payloads.delete_client(client_id)

    def _results_queue(self, gateway_id):
        if gateway_id not in self._results_queues:
            self._results_queues[gateway_id] = self._open_results_queue(gateway_id)
        return self._results_queues[gateway_id]

    def _publish_pending(self, item):
        body = item.body if item.body is not None else self._payloads.read(item.body_ref)
        with self._lock:
            if self._stopping.is_set() or not self._outbox.contains(item.key):
                return
            gateway_id = self._clients[item.client_id].gateway_id
        publisher = self._results_queue(gateway_id)
        with self._lock:
            if self._stopping.is_set() or not self._outbox.contains(item.key):
                return
        try:
            publisher.send(body)
        except Exception as error:
            logging.warning("Salida Q2 %s pendiente: %s", item.message_id, error)
            self._wake.wait(self._retry_seconds)
            return
        with self._lock:
            if self._outbox.contains(item.key) and not self._stopping.is_set():
                self._commit(item.client_id, dict(type="OUTPUT_CONFIRMED", msg_id=item.message_id,
                                                  destination=item.destination))
            settled = not self._outbox.contains(item.key)
        if settled and item.body_ref is not None:
            self._payloads.delete(item.body_ref)

    def _run_job(self, client_id, job):
        job_id = job["job_id"]
        with self._lock:
            if self._closing(client_id) or self._stopping.is_set():
                return
            state = self._clients[client_id]
            gateway_id, recovered = state.gateway_id, job_id in state.recovered
        if recovered:
            reply = self._status.lookup(client_id, gateway_id, job_id, self._results_queue(gateway_id))
            with self._lock:
                if self._closing(client_id) or self._stopping.is_set():
                    return
                if reply["status"] == "RESOLVED":
                    self._commit(client_id, dict(type="JOB_RESOLVED", job_id=job_id, outcome=reply["outcome"]))
                    return
                if reply["status"] == "CLIENT_DONE":
                    self._client_done(client_id, gateway_id, f"gateway_{gateway_id}:done")
                    return
                if reply["status"] != "MISSING":
                    state.suspended = True
                    return
        reference = None
        try:
            data = self._download_image(job["image_url"], stop_event=self._cancelled)
            chunks = result_chunks(client_id, gateway_id, job_id, job["name"], job["url"],
                                   data, self._max_result_bytes)
            reference = self._payloads.save(client_id, job_id + ":q2", chunks)
            output = dict(destination=f"{self._results_prefix}.{gateway_id}", msg_id=job_id + ":q2", body_ref=reference)
            record = dict(type="IMAGE_COMPLETED", job_id=job_id, outcome="success", outputs=[output])
        except (DownloadError, OversizedResult) as error:
            reason = str(error)[:256] or type(error).__name__
            body = internal.encode_q2_outcome(client_id, gateway_id, job_id, "skip", reason=reason)
            if len(body) > self._max_result_bytes:
                raise ValueError("El descarte Q2 no cabe en MAX_RESULT_BYTES")
            record = dict(type="IMAGE_COMPLETED", job_id=job_id, outcome="skip", reason=reason,
                          outputs=[dict(destination=f"{self._results_prefix}.{gateway_id}",
                                        msg_id=job_id + ":q2", body=body.decode("utf-8"))])
        with self._lock:
            if not self._closing(client_id) and not self._stopping.is_set():
                self._commit(client_id, record)
                reference = None
        if reference is not None:
            self._payloads.delete(reference)

    def _work_once(self):
        self._finish_closing()
        with self._lock:
            if self._stopping.is_set():
                return False
            item = self._outbox.peek()
            work = None
            if item is not None:
                client_id = item.client_id
            else:
                for client_id, state in self._clients.items():
                    if not state.closing and not state.suspended:
                        job = next((job for job_id, job in state.jobs.items() if job_id not in state.decisions), None)
                        if job is not None:
                            work = client_id, job
                            break
                if work is None:
                    return False
            self._active = client_id
            self._cancelled = threading.Event()
        try:
            if item is not None:
                self._publish_pending(item)
            else:
                self._run_job(*work)
            return True
        except DownloadCancelled:
            with self._lock:
                if not self._closing(client_id) and not self._stopping.is_set():
                    raise
            return True
        finally:
            with self._lock:
                self._active = None

    def _work_loop(self):
        try:
            while not self._stopping.is_set():
                self._wake.clear()
                if not self._work_once():
                    self._wake.wait(0.2)
            if self._error is None:
                self._finish_closing()
        except Exception as error:
            self._fail(error)
        finally:
            for publisher in self._results_queues.values():
                publisher.close()
