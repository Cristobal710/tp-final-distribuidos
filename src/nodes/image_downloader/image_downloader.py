"""Q2 durable jobs: cache coordination, bounded HTTP attempts and file publication."""
import hashlib
import logging
import math
import threading
import time
from dataclasses import dataclass, field

from common.client_control.cleanup import ClientCleanup
from common.protocol import external, internal, q2, q2_stream
from cache_client import CacheUnavailable
from download import DownloadCancelled, DownloadError

BACKOFFS = (15, 30, 45, 60)
MAX_ATTEMPTS = 5


@dataclass
class _Job:
    description: dict
    attempts: int = 0
    attempt_active: bool = False
    next_attempt_at: float = 0
    raw: dict = None
    cached: bool = False
    selected: dict = None
    output_published: bool = False
    settled: bool = False
    retry_at: float = 0
    infrastructure_failure: str = None
    registered: bool = False


@dataclass
class _ClientState:
    gateway_id: int
    requests: dict = field(default_factory=dict)
    jobs: dict = field(default_factory=dict)
    unsettled_requests: set = field(default_factory=set)


class ImageDownloader(ClientCleanup):
    def __init__(self, downloader_id, open_input_queue, open_control_input, open_results_queue,
                 download_image, recovery_log, image_store, *, cache, open_marker_queue,
                 max_pending_batches=2, results_prefix="resultados", recovered=None,
                 retry_seconds=1, chunk_bytes=65536, clock=time.time):
        if (downloader_id < 0 or max_pending_batches < 1 or not math.isfinite(retry_seconds)
                or retry_seconds <= 0 or not 1 <= chunk_bytes <= q2_stream.MAX_CHUNK_BYTES):
            raise ValueError("Configuracion invalida del descargador")
        self.downloader_id = downloader_id
        self._origin = f"image_downloader_{downloader_id}"
        self._open_input_queue, self._open_control_input = open_input_queue, open_control_input
        self._open_results_queue, self._open_marker_queue = open_results_queue, open_marker_queue
        self._input_queue = self._control_input = None
        self._results_queues, self._marker_queues = {}, {}
        self._download_image = download_image
        self._log, self._images, self._cache = recovery_log, image_store, cache
        self._max_pending_batches = max_pending_batches
        self._chunk_bytes = chunk_bytes
        self._config = dict(format=2, results_prefix=results_prefix)
        self._clock, self._retry_seconds, self._recovered = clock, retry_seconds, recovered
        self._clients, self._finished = {}, set()
        self._lock = threading.RLock()
        self._wake = threading.Condition(self._lock)
        self._stopping, self._control_ready = threading.Event(), threading.Event()
        self._error = None
        self._work_thread = threading.Thread(target=self._work_loop, name=self._origin + "-work")
        self._control_thread = threading.Thread(target=self._consume_control, name=self._origin + "-control")

    def recover(self):
        with self._lock:
            self._clients.clear()
            self._finished.clear()
            for client_id, record in self._log.recover():
                if record is None:
                    self._finished.add(client_id)
                else:
                    self._validate_record(client_id, record)
                    self._apply(client_id, record)
            for client_id, state in self._clients.items():
                for job_id, job in state.jobs.items():
                    if job.infrastructure_failure and job.raw is None and not job.settled:
                        raise OSError(f"Q2 {client_id}/{job_id} requiere recuperar su archivo: {job.infrastructure_failure}")
                    if job.raw is not None and not job.settled:
                        self._images.validate(job.raw)
                    if job.attempt_active and job.raw is None and job.selected is None and not job.settled:
                        self._failed_attempt(client_id, job_id, "wikimedia_attempt_interrupted")
            self._cleanup_settled()
            self._images.reconcile(job.raw for state in self._clients.values() for job in state.jobs.values()
                                   if job.raw is not None and not job.settled)

    def run(self):
        self.recover()
        self._cache.start()
        self._control_thread.start()
        try:
            if not self._control_ready.wait(30):
                raise TimeoutError("No arranco el control del descargador")
            if self._error is not None:
                raise self._error
            self._work_thread.start()
            self._input_queue = self._open_input_queue()
            if not self._stopping.is_set():
                if self._recovered:
                    self._recovered()
                self._input_queue.start_consuming(self._on_message, can_accept=self.can_accept)
        finally:
            self.stop()
            if self._control_thread.ident is not None:
                self._control_thread.join()
            if self._work_thread.ident is not None:
                self._work_thread.join()
            self._cache.close()
            if self._input_queue is not None:
                self._input_queue.close()
        if self._error is not None:
            raise self._error

    def can_accept(self):
        with self._lock:
            return (not self._stopping.is_set()
                    and sum(len(state.unsettled_requests) for state in self._clients.values()) < self._max_pending_batches)

    @staticmethod
    def _stop_consumer(consumer):
        if consumer is not None:
            try:
                consumer.stop_consuming()
            except Exception:
                logging.exception("No se pudo detener un consumidor")

    def stop(self):
        with self._wake:
            self._stopping.set()
            self._wake.notify_all()
        self._stop_consumer(self._input_queue)
        self._stop_consumer(self._control_input)
        self._cache.close()

    close = stop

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
            self._cache.deliver(message)
        except (ValueError, external.ProtocolError) as error:
            logging.warning("Respuesta de cache descartada: %s", error)
        ack()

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
                if client_id in self._finished:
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
                                 article_url=row.url, image_url=row.image_url)
                            for job_id, row in zip(value["job_ids"], value["images"])]
                    self._commit(client_id, dict(type="INPUT_ACCEPTED", input_id=request_id,
                                                 input_sha256=signature, gateway_id=value["gateway_id"],
                                                 bio_id=value["bio_id"], jobs=jobs, config=self._config))
                ack()
                self._wake.notify_all()
        except Exception as error:
            self._fail(error)
            raise

    def _validate_record(self, client_id, record):
        kind = record.get("type")
        state = self._clients.get(client_id)
        if client_id in self._finished:
            raise ValueError("Registro despues de cierre terminal")
        if kind == "INPUT_ACCEPTED":
            if record["config"] != self._config:
                raise ValueError("Journal Q2 incompatible; requiere despliegue coordinado")
            if state and (state.gateway_id != record["gateway_id"] or record["input_id"] in state.requests):
                raise ValueError("Pedido duplicado/inconsistente en journal")
            q2.images(dict(client_id=client_id, gateway_id=record["gateway_id"], msg_id=record["input_id"],
                           bio_id=record["bio_id"], job_ids=[job["job_id"] for job in record["jobs"]],
                           rows=[[job["name"], job["article_url"], job["image_url"]] for job in record["jobs"]]))
            for description in record["jobs"]:
                if (description["bio_id"] != record["bio_id"] or state and description["job_id"] in state.jobs
                        and state.jobs[description["job_id"]].description != description):
                    raise ValueError("Cambio la descripcion del trabajo")
            return
        if state is None or record.get("job_id") not in state.jobs:
            raise ValueError("Registro sin trabajo pendiente")
        job = state.jobs[record["job_id"]]
        if job.settled:
            raise ValueError("Registro despues de publicacion final")
        if kind == "WIKIMEDIA_ATTEMPT_STARTED":
            if (job.raw is not None or job.selected is not None or job.attempt_active
                    or record["attempt"] != job.attempts + 1 or record["attempt"] > MAX_ATTEMPTS):
                raise ValueError("Intento Wikimedia invalido")
        elif kind == "WIKIMEDIA_ATTEMPT_FAILED":
            if (not job.attempt_active or record["attempt"] != job.attempts
                    or not math.isfinite(record["next_attempt_at"])):
                raise ValueError("Fallo Wikimedia invalido")
        elif kind == "RAW_IMAGE_READY":
            if job.raw is not None or job.selected is not None:
                raise ValueError("Imagen local repetida")
            self._images.path(record["reference"])
        elif kind == "INFRASTRUCTURE_FAILED":
            if not job.attempt_active or not isinstance(record.get("reason"), str):
                raise ValueError("Fallo de infraestructura sin intento activo")
        elif kind == "RESULT_READY":
            if job.selected is not None:
                raise ValueError("Resultado seleccionado repetido")
            descriptor = record["descriptor"]
            # Encoding performs the full shared descriptor validation.
            q2_stream.encode_frame("SKIP" if descriptor["outcome"] == "skip" else "BEGIN", descriptor)
            if (descriptor["client_id"] != client_id or descriptor["job_id"] != record["job_id"]
                    or descriptor["gateway_id"] != state.gateway_id or descriptor["owner_id"] != self.downloader_id):
                raise ValueError("Resultado para otro trabajo")
            if descriptor["outcome"] == "success" and (job.raw is None or any(
                    descriptor[key] != job.raw[key] for key in ("size", "sha256"))):
                raise ValueError("Resultado sin imagen local consistente")
        elif kind == "OUTPUT_PUBLISHED":
            if job.selected is None or job.output_published:
                raise ValueError("Publicacion sin resultado pendiente")
        elif kind == "CACHE_PUBLICATION_CONFIRMED":
            if record.get("outcome") not in ("success", "skip"):
                raise ValueError("Publicacion final sin decision")
        else:
            raise ValueError("Registro del descargador desconocido")

    def _commit(self, client_id, record):
        with self._lock:
            self._validate_record(client_id, record)
            self._log.append(client_id, record)
            self._apply(client_id, record)

    def _apply(self, client_id, record):
        kind = record["type"]
        if kind == "INPUT_ACCEPTED":
            state = self._clients.setdefault(client_id, _ClientState(record["gateway_id"]))
            state.requests[record["input_id"]] = dict(signature=record["input_sha256"],
                                                    jobs={job["job_id"] for job in record["jobs"]})
            for description in record["jobs"]:
                state.jobs.setdefault(description["job_id"], _Job(description))
        else:
            state = self._clients[client_id]
            job = state.jobs[record["job_id"]]
            if kind == "WIKIMEDIA_ATTEMPT_STARTED":
                job.attempts, job.attempt_active = record["attempt"], True
            elif kind == "WIKIMEDIA_ATTEMPT_FAILED":
                job.attempt_active = False
                job.next_attempt_at = record["next_attempt_at"]
            elif kind == "RAW_IMAGE_READY":
                job.raw, job.cached, job.attempt_active = record["reference"], record["cached"], False
            elif kind == "INFRASTRUCTURE_FAILED":
                job.infrastructure_failure = record["reason"]
                job.attempt_active = False
            elif kind == "RESULT_READY":
                job.selected, job.attempt_active = record["descriptor"], False
            elif kind == "OUTPUT_PUBLISHED":
                job.output_published = True
            elif kind == "CACHE_PUBLICATION_CONFIRMED":
                job.settled = True
        settled = {key for key, job in state.jobs.items() if job.settled}
        state.unsettled_requests = {key for key, request in state.requests.items() if not request["jobs"] <= settled}

    def _failed_attempt(self, client_id, job_id, reason):
        job = self._clients[client_id].jobs[job_id]
        delay = BACKOFFS[job.attempts - 1] if job.attempts < MAX_ATTEMPTS else 0
        self._commit(client_id, dict(type="WIKIMEDIA_ATTEMPT_FAILED", job_id=job_id,
                                     attempt=job.attempts, next_attempt_at=self._clock() + delay, reason=reason[:256]))

    def _select(self, client_id, job_id, *, reason=None):
        state = self._clients[client_id]
        job = state.jobs[job_id]
        fields = dict(size=job.raw["size"], sha256=job.raw["sha256"]) if reason is None else dict(outcome="skip", reason=reason)
        descriptor = q2_stream.make_descriptor(client_id, state.gateway_id, job_id, self.downloader_id,
                                               job.description["name"], job.description["article_url"],
                                               chunk_bytes=self._chunk_bytes, **fields)
        self._commit(client_id, dict(type="RESULT_READY", job_id=job_id, descriptor=descriptor))

    def _publisher(self, gateway_id, marker=False):
        publishers, factory = (self._marker_queues, self._open_marker_queue) if marker else (self._results_queues, self._open_results_queue)
        if gateway_id not in publishers:
            publishers[gateway_id] = factory(gateway_id)
        return publishers[gateway_id]

    def _check_stop(self):
        if self._stopping.is_set():
            raise DownloadCancelled()

    def _send_result(self, client_id, job_id, body_proof):
        state, job = self._clients[client_id], self._clients[client_id].jobs[job_id]
        descriptor = job.selected
        self._check_stop()
        try:
            if descriptor["outcome"] == "skip":
                self._publisher(state.gateway_id).send(q2_stream.encode_frame("SKIP", descriptor))
            else:
                if not body_proof:
                    publisher = self._publisher(state.gateway_id)
                    publisher.send(q2_stream.encode_frame("BEGIN", descriptor))
                    with self._images.path(job.raw).open("rb") as file:
                        for index in range(descriptor["chunk_count"]):
                            self._check_stop()
                            data = file.read(descriptor["chunk_bytes"])
                            publisher.send(q2_stream.encode_frame("CHUNK", descriptor, data=data, index=index))
                self._check_stop()
                self._publisher(state.gateway_id, marker=True).send(q2_stream.encode_frame("END", descriptor))
        except DownloadCancelled:
            raise
        except Exception as error:
            # No publication record is written until every send was confirmed.
            raise CacheUnavailable(f"Publicacion pendiente: {error}") from error
        self._commit(client_id, dict(type="OUTPUT_PUBLISHED", job_id=job_id))

    def _cleanup_settled(self):
        live = {job.raw["path"] for state in self._clients.values() for job in state.jobs.values()
                if job.raw is not None and not job.settled}
        for state in self._clients.values():
            for job in state.jobs.values():
                if job.settled and job.raw is not None:
                    if job.raw["path"] not in live:
                        self._images.delete(job.raw)
                    job.raw = None

    def _resolve(self, client_id, job_id, outcome):
        job = self._clients[client_id].jobs[job_id]
        reference = job.raw
        self._commit(client_id, dict(type="CACHE_PUBLICATION_CONFIRMED", job_id=job_id, outcome=outcome))
        if reference is not None:
            still_used = any(other.raw is not None and not other.settled and other.raw["path"] == reference["path"]
                             for state in self._clients.values() for other in state.jobs.values())
            if not still_used:
                self._images.delete(reference)
            # Keep the historical reference in the journal; no need to repeat
            # deletion/fsync for every previously completed job at each result.
            job.raw = None

    def _run_job(self, client_id, job_id):
        state, job = self._clients[client_id], self._clients[client_id].jobs[job_id]
        self._check_stop()
        description = {key: job.description[key] for key in ("name", "article_url", "image_url")}
        if not job.registered:
            # Registration is also an idempotent lookup. Do it after every
            # restart so a duplicate input cannot bypass description validation.
            status = self._cache.register(client_id, job_id, description)
            job.registered = True
        else:
            status = self._cache.get_job(client_id, job_id)
            if status.get("owner_id") is None:
                status = self._cache.register(client_id, job_id, description)
        publication = status.get("publication_state", "UNCONFIRMED")
        evidence = status.get("evidence")
        if publication == "PUBLISHED_TO_GATEWAY_QUEUE":
            if job.selected is not None and evidence != q2_stream.publication_evidence(job.selected):
                raise ValueError("La publicacion del cache no coincide con el resultado privado")
            self._resolve(client_id, job_id, evidence["outcome"])
            return
        if status.get("owner_id") != self.downloader_id:
            job.retry_at = self._clock() + self._retry_seconds
            return
        if job.selected is not None:
            expected = q2_stream.publication_evidence(job.selected)
            if evidence is not None and evidence != expected:
                raise ValueError("La evidencia de publicacion no coincide con el resultado privado")
            if not job.output_published:
                self._send_result(client_id, job_id, publication == "BODY_PUBLISHED")
            self._cache.published(client_id, job_id, expected)
            self._resolve(client_id, job_id, job.selected["outcome"])
            return
        if publication == "BODY_PUBLISHED":
            raise ValueError("Evidencia de publicacion sin RESULT_READY privado")
        if job.raw is not None:
            if not job.cached:
                self._cache.set_image(client_id, job_id, job.description["image_url"], job.raw)
                job.cached = True
            self._select(client_id, job_id)
            return
        if job.attempts >= MAX_ATTEMPTS:
            self._select(client_id, job_id, reason="wikimedia_attempts_exhausted")
            return
        image_url = job.description["image_url"]
        if not isinstance(image_url, str) or not image_url.strip():
            self._select(client_id, job_id, reason="invalid_image_url")
            return
        reference = self._cache.get_image(client_id, job_id, image_url)
        if reference is not None:
            self._commit(client_id, dict(type="RAW_IMAGE_READY", job_id=job_id, reference=reference, cached=True))
            return
        if self._clock() < job.next_attempt_at:
            return
        try:
            self._images.check_space()
        except OSError as error:
            # Admission failure precedes HTTP_STARTED. Retain the job and
            # retry when disk space returns without spending the origin budget.
            raise CacheUnavailable(f"Almacenamiento local sin capacidad: {error}") from error
        self._commit(client_id, dict(type="WIKIMEDIA_ATTEMPT_STARTED", job_id=job_id,
                                     attempt=job.attempts + 1, started_at=self._clock()))
        try:
            reference = self._download_image(image_url, store=self._images, stop_event=self._stopping)
        except OSError as error:
            # A known local-write failure is not an interrupted origin request.
            # Preserve that distinction through restart, including attempt five.
            self._commit(client_id, dict(type="INFRASTRUCTURE_FAILED", job_id=job_id, reason=str(error)[:256]))
            raise
        except DownloadError as error:
            self._failed_attempt(client_id, job_id, str(error))
            if not error.retryable:
                self._select(client_id, job_id, reason=str(error)[:256] or "invalid_image")
            elif job.attempts == MAX_ATTEMPTS:
                self._select(client_id, job_id, reason="wikimedia_attempts_exhausted")
            return
        self._commit(client_id, dict(type="RAW_IMAGE_READY", job_id=job_id, reference=reference, cached=False))

    def _candidates(self):
        pending = [(client_id, job_id, job) for client_id, state in self._clients.items()
                   for job_id, job in state.jobs.items() if not job.settled]
        retained = [item for item in pending if item[2].raw is not None or item[2].selected is not None]
        return retained if retained else pending

    def _resume_input(self):
        if self._input_queue is not None:
            self._input_queue.resume_consuming()

    def _work_once(self):
        with self._lock:
            if self._stopping.is_set():
                return False
            now = self._clock()
            candidates = self._candidates()
            work = next((item for item in candidates if item[2].retry_at <= now and
                         (item[2].raw is not None or item[2].selected is not None or item[2].next_attempt_at <= now)), None)
        if work is None:
            return False
        client_id, job_id, job = work
        try:
            self._run_job(client_id, job_id)
        except CacheUnavailable as error:
            logging.warning("Q2 %s/%s pendiente: %s", client_id, job_id, error)
            job.retry_at = self._clock() + self._retry_seconds
        except Exception:
            with self._lock:
                if client_id not in self._finished:
                    raise
            logging.info("Cliente %s: trabajo Q2 %s omitido; el estado del cliente ya se cerro", client_id, job_id)
        self._resume_input()
        return True

    def _drop_extra(self, client_id, state):
        if state is not None:
            live = {job.raw["path"] for other in self._clients.values() for job in other.jobs.values()
                    if job.raw is not None and not job.settled}
            for job in state.jobs.values():
                if job.raw is not None and job.raw["path"] not in live:
                    self._images.delete(job.raw)
        self._wake.notify_all()
        self._resume_input()

    def _work_loop(self):
        try:
            while not self._stopping.is_set():
                with self._wake:
                    if self._stopping.is_set():
                        break
                    deadlines = [max(job.retry_at, job.next_attempt_at
                                     if job.raw is None and job.selected is None else 0)
                                 for _, _, job in self._candidates()]
                    delay = max(0, min(deadlines) - self._clock()) if deadlines else None
                    if delay != 0:
                        self._wake.wait(delay)
                        continue
                self._work_once()
        except DownloadCancelled:
            if not self._stopping.is_set():
                self._fail(RuntimeError("Descarga cancelada sin detener el worker"))
        except Exception as error:
            self._fail(error)
        finally:
            for publisher in [*self._results_queues.values(), *self._marker_queues.values()]:
                publisher.close()
            publisher = getattr(self._cache, "publisher", None)
            if publisher is not None:
                publisher.close()
