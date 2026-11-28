"""Single-writer cache state. Call only while holding CacheStorage's lock."""
import copy
import fcntl
import json
import os
from pathlib import Path
import time

from common.protocol import cache_protocol, q2_stream
from common.protocol.external import ProtocolError
from common.protocol.image_stream import validate_file
from common.storage import JsonlRecoveryLog
from common.storage.image_store import ImageStore, sync_directory

FORMAT = {"format": 2, "kind": "q2-image-cache"}
GLOBAL_KEY = "q2-cache-blobs"
INITIALIZE_WAIT_SECONDS = 5.0


class CacheStorage:
    """The stable lock inode protects replay, file workers and journal writes."""
    def __init__(self, directory, *, require_mount=False):
        self.directory = Path(directory)
        self.require_mount = require_mount
        self._lock = None
        self.state = None

    def _check_directory(self):
        if not self.directory.is_dir():
            raise RuntimeError("Cache volume is missing")
        if self.require_mount and not os.path.ismount(self.directory):
            raise RuntimeError("Cache directory is not the required shared mount")

    def _check_marker(self):
        try:
            marker = json.loads((self.directory / 'volume.json').read_text())
        except (OSError, ValueError) as error:
            raise RuntimeError("Cache volume is not initialized") from error
        if marker != FORMAT:
            raise RuntimeError("Unsupported cache volume format")

    @classmethod
    def initialize(cls, directory, *, require_mount=False):
        """Initialize an empty volume once; existing leaders need no setup lock."""
        directory = Path(directory)
        if not require_mount:
            directory.mkdir(parents=True, exist_ok=True)
        storage = cls(directory, require_mount=require_mount)
        storage._check_directory()
        marker = directory / 'volume.json'
        if marker.exists():
            storage._check_marker()
            return False
        descriptor = (directory / 'leader.lock').open('a+b')
        try:
            deadline = time.monotonic() + INITIALIZE_WAIT_SECONDS
            while True:
                try:
                    fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    # Another starter may have finished setup and already
                    # become the long-lived leader. Do not wait for it to exit.
                    if marker.exists():
                        storage._check_marker()
                        return False
                    if time.monotonic() >= deadline:
                        raise RuntimeError("Cache initialization is locked but its marker is missing")
                    time.sleep(0.05)
            if marker.exists():
                storage._check_marker()
                return False
            temporary = directory / '.volume.json.tmp'
            if any(entry.name not in ('leader.lock', temporary.name) for entry in directory.iterdir()):
                raise RuntimeError("Refusing to initialize a nonempty unmarked cache")
            # This reserved temporary is the only residue allowed from an
            # interrupted first setup; actual unmarked cache data is rejected.
            temporary.unlink(missing_ok=True)
            try:
                with temporary.open('x') as target:
                    json.dump(FORMAT, target, sort_keys=True)
                    target.flush()
                    os.fsync(target.fileno())
                os.replace(temporary, marker)
                sync_directory(directory)
            finally:
                temporary.unlink(missing_ok=True)
            return True
        finally:
            descriptor.close()

    @property
    def owned(self):
        return self._lock is not None

    def acquire(self):
        if self.owned:
            raise RuntimeError("Cache ownership already held")
        self._check_directory()
        self._check_marker()
        descriptor = (self.directory / 'leader.lock').open('a+b')
        try:
            fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            descriptor.close()
            return False
        except BaseException:
            descriptor.close()
            raise
        self._lock = descriptor
        return True

    def recover(self, progress=None):
        if not self.owned:
            raise RuntimeError("Storage lock must precede journal construction/replay")
        # JsonlRecoveryLog can create directories and truncate torn tails.
        self.state = CacheState(JsonlRecoveryLog(self.directory / 'global_log'),
                                JsonlRecoveryLog(self.directory / 'clients_log'),
                                ImageStore(self.directory))
        self.state.recover(progress=progress)
        return self.state

    def release(self):
        # Caller must first stop/join every user of state/files, including transfers.
        self.state = None
        if self._lock is not None:
            descriptor, self._lock = self._lock, None
            descriptor.close()


class CacheState:
    def __init__(self, global_log, clients_log, images):
        self.global_log, self.clients_log, self.images = global_log, clients_log, images
        self.blobs, self.urls, self.operations, self.jobs = {}, {}, {}, {}
        self.closed = set()

    def recover(self, progress=None):
        self.blobs.clear()
        self.urls.clear()
        self.operations.clear()
        self.jobs.clear()
        self.closed.clear()
        for stream, record in self.global_log.recover():
            if stream != GLOBAL_KEY or record is None or record.get('event') != 'BLOB_COMMITTED':
                raise ValueError("Invalid global cache journal")
            self._apply_blob(record)
            if progress:
                progress()
        for client_id, record in self.clients_log.recover():
            if record is None:
                self.closed.add(client_id)
            else:
                self._apply_job(client_id, record)
            if progress:
                progress()
        for reference in self.blobs.values():
            path = self.images.path(reference)
            if not path.is_file() or path.stat().st_size != reference['size']:
                raise OSError("Committed cache blob is missing or truncated")
            if progress:
                progress()
        self.images.reconcile(self.blobs.values())

    def _apply_blob(self, record):
        reference = record['reference']
        validate_file(reference['size'], reference['sha256'])
        self.images.path(reference)
        operation, signature = record['operation_id'], record['fingerprint']
        existing = self.operations.get(operation)
        if existing is not None and existing != record:
            raise ValueError("Conflicting committed cache operation")
        if reference['sha256'] in self.blobs and self.blobs[reference['sha256']] != reference:
            raise ValueError("Conflicting blob reference")
        mapped = self.urls.get(record['image_url'], reference['sha256'])
        if mapped != record['mapped_sha256']:
            raise ValueError("Conflicting URL binding")
        self.blobs[reference['sha256']] = copy.deepcopy(reference)
        self.urls[record['image_url']] = mapped
        self.operations[operation] = copy.deepcopy(record)

    def _apply_job(self, client_id, record):
        key = (client_id, record['job_id'])
        event = record['event']
        if event == 'JOB_REGISTERED':
            if key in self.jobs:
                raise ValueError("Duplicate registration record")
            self.jobs[key] = dict(owner_id=record['owner_id'], job=copy.deepcopy(record['job']),
                                 publication_state='UNCONFIRMED')
            return
        job = self.jobs.get(key)
        if job is None:
            raise ValueError("Publication without registered owner")
        if event not in ('BODY_PUBLISHED', 'PUBLISHED_TO_GATEWAY_QUEUE'):
            raise ValueError("Unknown cache job record")
        evidence = self._validate_evidence(record['evidence'])
        if job.get('evidence') is not None and job['evidence'] != evidence:
            raise ValueError("Conflicting publication evidence")
        job['evidence'] = copy.deepcopy(evidence)
        if job['publication_state'] != 'PUBLISHED_TO_GATEWAY_QUEUE':
            job['publication_state'] = event

    @staticmethod
    def _validate_evidence(evidence):
        if not isinstance(evidence, dict) or evidence.get('outcome') not in ('success', 'skip'):
            raise ProtocolError("Invalid publication evidence")
        validate_file(1, evidence.get('fingerprint'))
        expected = {'outcome', 'fingerprint'}
        if evidence['outcome'] == 'success':
            expected |= {'size', 'sha256'}
            validate_file(evidence.get('size'), evidence.get('sha256'))
        if set(evidence) != expected:
            raise ProtocolError("Unexpected publication evidence fields")
        return evidence

    def _job(self, request, *, owner=False):
        if request['client_id'] in self.closed:
            raise ProtocolError("Execution already closed")
        job = self.jobs.get((request['client_id'], request['job_id']))
        if owner and (job is None or job['owner_id'] != request['requester_id']):
            raise ProtocolError("Operation requires the stable job owner")
        return job

    def status(self, request):
        job = self._job(request)
        result = dict(owner_id=None, publication_state='UNCONFIRMED')
        if job is not None:
            result.update(owner_id=job['owner_id'], publication_state=job['publication_state'])
            if 'evidence' in job:
                result['evidence'] = copy.deepcopy(job['evidence'])
        return result

    def register(self, request):
        existing = self._job(request)
        if existing is not None:
            if existing['job'] != request['job']:
                raise ProtocolError("Job identity was reused with different input")
            return self.status(request)
        record = dict(event='JOB_REGISTERED', job_id=request['job_id'],
                      owner_id=request['requester_id'], job=copy.deepcopy(request['job']),
                      operation_id=cache_protocol.operation_id(request))
        self.clients_log.append(request['client_id'], record)
        self._apply_job(request['client_id'], record)
        return self.status(request)

    def publish(self, request):
        job = self._job(request, owner=True)
        evidence = self._validate_evidence(request['evidence'])
        self._check_evidence(job, evidence)
        if job['publication_state'] != 'PUBLISHED_TO_GATEWAY_QUEUE':
            record = dict(event='PUBLISHED_TO_GATEWAY_QUEUE', job_id=request['job_id'],
                          evidence=copy.deepcopy(evidence), operation_id=cache_protocol.operation_id(request))
            self.clients_log.append(request['client_id'], record)
            self._apply_job(request['client_id'], record)
        return self.status(request)

    @staticmethod
    def _check_evidence(job, evidence):
        if job.get('evidence') is not None and job['evidence'] != evidence:
            raise ProtocolError("Result publication evidence changed")

    def observe(self, descriptor, *, gateway_ids=None):
        q2_stream.validate_descriptor(descriptor)
        if descriptor['outcome'] != 'success':
            raise ProtocolError("Only a successful END is a body marker")
        if gateway_ids is not None and descriptor['gateway_id'] not in gateway_ids:
            raise ProtocolError("Unknown gateway destination")
        request = dict(client_id=descriptor['client_id'], job_id=descriptor['job_id'],
                       requester_id=descriptor['owner_id'])
        job = self._job(request, owner=True)
        if any(job['job'][key] != descriptor[key] for key in ('name', 'article_url')):
            raise ProtocolError("Marker row differs from registered job")
        evidence = q2_stream.publication_evidence(descriptor)
        self._check_evidence(job, evidence)
        if job['publication_state'] != 'UNCONFIRMED':
            return False
        record = dict(event='BODY_PUBLISHED', job_id=descriptor['job_id'], evidence=evidence)
        self.clients_log.append(descriptor['client_id'], record)
        self._apply_job(descriptor['client_id'], record)
        return True

    def _image_request(self, request):
        job = self._job(request, owner=True)
        if request['image_url'] != job['job']['image_url']:
            raise ProtocolError("Image URL differs from registered job")

    @staticmethod
    def upload_fingerprint(request):
        return cache_protocol.fingerprint({key: request[key] for key in
                                           ('client_id', 'job_id', 'image_url', 'size', 'sha256')})

    def committed_upload(self, request):
        self._image_request(request)
        existing = self.operations.get(cache_protocol.operation_id(request))
        if existing is not None and existing['fingerprint'] != self.upload_fingerprint(request):
            raise ProtocolError("Image operation changed contents")
        return existing

    def lookup(self, request):
        self._image_request(request)
        digest = request.get('sha256') or self.urls.get(request['image_url'])
        reference = self.blobs.get(digest)
        if reference is not None:
            path = self.images.path(reference)
            if not path.is_file() or path.stat().st_size != reference['size']:
                raise OSError("Committed cache blob is missing or truncated")
        return copy.deepcopy(reference)

    def commit_upload(self, request, reference):
        existing = self.committed_upload(request)
        if existing is not None:
            return existing
        if (request['size'], request['sha256']) != (reference['size'], reference['sha256']):
            raise ProtocolError("Upload does not match its descriptor")
        record = dict(event='BLOB_COMMITTED', operation_id=cache_protocol.operation_id(request),
                      fingerprint=self.upload_fingerprint(request), image_url=request['image_url'],
                      reference=copy.deepcopy(reference),
                      mapped_sha256=self.urls.get(request['image_url'], reference['sha256']))
        self.global_log.append(GLOBAL_KEY, record)
        self._apply_blob(record)
        return record
