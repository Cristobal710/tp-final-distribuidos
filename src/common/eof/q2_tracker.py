from common.protocol import internal, q2
from common.protocol.external import ProtocolError


class Q2Tracker:
    def __init__(self, classifier_amount):
        if type(classifier_amount) is not int or classifier_amount < 1:
            raise ValueError("Cantidad de clasificadores invalida")
        self.expected_classifiers = {f"classifier_{i}" for i in range(classifier_amount)}
        self.total = None
        self.origins = set()
        self.processed = set()
        self.bio_ids = set()
        self.controls = {}
        self.manifest_jobs = {}
        self.outcomes = {}
        self.positions = {}

    def _validate_state(self, total, origins, processed, bios):
        known_bios = set(self.manifest_jobs) | set(self.positions)
        if total is not None:
            if any(q2.index(batch, "b") >= total for batch in processed):
                raise ProtocolError("Entrada Q2 fuera de rango")
            if any(q2.bio_index(bio) >= total for bio in bios | known_bios):
                raise ProtocolError("Biografia Q2 fuera de rango")
        if origins == self.expected_classifiers and total is not None and len(processed) == total:
            if not known_bios <= bios:
                raise ProtocolError("Q2 recibio biografias no declaradas")

    def set_total(self, total):
        q2.count(total)
        if self.total is not None and total != self.total:
            raise ProtocolError("Total Q2 inconsistente")
        self._validate_state(total, self.origins, self.processed, self.bio_ids)
        self.total = total

    def source_complete(self):
        return self.origins == self.expected_classifiers and self.total is not None and len(self.processed) == self.total

    def add_source_control(self, kind, value):
        eof = kind == internal.MsgType.EOF
        if kind not in (internal.MsgType.EOF, internal.MsgType.LATE_EOF):
            raise ProtocolError("Control Q2 invalido")
        q2.source(value, eof)
        origin = value["origin"]
        if origin not in self.expected_classifiers:
            raise ProtocolError("Clasificador Q2 desconocido")
        signature = (kind, origin, tuple(value["processed_ids"]), tuple(value["sent_ids"]), value.get("total"))
        previous = self.controls.get(value["msg_id"])
        if previous is not None:
            if previous != signature:
                raise ProtocolError("Cambio un control Q2")
            return
        total = value["total"] if eof else self.total
        if self.total is not None and total != self.total:
            raise ProtocolError("Total Q2 inconsistente")
        origins = self.origins | ({origin} if eof else set())
        processed = self.processed | set(value["processed_ids"])
        bios = self.bio_ids | set(value["sent_ids"])
        self._validate_state(total, origins, processed, bios)
        self.total, self.origins, self.processed, self.bio_ids = total, origins, processed, bios
        self.controls[value["msg_id"]] = signature

    def _validate_bio(self, bio_id):
        batch = q2.bio_index(bio_id)
        if self.total is not None and batch >= self.total:
            raise ProtocolError("Biografia Q2 fuera de rango")
        if self.source_complete() and bio_id not in self.bio_ids:
            raise ProtocolError("Biografia Q2 no declarada")

    def add_manifest(self, value):
        q2.manifest(value)
        bio_id, jobs = value["bio_id"], value["jobs"]
        self._validate_bio(bio_id)
        previous = self.manifest_jobs.get(bio_id)
        if previous is not None and previous != jobs:
            raise ProtocolError("Cambio el manifiesto Q2")
        if any(position >= jobs for position in self.positions.get(bio_id, ())):
            raise ProtocolError("Resultado fuera del manifiesto Q2")
        self.manifest_jobs[bio_id] = jobs

    def validate_job(self, job_id):
        bio_id, position = q2.job_parts(job_id)
        self._validate_bio(bio_id)
        if bio_id in self.manifest_jobs and position >= self.manifest_jobs[bio_id]:
            raise ProtocolError("Trabajo fuera del manifiesto Q2")

    def outcome_for(self, job_id):
        self.validate_job(job_id)
        return self.outcomes.get(job_id)

    def accept_outcome(self, job_id, outcome):
        self.validate_job(job_id)
        if outcome not in ("success", "skip"):
            raise ProtocolError("Decision Q2 invalida")
        if job_id in self.outcomes:
            return False
        bio_id, position = q2.job_parts(job_id)
        self.outcomes[job_id] = outcome
        self.positions.setdefault(bio_id, set()).add(position)
        return True

    def is_complete(self, client_id=None):
        return (self.source_complete() and set(self.manifest_jobs) == self.bio_ids
                and all(len(self.positions.get(bio, ())) == count for bio, count in self.manifest_jobs.items()))
