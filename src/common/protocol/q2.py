import re

from .external import ProtocolError


def index(value, prefix):
    if not isinstance(value, str) or not re.fullmatch(re.escape(prefix) + r"(0|[1-9][0-9]*)", value):
        raise ProtocolError("Identidad Q2 no canonica")
    try:
        return int(value[len(prefix):])
    except ValueError as error:
        raise ProtocolError("Identidad Q2 demasiado larga") from error


def bio_index(bio_id):
    if not isinstance(bio_id, str) or not bio_id.endswith(":b"):
        raise ProtocolError("Falta identidad de biografia")
    return index(bio_id[:-2], "b")


def job_parts(job_id):
    if not isinstance(job_id, str) or ":i" not in job_id:
        raise ProtocolError("Falta identidad de trabajo")
    bio_id, position = job_id.rsplit(":i", 1)
    bio_index(bio_id)
    return bio_id, index(position, "")


def count(value):
    if type(value) is not int or value < 0:
        raise ProtocolError("Conteo Q2 invalido")
    return value


def envelope(value):
    if not isinstance(value.get("client_id"), str) or not value["client_id"]:
        raise ProtocolError("client_id Q2 invalido")
    count(value.get("gateway_id"))


def images(value):
    envelope(value)
    bio_id = value.get("bio_id")
    bio_index(bio_id)
    index(value.get("msg_id"), bio_id + ":p")
    rows, ids = value.get("rows"), value.get("job_ids")
    if not isinstance(rows, list) or not rows or not isinstance(ids, list) or len(rows) != len(ids):
        raise ProtocolError("Las imagenes requieren filas e identidades alineadas")
    for row, job_id in zip(rows, ids):
        if job_parts(job_id)[0] != bio_id:
            raise ProtocolError("Trabajo de otra biografia")
        if not isinstance(row, list) or len(row) != 3 or any(x is not None and not isinstance(x, str) for x in row):
            raise ProtocolError("Pedido de imagen invalido")
    if len(set(ids)) != len(ids):
        raise ProtocolError("Trabajo repetido en pedido")


def manifest(value):
    envelope(value)
    bio_index(value.get("bio_id"))
    count(value.get("jobs"))
    if value.get("query") != 2 or value.get("msg_id") != value["bio_id"] + ":manifest":
        raise ProtocolError("Manifiesto Q2 invalido")


def outcome(value):
    envelope(value)
    msg_id = value.get("msg_id")
    if not isinstance(msg_id, str) or not msg_id.endswith(":q2"):
        raise ProtocolError("Resultado Q2 sin identidad")
    job_parts(msg_id[:-3])
    rows = value.get("rows")
    if value.get("outcome") == "skip":
        reason = value.get("reason")
        if rows != [] or not isinstance(reason, str) or not 0 < len(reason) <= 256:
            raise ProtocolError("Descarte Q2 invalido")
    else:
        raise ProtocolError("Q2 requiere frames binarios para imagenes; RESULTS solo admite skip")



def source(value, eof):
    envelope(value)
    origin = value.get("origin")
    index(origin, "classifier_")
    processed, sent = value.get("processed_ids"), value.get("sent_ids")
    for ids, total in ((processed, value.get("processed")), (sent, value.get("sent"))):
        if not isinstance(ids, list) or any(not isinstance(x, str) for x in ids):
            raise ProtocolError("Control Q2 sin identidades")
        if count(total) != len(ids) or len(set(ids)) != len(ids):
            raise ProtocolError("Conteos de control Q2 inconsistentes")
    for batch in processed:
        index(batch, "b")
    for bio in sent:
        bio_index(bio)
        if bio[:-2] not in processed:
            raise ProtocolError("Biografia sin entrada")
    msg_id = value.get("msg_id")
    if eof:
        count(value.get("total"))
        valid = msg_id == origin + ":eof:bio"
    else:
        valid = len(processed) == 1 and msg_id == f"{origin}:late:{processed[0]}:bio"
    if not valid:
        raise ProtocolError("Identidad de control Q2 invalida")
