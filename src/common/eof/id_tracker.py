import re
from dataclasses import dataclass, field

from common.protocol import internal
from common.protocol.external import ProtocolError

_BATCH = re.compile(r"b(0|[1-9][0-9]*)")
_TEXT = re.compile(r"b(0|[1-9][0-9]*):t")
_OUTPUT = re.compile(r"(b(?:0|[1-9][0-9]*):t):(?:w(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)|a|c(?:0|[1-9][0-9]*))")


@dataclass
class _Client:
    total: int | None = None
    origins: set = field(default_factory=set)
    processed: set = field(default_factory=set)
    sent: set = field(default_factory=set)
    received: set = field(default_factory=set)
    controls: dict = field(default_factory=dict)
    initial: dict = field(default_factory=dict)


# Uniones de identidades, no sumas de entregas: un batch puede comprometerse en dos replicas de una cola compartida.
class IdTracker:
    def __init__(self, expected_origins, *, source, check_received=True):
        self._origins = frozenset(expected_origins)
        if not self._origins or source not in ("classifier", "text_processor"):
            raise ValueError("Origenes o fuente del tracker invalidos")
        self._source = source
        self._check_received = check_received
        self._clients = {}

    @staticmethod
    def _ids(value, field):
        ids = value.get(field)
        if not isinstance(ids, list) or any(not isinstance(i, str) or not i for i in ids):
            raise ProtocolError(f"{field} requiere una lista de ids")
        result = frozenset(ids)
        count = value.get(field[:-4])
        if len(result) != len(ids) or type(count) is not int or count != len(result):
            raise ProtocolError("Conteo e identidades inconsistentes")
        return result

    def validate_message(self, msg_id):
        pattern = _TEXT if self._source == "classifier" else _OUTPUT
        if not isinstance(msg_id, str) or pattern.fullmatch(msg_id) is None:
            raise ProtocolError("Id de datos invalido")

    def _control(self, value, eof, *, apply=True):
        client_id, origin, msg_id = value["client_id"], value["origin"], value.get("msg_id")
        kind = internal.MsgType.EOF if eof else internal.MsgType.LATE_EOF
        if origin not in self._origins or not isinstance(msg_id, str) or not msg_id or value.get("type", kind) != kind:
            raise ProtocolError("Control requiere origen conocido y msg_id")
        processed, sent = self._ids(value, "processed_ids"), self._ids(value, "sent_ids")
        pattern = _BATCH if self._source == "classifier" else _TEXT
        if any(pattern.fullmatch(i) is None for i in processed):
            raise ProtocolError("Id procesado invalido")
        for item in sent:
            if self._source == "classifier":
                parent = item[:-2] if _TEXT.fullmatch(item) else None
            else:
                match = _OUTPUT.fullmatch(item)
                parent = match.group(1) if match else None
            if parent not in processed:
                raise ProtocolError("Salida sin entrada en el control")
        state = self._clients.get(client_id)
        total = value.get("total") if eof else (state.total if state else None)
        if eof and (type(total) is not int or total < 0 or state and state.total not in (None, total)):
            raise ProtocolError("Total de entrada inconsistente")
        signature = (kind, origin, value["gateway_id"], total if eof else None, processed, sent)
        if state and msg_id in state.controls:
            if state.controls[msg_id] != signature:
                raise ProtocolError("Cambio el contenido del control")
            return False
        combined = processed | (state.processed if state else set())
        if total is not None and (len(combined) > total or self._source == "classifier"
                                  and any(int(i[1:]) >= total for i in combined)):
            raise ProtocolError("Entrada fuera del total anunciado")
        if eof and state and origin in state.initial and state.initial[origin] != signature:
            raise ProtocolError("Cambio el EOF inicial")
        if apply:
            state = self._clients.setdefault(client_id, _Client())
            state.total = total
            state.processed.update(processed)
            state.sent.update(sent)
            state.controls[msg_id] = signature
            if eof:
                state.origins.add(origin)
                state.initial[origin] = signature
        return True

    def validate_control(self, value, eof):
        return self._control(value, eof, apply=False)

    # Consulta la cobertura posterior al control sin modificar el tracker ni copiar otros clientes.
    def preview_control(self, value, eof):
        self.validate_control(value, eof)
        state = self._clients.get(value["client_id"]) or _Client()
        origins = state.origins | ({value["origin"]} if eof else set())
        processed = state.processed | set(value["processed_ids"])
        sent = state.sent | set(value["sent_ids"])
        total = value["total"] if eof else state.total
        return origins == self._origins and total is not None and len(processed) == total, frozenset(sent)

    def add_eof(self, value):
        return self._control(value, True)

    def add_late_eof(self, value):
        return self._control(value, False)

    def add_message(self, client_id, msg_id):
        self.validate_message(msg_id)
        state = self._clients.setdefault(client_id, _Client())
        new = msg_id not in state.received
        state.received.add(msg_id)
        return new

    def is_complete(self, client_id):
        state = self._clients.get(client_id)
        return (state is not None and state.origins == self._origins and state.total is not None
                and len(state.processed) == state.total
                and (not self._check_received or state.received == state.sent))

    def total_sent(self, client_id):
        return len(self.sent_ids(client_id))

    def sent_ids(self, client_id):
        state = self._clients.get(client_id)
        return frozenset(state.sent) if state else frozenset()

    def received(self, client_id):
        state = self._clients.get(client_id)
        return len(state.received) if state else 0

    def forget(self, client_id):
        self._clients.pop(client_id, None)
