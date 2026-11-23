from common.protocol.external import ProtocolError


class Q1Tracker:

    def __init__(self, expected_origins):
        self._expected_origins = {f"classifier_{i}" for i in range(expected_origins)}
        self._origins = set()
        self._processed = set()
        self._sent = set()
        self._received = set()
        self._controls = {}
        self._total = None

    @staticmethod
    def _batch_index(msg_id):
        if not isinstance(msg_id, str) or not msg_id.startswith("b") or not msg_id[1:].isdigit():
            raise ProtocolError("Q1 requiere ids de batch b0, b1, ...")
        index = int(msg_id[1:])
        if msg_id != f"b{index}":
            raise ProtocolError("Id de batch no canonico")
        return index

    def set_total(self, total):
        if type(total) is not int or total < 0 or self._total is not None and total != self._total:
            raise ProtocolError("Total de Q1 inconsistente")
        for msg_id in self._processed | {i[:-3] for i in self._received}:
            if self._batch_index(msg_id) >= total:
                raise ProtocolError("Q1 recibio un batch fuera del rango del gateway")
        self._total = total

    def add_message(self, client_id, msg_id):
        if not isinstance(msg_id, str) or not msg_id.endswith(":q1"):
            raise ProtocolError("El resultado de Q1 requiere msg_id de batch")
        index = self._batch_index(msg_id[:-3])
        if self._total is not None and index >= self._total:
            raise ProtocolError("Resultado fuera del rango del gateway")
        self._received.add(msg_id)

    def _control(self, value, eof):
        origin, msg_id = value["origin"], value.get("msg_id")
        processed, sent = value.get("processed_ids"), value.get("sent_ids")
        if origin not in self._expected_origins or not msg_id or processed is None or sent is None:
            raise ProtocolError("EOF de Q1 requiere origen conocido, msg_id y listas de ids")
        signature = (origin, eof, frozenset(processed), frozenset(sent), value.get("total"))
        if msg_id in self._controls:
            if self._controls[msg_id] != signature:
                raise ProtocolError("Cambio el contenido de un EOF de Q1")
            return
        if eof:
            self.set_total(value["total"])
        for batch_id in processed:
            index = self._batch_index(batch_id)
            if self._total is not None and index >= self._total:
                raise ProtocolError("EOF de Q1 incluye un batch fuera de rango")
        if not set(sent) <= {f"{i}:q1" for i in processed}:
            raise ProtocolError("EOF de Q1 anuncia una salida sin entrada")
        if eof:
            self._origins.add(origin)
        self._processed.update(processed)
        self._sent.update(sent)
        self._controls[msg_id] = signature

    def add_eof(self, value):
        self._control(value, True)

    def add_late_eof(self, value):
        self._control(value, False)

    def is_complete(self, client_id):
        return (self._origins == self._expected_origins and self._total is not None
                and len(self._processed) == self._total and self._received == self._sent)
