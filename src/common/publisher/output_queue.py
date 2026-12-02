from collections import OrderedDict
from dataclasses import dataclass


@dataclass(frozen=True)
class PendingOutput:
    client_id: str
    message_id: str
    destination: str
    body: bytes | None
    body_ref: dict | None = None

    @property
    def key(self):
        return self.client_id, self.message_id, self.destination

    @property
    def size(self):
        if self.body is not None:
            return len(self.body)
        if self.body_ref is None:
            raise ValueError("La salida requiere cuerpo o referencia")
        return self.body_ref["size"]


class OutputQueue:

    def __init__(self, log, *, retire_on_client_done=False):
        self._log = log
        self._pending = OrderedDict()
        self.pending_bytes = 0
        self._per_client = {}
        self._retire_on_client_done = retire_on_client_done

    def apply(self, client_id, record):
        if "outputs" in record:
            for value in record["outputs"]:
                if ("body" in value) == ("body_ref" in value):
                    raise ValueError("La salida requiere cuerpo o referencia")
                item = PendingOutput(client_id, value["msg_id"], value["destination"],
                                     value["body"].encode("utf-8") if "body" in value else None,
                                     value.get("body_ref"))
                if item.key in self._pending:
                    raise ValueError("Salida repetida en el journal")
                self._pending[item.key] = item
                self.pending_bytes += item.size
                self._per_client[client_id] = self._per_client.get(client_id, 0) + 1
        elif record["type"] == "OUTPUT_CONFIRMED":
            key = client_id, record["msg_id"], record["destination"]
            self._remove(key)
        elif record["type"] == "CLIENT_DONE" and self._retire_on_client_done:
            self.discard(client_id)

    def discard(self, client_id):
        for key in [key for key in self._pending if key[0] == client_id]:
            self._remove(key)

    def _remove(self, key):
        item = self._pending.pop(key)
        self.pending_bytes -= item.size
        self._per_client[item.client_id] -= 1
        if not self._per_client[item.client_id]:
            del self._per_client[item.client_id]

    def contains(self, key):
        return key in self._pending

    def items(self):
        return tuple(self._pending.values())

    def peek(self):
        return next(iter(self._pending.values()), None)

    def has_pending(self, client_id):
        return client_id in self._per_client

    def confirm(self, client_id, message_id, destination):
        record = {"type": "OUTPUT_CONFIRMED", "msg_id": message_id, "destination": destination}
        if (client_id, message_id, destination) not in self._pending:
            raise ValueError("La salida no esta pendiente")
        self._log.append(client_id, record)
        self.apply(client_id, record)
