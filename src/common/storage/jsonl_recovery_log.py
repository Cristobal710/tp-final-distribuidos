import hashlib
import json
import os
from pathlib import Path

from .recovery_log import RecoveryLog


def _json(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")


def _sync_directory(path):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


class JsonlRecoveryLog(RecoveryLog):

    def __init__(self, directory):
        self.directory = Path(directory)
        missing = []
        path = self.directory
        while not path.exists():
            missing.append(path)
            path = path.parent
        for path in reversed(missing):
            path.mkdir(exist_ok=True)
            _sync_directory(path.parent)
        self._finished_path = self.directory / "finished_clients.jsonl"
        self._finished = set()
        self._sequences = {}
        self._finished_sequence = 0
        self._ready = False

    def _path(self, client_id):
        if not isinstance(client_id, str) or not client_id:
            raise ValueError("client_id debe ser un string no vacio")
        return self.directory / (hashlib.sha256(client_id.encode("utf-8")).hexdigest() + ".jsonl")

    def _read(self, path):
        if not path.exists():
            return
        with path.open("r+b") as file:
            sequence = 0
            while True:
                offset = file.tell()
                line = file.readline()
                if not line:
                    return
                if not line.endswith(b"\n"):
                    file.truncate(offset)
                    file.flush()
                    os.fsync(file.fileno())
                    return
                try:
                    envelope = json.loads(line)
                    data = envelope["data"]
                    if (data["sequence"] != sequence
                            or hashlib.sha256(_json(data)).hexdigest() != envelope["sha256"]):
                        raise ValueError("secuencia o checksum invalido")
                    self._path(data["client_id"])
                    if "record" not in data:
                        raise ValueError("Falta el registro")
                except (ValueError, KeyError, TypeError, UnicodeError) as error:
                    raise ValueError(f"Registro corrupto en {path.name}, byte {offset}") from error
                sequence += 1
                yield data

    def recover(self):
        self._ready = False
        self._finished.clear()
        self._sequences.clear()
        self._finished_sequence = 0
        for data in self._read(self._finished_path):
            if data["record"] is not None:
                raise ValueError("Marca de finalizacion invalida")
            self._finished.add(data["client_id"])
            self._finished_sequence += 1
        for client_id in sorted(self._finished):
            yield client_id, None
        finished_files = {self._path(c).name for c in self._finished}
        for path in sorted(self.directory.glob("*.jsonl")):
            if path == self._finished_path:
                continue
            if path.name in finished_files:
                continue
            for data in self._read(path):
                client_id, record = data["client_id"], data["record"]
                if self._path(client_id) != path or not isinstance(record, dict):
                    raise ValueError(f"Registro de cliente invalido en {path.name}")
                self._sequences[client_id] = data["sequence"] + 1
                yield client_id, record
        self._ready = True

    def _write(self, path, client_id, record, sequence):
        data = {"sequence": sequence, "client_id": client_id, "record": record}
        try:
            data = json.loads(_json(data))
            payload = _json(data)
            line = b'{"data":' + payload + b',"sha256":' + _json(hashlib.sha256(payload).hexdigest()) + b'}\n'
        except (TypeError, ValueError) as error:
            raise ValueError("El registro no es serializable como JSON") from error
        try:
            with path.open("ab") as file:
                file.write(line)
                file.flush()
                os.fsync(file.fileno())
            _sync_directory(self.directory)
        except OSError:
            self._ready = False
            raise

    def _assert_ready(self):
        if not self._ready:
            raise RuntimeError("Hay que recuperar el log completo antes de escribir")

    def append(self, client_id, record):
        self._assert_ready()
        path = self._path(client_id)
        if client_id in self._finished or not isinstance(record, dict):
            raise ValueError("Cliente finalizado o registro invalido")
        sequence = self._sequences.get(client_id, 0)
        self._write(path, client_id, record, sequence)
        self._sequences[client_id] = sequence + 1

    # Vuelve a leer los registros de un cliente con las mismas validaciones que recover. Un cliente desconocido o
    # terminado no tiene registros.
    def read(self, client_id):
        self._assert_ready()
        if client_id in self._finished:
            return
        for data in self._read(self._path(client_id)):
            if data["client_id"] != client_id or not isinstance(data["record"], dict):
                raise ValueError(f"Registro de otro cliente en el journal de {client_id}")
            yield data["record"]

    def finish(self, client_id):
        self._assert_ready()
        path = self._path(client_id)
        if client_id not in self._finished:
            self._write(self._finished_path, client_id, None, self._finished_sequence)
            self._finished_sequence += 1
            self._finished.add(client_id)
        try:
            path.unlink(missing_ok=True)
            _sync_directory(self.directory)
        except OSError:
            self._ready = False
            raise
        self._sequences.pop(client_id, None)
