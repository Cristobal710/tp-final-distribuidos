import hashlib
import os
import re
import shutil
import tempfile
from pathlib import Path

from .jsonl_recovery_log import _sync_directory


class PayloadStore:
    def __init__(self, directory, max_bytes=64 * 1024 * 1024):
        if max_bytes < 1:
            raise ValueError("Limite de payload invalido")
        self.directory = Path(directory).resolve()
        missing = []
        path = self.directory
        while not path.exists():
            missing.append(path)
            path = path.parent
        for path in reversed(missing):
            path.mkdir(exist_ok=True)
            _sync_directory(path.parent)
        self.max_bytes = max_bytes

    @staticmethod
    def _hash(value):
        return hashlib.sha256(value.encode("utf-8")).hexdigest()

    def _path(self, reference):
        path = reference.get("path")
        size = reference.get("size")
        digest = reference.get("sha256")
        if (not isinstance(path, str) or not re.fullmatch(r"[0-9a-f]{64}/[0-9a-f]{64}\.json", path)
                or type(size) is not int or not 0 < size <= self.max_bytes
                or not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest)):
            raise ValueError("Referencia de payload invalida")
        target = self.directory / path
        if target.resolve() != target:
            raise ValueError("Referencia de payload fuera del directorio")
        return target

    def save(self, client_id, message_id, chunks):
        directory = self.directory / self._hash(client_id)
        directory.mkdir(exist_ok=True)
        if directory.resolve() != directory:
            raise ValueError("Directorio de payload invalido")
        _sync_directory(self.directory)
        target = directory / (self._hash(message_id) + ".json")
        temporary = None
        size, digest = 0, hashlib.sha256()
        try:
            with tempfile.NamedTemporaryFile(dir=directory, suffix=".tmp", delete=False) as file:
                temporary = Path(file.name)
                for chunk in chunks:
                    size += len(chunk)
                    if size > self.max_bytes:
                        raise ValueError("Payload excede limite del almacenamiento")
                    file.write(chunk)
                    digest.update(chunk)
                file.flush()
                os.fsync(file.fileno())
            reference = dict(path=str(target.relative_to(self.directory)), size=size, sha256=digest.hexdigest())
            self._path(reference)
            os.replace(temporary, target)
            _sync_directory(directory)
            return reference
        finally:
            if temporary is not None:
                temporary.unlink(missing_ok=True)

    def read(self, reference):
        with self._path(reference).open("rb") as file:
            data = file.read(reference["size"] + 1)
        if len(data) != reference["size"] or hashlib.sha256(data).hexdigest() != reference["sha256"]:
            raise ValueError("Payload corrupto")
        return data

    def delete(self, reference):
        path = self._path(reference)
        path.unlink(missing_ok=True)
        if path.parent.exists():
            _sync_directory(path.parent)

    def delete_client(self, client_id):
        path = self.directory / self._hash(client_id)
        if path.is_symlink():
            raise ValueError("Directorio de payload invalido")
        if path.exists():
            shutil.rmtree(path)
            _sync_directory(self.directory)

    def reconcile(self, pending_references):
        references = list(pending_references)
        keep = {self._path(reference) for reference in references}
        for reference in references:
            self.read(reference)
        for directory in self.directory.iterdir():
            if directory.is_symlink() or not directory.is_dir():
                raise ValueError("Directorio de payload inesperado")
            for path in directory.iterdir():
                if path not in keep:
                    path.unlink()
            _sync_directory(directory)
            if not any(directory.iterdir()):
                directory.rmdir()
        _sync_directory(self.directory)
