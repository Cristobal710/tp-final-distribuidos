"""Disk-backed Q2 coverage and pending client deliveries.

The gateway stays alive in the supported recovery model. Keeping both received
bytes and work waiting for a client on disk prevents large images or a slow
socket from filling memory or blocking the RabbitMQ consumer.
"""

import hashlib
import json
import sqlite3
import tempfile
import threading
from pathlib import Path

from common.protocol.external import ProtocolError
from common.storage.image_store import require_space


class ImageSpool:
    def __init__(self, directory=None):
        if directory is not None:
            Path(directory).mkdir(parents=True, exist_ok=True)
        self._temporary = tempfile.TemporaryDirectory(prefix="q2-spool-", dir=directory)
        self.directory = Path(self._temporary.name)
        self._lock = threading.Lock()
        self._db = sqlite3.connect(self.directory / "coverage.sqlite", check_same_thread=False)
        self._db.execute("PRAGMA cache_size=-1024")
        self._db.execute("PRAGMA temp_store=FILE")
        self._db.executescript("""
            CREATE TABLE images (
                key TEXT PRIMARY KEY, client TEXT NOT NULL, job TEXT NOT NULL,
                descriptor TEXT NOT NULL, began INTEGER NOT NULL DEFAULT 0,
                ended INTEGER NOT NULL DEFAULT 0, received INTEGER NOT NULL DEFAULT 0,
                status TEXT NOT NULL DEFAULT 'receiving'
            );
            CREATE TABLE chunks (
                image TEXT NOT NULL, position INTEGER NOT NULL,
                PRIMARY KEY (image, position)
            );
            CREATE TABLE deliveries (
                id INTEGER PRIMARY KEY, client TEXT NOT NULL, kind TEXT NOT NULL,
                body BLOB NOT NULL, image TEXT
            );
            CREATE INDEX deliveries_client ON deliveries(client, id);
        """)

    @staticmethod
    def key(client_id, job_id):
        return hashlib.sha256(json.dumps([client_id, job_id], separators=(",", ":")).encode()).hexdigest()

    def path(self, key):
        return self.directory / (key + ".part")

    def add_message(self, client_id, body):
        with self._lock, self._db:
            self._db.execute("INSERT INTO deliveries(client,kind,body) VALUES(?, 'message', ?)",
                             (client_id, body))

    def add_frame(self, kind, descriptor, payload, index):
        key = self.key(descriptor["client_id"], descriptor["job_id"])
        encoded = json.dumps(descriptor, sort_keys=True, separators=(",", ":"))
        with self._lock, self._db:
            previous = self._db.execute(
                "SELECT descriptor,began,ended,received,status FROM images WHERE key=?", (key,)).fetchone()
            if previous is not None and previous[4] == "done":
                return
            if previous is not None and previous[0] != encoded:
                raise ProtocolError("Cambio el descriptor de una imagen Q2")
            if previous is None:
                self._db.execute("INSERT INTO images(key,client,job,descriptor) VALUES(?,?,?,?)",
                                 (key, descriptor["client_id"], descriptor["job_id"], encoded))
                previous = (encoded, 0, 0, 0, "receiving")
            if previous[4] != "receiving":
                return
            began, ended, received = previous[1:4]
            if kind == "CHUNK":
                offset = index * descriptor["chunk_bytes"]
                expected = min(descriptor["chunk_bytes"], descriptor["size"] - offset)
                if not 0 <= index < descriptor["chunk_count"] or len(payload) != expected:
                    raise ProtocolError("Chunk Q2 fuera del archivo")
                duplicate = self._db.execute(
                    "SELECT 1 FROM chunks WHERE image=? AND position=?", (key, index)).fetchone()
                if not duplicate:
                    require_space(self.directory, len(payload))
                path = self.path(key)
                with open(path, "r+b" if path.exists() else "w+b") as file:
                    file.seek(offset)
                    if duplicate:
                        if file.read(len(payload)) != payload:
                            raise ProtocolError("Cambio el contenido de un chunk Q2 repetido")
                    else:
                        written = file.write(payload)
                        if written != len(payload):
                            raise OSError("Escritura incompleta del spool Q2")
                        file.flush()
                        self._db.execute("INSERT INTO chunks(image,position) VALUES(?,?)", (key, index))
                        received += 1
            elif kind == "BEGIN":
                began = 1
            elif kind == "END":
                ended = 1
            elif kind != "SKIP":
                raise ProtocolError("Tipo de frame Q2 invalido")
            ready = kind == "SKIP" or (began and ended and received == descriptor["chunk_count"])
            self._db.execute("UPDATE images SET began=?,ended=?,received=?,status=? WHERE key=?",
                             (began, ended, received, "queued" if ready else "receiving", key))
            if ready:
                self._db.execute("INSERT INTO deliveries(client,kind,body,image) VALUES(?, 'image', ?, ?)",
                                 (descriptor["client_id"], encoded.encode(), key))

    def claim(self, excluded_clients):
        with self._lock:
            parameters = tuple(excluded_clients)
            condition = " WHERE client NOT IN (" + ",".join("?" for _ in parameters) + ")" if parameters else ""
            return self._db.execute(
                "SELECT id,client,kind,body,image FROM deliveries" + condition + " ORDER BY id LIMIT 1",
                parameters).fetchone()

    def complete(self, delivery):
        delivery_id, _, kind, _, key = delivery
        with self._lock, self._db:
            if kind == "image":
                self._db.execute("UPDATE images SET status='done' WHERE key=?", (key,))
                self._db.execute("DELETE FROM chunks WHERE image=?", (key,))
                self.path(key).unlink(missing_ok=True)
            self._db.execute("DELETE FROM deliveries WHERE id=?", (delivery_id,))

    def pending(self):
        with self._lock:
            return self._db.execute("SELECT COUNT(*) FROM deliveries").fetchone()[0]

    def discard_client(self, client_id, active_image=None):
        """Release a terminal session's files, except its running sender's file."""
        with self._lock, self._db:
            condition = "client=?"
            parameters = (client_id,)
            if active_image is not None:
                condition += " AND key!=?"
                parameters += (active_image,)
            for key, in self._db.execute("SELECT key FROM images WHERE " + condition, parameters):
                self.path(key).unlink(missing_ok=True)
            self._db.execute("DELETE FROM chunks WHERE image IN (SELECT key FROM images WHERE " + condition + ")",
                             parameters)
            self._db.execute("DELETE FROM images WHERE " + condition, parameters)
            if active_image is None:
                self._db.execute("DELETE FROM deliveries WHERE client=?", (client_id,))
            else:
                self._db.execute("DELETE FROM deliveries WHERE client=? AND (image IS NULL OR image!=?)",
                                 (client_id, active_image))

    def close(self):
        with self._lock:
            self._db.close()
        self._temporary.cleanup()
