import os
import uuid
import json
import threading
from pathlib import Path

from common.protocol import external, image_stream, q2_stream

# Se encarga de escribir los resultados de las querys en los archivos de resultados
# para comparar contra el expected
class ResultReceiver(threading.Thread):

    def __init__(self, sock, output_dir, on_error):
        super().__init__()
        self._socket = sock
        self._output_dir = Path(output_dir)
        self._on_error = on_error
        self.error = None
        self.finished_queries = set()
        self.rows = {q: 0 for q in range(1, 6)}
        self.messages = {q: 0 for q in range(1, 6)}
        self.all_done = False

    def run(self):
        files = {}
        try:
            self._output_dir.mkdir(parents=True, exist_ok=True)
            for query in self.rows:
                files[query] = open(self._output_dir / f"q{query}.jsonl", "w")
            while True:
                kind, value = external.receive_message(self._socket)
                if kind == external.MsgType.ERROR:
                    raise external.ProtocolError(f"Gateway: {value}")
                if kind == external.MsgType.ALL_DONE:
                    if self.finished_queries != set(self.rows):
                        raise external.ProtocolError("ALL_DONE antes de terminar las cinco consultas")
                    self.all_done = True
                    try:
                        external.receive_raw_message(self._socket)
                    except ConnectionError:
                        return
                    raise external.ProtocolError("Datos adicionales despues de ALL_DONE")
                if not isinstance(value, dict) or type(value.get("query")) is not int or value["query"] not in self.rows:
                    raise external.ProtocolError("Consulta de resultado invalida")
                query = value["query"]
                if query in self.finished_queries:
                    raise external.ProtocolError(f"Datos o fin duplicado despues de terminar Q{query}")
                if kind == external.MsgType.QUERY_DONE:
                    self.finished_queries.add(query)
                elif kind == external.MsgType.Q2_IMAGE:
                    if query != 2:
                        raise external.ProtocolError("Imagen fuera de Q2")
                    row = self._receive_image(value)
                    files[query].write(json.dumps(row, ensure_ascii=False, separators=(",", ":")) + "\n")
                    files[query].flush()
                    self.rows[query] += 1
                    self.messages[query] += 1
                elif kind == external.MsgType.RESULTS:
                    if query == 2:
                        raise external.ProtocolError("Q2 requiere metadata seguida de bytes crudos")
                    rows = value.get("rows")
                    if not isinstance(rows, list):
                        raise external.ProtocolError("Resultado sin filas")
                    for row in rows:
                        expected_length = 3 if query == 2 else 1 if query == 3 else 2
                        if not isinstance(row, list) or len(row) != expected_length:
                            raise external.ProtocolError("Fila de resultado invalida")
                        files[query].write(json.dumps(row, ensure_ascii=False, separators=(",", ":")) + "\n")
                    files[query].flush()
                    self.rows[query] += len(rows)
                    self.messages[query] += 1
                else:
                    raise external.ProtocolError(f"Tipo de resultado inesperado: {kind}")
        except Exception as error:
            self.error = error
            self._on_error()
        finally:
            for file in files.values():
                file.close()

    def _receive_image(self, value):
        q2_stream.validate_descriptor(value)
        if value["outcome"] != "success":
            raise external.ProtocolError("Q2_IMAGE necesita una imagen completa")
        images = self._output_dir / "images"
        images.mkdir(exist_ok=True)
        temporary = images / (uuid.uuid4().hex + ".part")
        destination = images / (value["sha256"] + ".png")
        try:
            image_stream.receive_file(self._socket, temporary, value["size"], value["sha256"])
            os.replace(temporary, destination)
            directory = os.open(images, os.O_RDONLY)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
        finally:
            temporary.unlink(missing_ok=True)
        return [value["name"], value["article_url"], value["sha256"], value["size"]]

    def wait(self, timeout):
        self.join(timeout)
        if self.is_alive():
            self._on_error()
            self.join(5)
            raise TimeoutError("Se agoto el tiempo esperando los resultados")
        if self.error is not None:
            raise self.error
        if not self.all_done:
            raise external.ProtocolError("El cliente no recibio ALL_DONE")
