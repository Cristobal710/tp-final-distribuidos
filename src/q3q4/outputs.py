from common.batching import chunk_rows
from common.protocol import external, internal


# Arma los mensajes que un nodo manda al cerrar un cliente: filas ya serializadas partidas en mensajes con id, seguidas
# del EOF con su id que cuenta cuantos mensajes salieron. Si se pasa query, los mensajes y el EOF son de esa consulta.
# Sin topes, todas las filas van en un solo mensaje.
class RowOutputs:

    def __init__(self, origin, max_rows=None, max_bytes=None, query=None):
        self._origin = origin
        self._max_rows = max_rows
        self._max_bytes = max_bytes
        self._query = query

    # Genera (msg_id, mensaje) de cada mensaje de filas, con id part_prefix mas su numero, y despues el del EOF.
    # received es lo que recibio este nodo de la etapa anterior para ese cliente.
    def messages(self, msg_type, client_id, gateway_id, serialized_rows, received, part_prefix, eof_id):
        extra_fields = {"query": external.serialize(self._query)} if self._query is not None else {}
        sent = 0
        for chunk in self._chunks(serialized_rows):
            msg_id = f"{part_prefix}{sent}"
            fields = dict(extra_fields, msg_id=external.serialize(msg_id))
            yield msg_id, internal.encode_serialized_rows(msg_type, client_id, gateway_id, chunk, fields)
            sent += 1
        yield eof_id, internal.encode_eof(client_id, gateway_id, self._origin, received, received, sent,
                                          self._query, msg_id=eof_id)

    # Parte las filas segun los topes, o las junta en un solo grupo si no hay topes.
    def _chunks(self, serialized_rows):
        if self._max_rows is None:
            rows = list(serialized_rows)
            return [rows] if rows else []
        return chunk_rows(serialized_rows, self._max_rows, self._max_bytes)
