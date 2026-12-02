import logging


class ClientCleanup:
    _outbox = None

    def abort(self, client_id, done):
        self._clean_in_node(client_id, "abortado", done)

    def client_done(self, client_id, message, done):
        self._clean_in_node(client_id, "terminado", done)

    def _clean_in_node(self, client_id, reason, done):
        with self._lock:
            self._drop_client(client_id, reason)
        done()

    def _drop_client(self, client_id, reason):
        if client_id in self._finished:
            return
        self._log.finish(client_id)
        if self._outbox is not None:
            self._outbox.discard(client_id)
        state = self._clients.pop(client_id, None)
        self._finished.add(client_id)
        self._drop_extra(client_id, state)
        logging.info("Cliente %s: %s, se borra su estado en %s", client_id, reason, self._origin)

    def _drop_extra(self, client_id, state):
        pass
