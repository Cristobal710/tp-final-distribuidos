"""Docker supervision adapter around the shared Bully election."""
import logging
import math
import threading
import time
from concurrent.futures import Future

from common.election.bully import Bully, ELECTING, FOLLOWER, LEADER, ELECTION, ANSWER, COORDINATOR


class Monitor(Bully):
    def __init__(self, monitor_id, monitors, nodes, transport, restart, clock=time.monotonic,
                 ping_interval=1.0, missed_pings=10, grace_seconds=30.0, election_timeout=2.0):
        if not math.isfinite(grace_seconds) or grace_seconds < 0:
            raise ValueError("Periodo de gracia invalido")
        super().__init__(monitor_id, monitors, transport, clock, ping_interval=ping_interval,
                         missed_pings=missed_pings, election_timeout=election_timeout)
        self._nodes, self._restart = list(nodes), restart
        self._grace_seconds = grace_seconds
        self._restart_not_before = {}
        self._pending = {}
        self._leadership = threading.Event()
        self._leader_since = self._last_tick = clock()
        self._probe_until = 0.0

    def _became_leader(self, now):
        if self._leadership.is_set():
            return
        self._leadership = threading.Event()
        self._leadership.set()
        self._leader_since = now
        for target in self._targets():
            self._restart_not_before[target] = max(
                self._restart_not_before.get(target, 0), now + self._grace_seconds)

    def _disable_restarts(self):
        self._leadership.clear()
        for future, _ in self._pending.values():
            future.cancel()

    def _demote(self):
        self._disable_restarts()
        super()._demote()

    def stop(self):
        self._disable_restarts()
        super().stop()

    def tick(self):
        if self._stopping:
            return
        now = self._clock()
        if self._role == LEADER and now - self._last_tick > self._timeout:
            # A paused monitor needs a fresh response window before acting on silence.
            self._probe_until = now + self._timeout
            self._next_ping = min(self._next_ping, now)
        self._last_tick = now
        self._observe_restarts(now)
        super().tick()
        self._observe_restarts(self._clock())

    def _may_restart(self, target, leadership, now):
        return (not self._stopping and self._role == LEADER and leadership.is_set()
                and not self._receive_backlog
                and now >= self._probe_until
                and now >= self._restart_not_before.get(target, 0)
                and now - self._last_seen.get(target, self._leader_since) > self._timeout)

    def _submit_restart(self, target, leadership):
        if hasattr(self._restart, "submit"):
            return self._restart.submit(target, eligible=lambda: self._may_restart(
                target, leadership, self._clock()))
        # Keep simple synchronous callbacks useful for tests and embedded monitors.
        future = Future()
        try:
            future.set_result(self._restart(target))
        except Exception as exc:
            future.set_exception(exc)
        return future

    def _leader_tick(self, now):
        leadership = self._leadership
        for target in self._targets():
            if self._stopping or self._role != LEADER or not leadership.is_set():
                return
            if target not in self._pending and self._may_restart(target, leadership, now):
                future = self._submit_restart(target, leadership)
                if future is not None:
                    self._pending[target] = (future, now)
                    age = now - self._last_seen.get(target, self._leader_since)
                    logging.warning("Monitor %s: reinicio admitido para %s (sin PONG %.1fs)",
                                    self._id, target, age)
            self._ping(target)

    def _observe_restarts(self, now):
        for target, (future, started) in list(self._pending.items()):
            if not future.done():
                continue
            del self._pending[target]
            if future.cancelled():
                continue
            error = future.exception()
            # An unconfirmed request still needs a complete new silence window.
            grace = self._grace_seconds if error is None else max(self._grace_seconds, self._timeout)
            self._restart_not_before[target] = max(self._restart_not_before.get(target, 0), now + grace)
            elapsed = now - started
            if error is None:
                logging.info("Monitor %s: reinicio confirmado para %s en %.1fs; gracia %.1fs",
                             self._id, target, elapsed, grace)
            elif isinstance(error, TimeoutError):
                logging.warning("Monitor %s: reinicio de %s sin confirmar tras %.1fs "
                                "(timeout de Docker); resultado desconocido, espera %.1fs",
                                self._id, target, elapsed, grace)
            else:
                logging.error("Monitor %s: error al reiniciar %s tras %.1fs; espera %.1fs",
                              self._id, target, elapsed, grace,
                              exc_info=(type(error), error, error.__traceback__))

    def _targets(self):
        return self._nodes + [name for peer, name in enumerate(self._monitors) if peer != self._id]
