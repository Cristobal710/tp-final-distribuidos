"""Docker supervision adapter around the shared Bully election."""
import logging
import math
import time

from common.election.bully import Bully, ELECTING, FOLLOWER, LEADER, ELECTION, ANSWER, COORDINATOR


class Monitor(Bully):
    def __init__(self, monitor_id, monitors, nodes, transport, restart, clock=time.monotonic,
                 ping_interval=1.0, missed_pings=3, grace_seconds=10.0, election_timeout=2.0):
        if not math.isfinite(grace_seconds) or grace_seconds < 0:
            raise ValueError("Periodo de gracia invalido")
        super().__init__(monitor_id, monitors, transport, clock, ping_interval=ping_interval,
                         missed_pings=missed_pings, election_timeout=election_timeout)
        self._nodes, self._restart = list(nodes), restart
        self._grace_seconds = grace_seconds

    def _became_leader(self, now):
        for target in self._targets():
            self._last_seen[target] = now + self._grace_seconds

    def _leader_tick(self, now):
        for target in self._targets():
            if now - self._last_seen.get(target, now) > self._timeout:
                logging.warning("Monitor %s: %s no responde, se reinicia", self._id, target)
                self._restart(target)
                self._last_seen[target] = now + self._grace_seconds
            self._ping(target)

    def _targets(self):
        return self._nodes + [name for peer, name in enumerate(self._monitors) if peer != self._id]
