"""The existing Bully election, independent of Docker restart policy."""
import logging
import math
import time

from common.heartbeat import OK, PING, PONG, parse_pong, ping_message, pong_reply

ELECTION = "ELECTION"
ANSWER = "ANSWER"
COORDINATOR = "COORDINATOR"
FOLLOWER = "seguidor"
ELECTING = "eligiendo"
LEADER = "lider"
MAX_RECEIVE_BATCH = 128


class Bully:
    def __init__(self, node_id, peers, transport, clock=time.monotonic, *,
                 ping_interval=1.0, missed_pings=3, election_timeout=2.0,
                 on_elected=None, on_demoted=None):
        if type(node_id) is not int or not 0 <= node_id < len(peers):
            raise ValueError("Identidad fuera del grupo de eleccion")
        if (not math.isfinite(ping_interval) or ping_interval <= 0
                or type(missed_pings) is not int or missed_pings < 1
                or not math.isfinite(election_timeout) or election_timeout <= 0):
            raise ValueError("Tiempos de eleccion invalidos")
        self._id, self._monitors = node_id, list(peers)
        self._transport, self._clock = transport, clock
        self._ping_interval, self._timeout = ping_interval, missed_pings * ping_interval
        self._election_timeout = election_timeout
        self._on_elected_callback, self._on_demoted_callback = on_elected, on_demoted
        self._role, self._leader = FOLLOWER, None
        self._answered, self._election_deadline = False, None
        self._next_ping, self._sequence = 0.0, 0
        self._last_seen = {}
        self._stopping = False
        self._receive_backlog = False

    @property
    def role(self):
        return self._role

    @property
    def leader(self):
        return self._leader

    def run(self):
        self.start()
        while not self._stopping:
            received = (self._transport.receive_nowait() if self._receive_backlog else
                        self._transport.receive(self._wait_seconds()))
            if self._stopping:
                break
            handled = 0
            while received is not None and not self._stopping:
                self.handle(*received)
                handled += 1
                if self._stopping or handled == MAX_RECEIVE_BATCH:
                    break
                received = self._transport.receive_nowait()
            if self._stopping:
                break
            # A full batch may leave healthy replies waiting. Keep probes and
            # stop handling active, but defer expiry until the backlog clears.
            self._receive_backlog = handled == MAX_RECEIVE_BATCH
            self.tick()

    def stop(self):
        self._stopping = True
        self._transport.wake()

    def start(self):
        self._start_election()

    def handle(self, message, address):
        parts = message.decode(errors="replace").split()
        if not parts:
            return
        kind = parts[0]
        if kind == PING:
            reply = pong_reply(message, OK, self._monitors[self._id])
            if reply is not None:
                self._transport.reply(address, reply)
            return
        if kind == PONG:
            pong = parse_pong(message)
            if pong is not None:
                self._last_seen[pong[0].rpartition(":")[0]] = self._clock()
            return
        sender = self._sender_of(parts)
        if sender is None:
            return
        if kind == ELECTION:
            self._on_election(sender)
        elif kind == ANSWER:
            self._on_answer(sender)
        elif kind == COORDINATOR:
            self._on_coordinator(sender)

    def tick(self):
        now = self._clock()
        if (not self._receive_backlog and self._role == ELECTING
                and now >= self._election_deadline):
            if self._answered:
                self._start_election()
            else:
                self._become_leader()
        if now < self._next_ping:
            return
        self._next_ping = now + self._ping_interval
        if self._role == LEADER:
            self._announce()
            self._leader_tick(now)
        elif self._role == FOLLOWER:
            self._watch_leader(now)

    def _wait_seconds(self):
        deadlines = [self._next_ping]
        if self._role == ELECTING:
            deadlines.append(self._election_deadline)
        return max(0.0, min(deadlines) - self._clock())

    def _sender_of(self, parts):
        if len(parts) != 2 or not parts[1].isdigit():
            return None
        sender = int(parts[1])
        if sender == self._id or sender >= len(self._monitors):
            return None
        return sender

    def _on_election(self, sender):
        if sender > self._id:
            return
        self._send(sender, ANSWER)
        if self._role == LEADER:
            self._send(sender, COORDINATOR)
        elif self._role != ELECTING:
            self._start_election()

    def _on_answer(self, sender):
        if sender > self._id and self._role == ELECTING:
            self._answered = True
            self._election_deadline = self._clock() + self._election_timeout

    def _demote(self):
        if self._role == LEADER and self._on_demoted_callback is not None:
            self._on_demoted_callback()

    def _on_coordinator(self, sender):
        if sender < self._id:
            if self._role != ELECTING:
                self._start_election()
            return
        self._demote()
        self._role, self._leader = FOLLOWER, sender
        self._answered, self._election_deadline = False, None
        self._last_seen[self._monitors[sender]] = self._clock()

    def _start_election(self):
        higher = range(self._id + 1, len(self._monitors))
        if not higher:
            self._become_leader()
            return
        self._demote()
        self._role, self._leader = ELECTING, None
        self._answered = False
        self._election_deadline = self._clock() + self._election_timeout
        for peer in higher:
            self._send(peer, ELECTION)

    def _become_leader(self):
        was_leader = self._role == LEADER
        self._role, self._leader = LEADER, self._id
        self._answered, self._election_deadline = False, None
        now = self._clock()
        self._became_leader(now)
        self._next_ping = now
        self._announce()
        if not was_leader:
            logging.info("Grupo Bully: lider elegido: %s", self._monitors[self._id])
            if self._on_elected_callback is not None:
                self._on_elected_callback()

    def _became_leader(self, now):
        pass

    def _leader_tick(self, now):
        pass

    def _watch_leader(self, now):
        if self._leader is None:
            if not self._receive_backlog:
                self._start_election()
            return
        leader = self._monitors[self._leader]
        if not self._receive_backlog and now - self._last_seen.get(leader, now) > self._timeout:
            self._start_election()
            return
        self._ping(leader)

    def _announce(self):
        for peer in range(len(self._monitors)):
            if peer != self._id:
                self._send(peer, COORDINATOR)

    def _ping(self, target):
        self._sequence += 1
        self._transport.send(target, ping_message(f"{target}:{self._sequence}"))

    def _send(self, peer, kind):
        self._transport.send(self._monitors[peer], f"{kind} {self._id}".encode())
