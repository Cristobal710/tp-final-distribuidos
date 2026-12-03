import http.server
import os
import socketserver
import tempfile
import threading
import unittest
from concurrent.futures import Future

from monitor import ELECTING, FOLLOWER, LEADER, Monitor
from restarter import BackgroundRestarter, DockerRestarter

MONITORS = ["monitor_0", "monitor_1", "monitor_2"]
NODES = ["classifier_0", "top20_0"]


class FakeTransport:

    def __init__(self):
        self.sent = []
        self.replies = []

    def send(self, name, payload):
        self.sent.append((name, payload.decode()))

    def reply(self, address, payload):
        self.replies.append((address, payload.decode()))

    def take(self):
        sent, self.sent = self.sent, []
        return sent

    def wake(self):
        pass


class Clock:

    def __init__(self):
        self.now = 100.0

    def __call__(self):
        return self.now


class ControlledRestarter:
    def __init__(self, running=True):
        self.available = True
        self.running = running
        self.requests = []

    def submit(self, name, eligible):
        if not self.available or not eligible():
            return None
        future = Future()
        if self.running:
            future.set_running_or_notify_cancel()
        self.requests.append((name, future, eligible))
        return future


class MonitorTest(unittest.TestCase):

    def monitor(self, monitor_id, restart=None):
        self.transport = FakeTransport()
        self.clock = Clock()
        self.restarted = []
        return Monitor(
            monitor_id, MONITORS, NODES, self.transport,
            self.restarted.append if restart is None else restart, self.clock,
            ping_interval=1.0, missed_pings=3, grace_seconds=10.0, election_timeout=2.0,
        )

    def advance(self, monitor, seconds, answering=()):
        for _ in range(int(seconds)):
            self.clock.now += 1
            monitor.tick()
            for name, message in list(self.transport.sent):
                kind, token = message.split()[:2]
                if kind == "PING" and name in answering:
                    monitor.handle(f"PONG {token} ok".encode(), (name, 9000))

    def pings(self):
        return sorted(name for name, message in self.transport.take() if message.startswith("PING"))

    def test_the_highest_monitor_becomes_leader_at_once(self):
        monitor = self.monitor(2)
        monitor.start()
        self.assertEqual((monitor.role, monitor.leader), (LEADER, 2))
        self.assertEqual(sorted(self.transport.take()),
                         [("monitor_0", "COORDINATOR 2"), ("monitor_1", "COORDINATOR 2")])

    def test_a_lower_monitor_asks_the_higher_ones_and_wins_if_nobody_answers(self):
        monitor = self.monitor(0)
        monitor.start()
        self.assertEqual(monitor.role, ELECTING)
        self.assertEqual(sorted(self.transport.take()), [("monitor_1", "ELECTION 0"), ("monitor_2", "ELECTION 0")])
        self.clock.now += 1.9
        monitor.tick()
        self.assertEqual(monitor.role, ELECTING)
        self.clock.now += 0.2
        monitor.tick()
        self.assertEqual((monitor.role, monitor.leader), (LEADER, 0))
        self.assertIn(("monitor_1", "COORDINATOR 0"), self.transport.sent)
        self.assertIn(("monitor_2", "COORDINATOR 0"), self.transport.sent)

    def test_follows_the_higher_monitor_that_answers_and_proclaims_itself(self):
        monitor = self.monitor(0)
        monitor.start()
        monitor.handle(b"ANSWER 2", ("monitor_2", 9000))
        self.clock.now += 3
        monitor.tick()
        self.assertEqual(monitor.role, ELECTING)
        monitor.handle(b"COORDINATOR 2", ("monitor_2", 9000))
        self.assertEqual((monitor.role, monitor.leader), (FOLLOWER, 2))

    def test_starts_again_if_the_one_that_answered_never_proclaims_itself(self):
        monitor = self.monitor(0)
        monitor.start()
        self.transport.take()
        monitor.handle(b"ANSWER 1", ("monitor_1", 9000))
        self.clock.now += 2.1
        monitor.tick()
        self.assertEqual(monitor.role, ELECTING)
        self.assertEqual(sorted(self.transport.take()), [("monitor_1", "ELECTION 0"), ("monitor_2", "ELECTION 0")])

    def test_the_leader_answers_an_election_and_reminds_who_leads(self):
        monitor = self.monitor(2)
        monitor.start()
        self.transport.take()
        monitor.handle(b"ELECTION 0", ("monitor_0", 9000))
        self.assertEqual(self.transport.take(), [("monitor_0", "ANSWER 2"), ("monitor_0", "COORDINATOR 2")])
        self.assertEqual(monitor.role, LEADER)

    def test_a_follower_answers_a_lower_election_and_runs_its_own(self):
        monitor = self.monitor(1)
        monitor.handle(b"COORDINATOR 2", ("monitor_2", 9000))
        monitor.handle(b"ELECTION 0", ("monitor_0", 9000))
        self.assertEqual(self.transport.take(), [("monitor_0", "ANSWER 1"), ("monitor_2", "ELECTION 1")])
        self.assertEqual(monitor.role, ELECTING)

    def test_a_coordinator_from_a_lower_monitor_makes_the_higher_one_take_over(self):
        monitor = self.monitor(2)
        monitor.handle(b"COORDINATOR 0", ("monitor_0", 9000))
        self.assertEqual((monitor.role, monitor.leader), (LEADER, 2))
        self.assertIn(("monitor_0", "COORDINATOR 2"), self.transport.sent)

    def test_the_leader_pings_every_node_and_the_other_monitors(self):
        monitor = self.monitor(2)
        monitor.start()
        self.transport.take()
        monitor.tick()
        self.assertEqual(self.pings(), sorted(NODES + ["monitor_0", "monitor_1"]))

    def test_the_leader_keeps_announcing_itself_in_case_the_first_one_was_lost(self):
        monitor = self.monitor(2)
        monitor.start()
        self.transport.take()
        self.clock.now += 1
        monitor.tick()
        announced = sorted(item for item in self.transport.take() if item[1].startswith("COORDINATOR"))
        self.assertEqual(announced, [("monitor_0", "COORDINATOR 2"), ("monitor_1", "COORDINATOR 2")])

    def test_two_leaders_end_up_following_the_highest(self):
        lower = self.monitor(1)
        lower.handle(b"COORDINATOR 0", ("monitor_0", 9000))
        self.assertEqual(lower.role, ELECTING)
        self.clock.now += 3
        lower.tick()
        self.assertEqual(lower.role, LEADER)
        lower.handle(b"COORDINATOR 2", ("monitor_2", 9000))
        self.assertEqual((lower.role, lower.leader), (FOLLOWER, 2))

    def test_a_node_that_answers_is_never_restarted(self):
        monitor = self.monitor(2)
        monitor.start()
        self.advance(monitor, 30, answering=NODES + ["monitor_0", "monitor_1"])
        self.assertEqual(self.restarted, [])

    def test_a_new_leader_gives_every_node_the_grace_period_before_judging_it(self):
        monitor = self.monitor(2)
        monitor.start()
        self.advance(monitor, 9)
        self.assertEqual(self.restarted, [])
        self.advance(monitor, 1)
        self.assertEqual(sorted(self.restarted), sorted(NODES + ["monitor_0", "monitor_1"]))

    def test_restarts_a_silent_node_once_and_waits_the_grace_period(self):
        monitor = self.monitor(2)
        monitor.start()
        answering = ["classifier_0", "monitor_0", "monitor_1"]
        self.advance(monitor, 9, answering)
        self.assertEqual(self.restarted, [])
        self.advance(monitor, 1, answering)
        self.assertEqual(self.restarted, ["top20_0"])
        self.advance(monitor, 9, answering)
        self.assertEqual(self.restarted, ["top20_0"])
        self.advance(monitor, 1, answering)
        self.assertEqual(self.restarted, ["top20_0", "top20_0"])

    def test_restarts_a_node_that_stops_answering(self):
        monitor = self.monitor(2)
        monitor.start()
        everyone = NODES + ["monitor_0", "monitor_1"]
        self.advance(monitor, 20, everyone)
        self.advance(monitor, 3, [name for name in everyone if name != "classifier_0"])
        self.assertEqual(self.restarted, [])
        self.advance(monitor, 1, [name for name in everyone if name != "classifier_0"])
        self.assertEqual(self.restarted, ["classifier_0"])

    def test_a_restarted_node_that_comes_back_is_left_alone(self):
        monitor = self.monitor(2)
        monitor.start()
        others = ["classifier_0", "monitor_0", "monitor_1"]
        self.advance(monitor, 14, others)
        self.advance(monitor, 30, others + ["top20_0"])
        self.assertEqual(self.restarted, ["top20_0"])

    def test_the_leader_restarts_a_silent_monitor(self):
        monitor = self.monitor(2)
        monitor.start()
        self.advance(monitor, 14, NODES + ["monitor_0"])
        self.assertEqual(self.restarted, ["monitor_1"])

    def test_a_follower_only_pings_the_leader(self):
        monitor = self.monitor(0)
        monitor.handle(b"COORDINATOR 2", ("monitor_2", 9000))
        self.clock.now += 1
        monitor.tick()
        self.assertEqual(self.pings(), ["monitor_2"])
        self.assertEqual(self.restarted, [])

    def test_a_follower_starts_an_election_when_the_leader_stops_answering(self):
        monitor = self.monitor(0)
        monitor.handle(b"COORDINATOR 2", ("monitor_2", 9000))
        self.advance(monitor, 3)
        self.assertEqual(monitor.role, FOLLOWER)
        self.advance(monitor, 1)
        self.assertEqual(monitor.role, ELECTING)
        self.assertIn(("monitor_2", "ELECTION 0"), self.transport.sent)

    def test_a_follower_keeps_following_a_leader_that_answers(self):
        monitor = self.monitor(0)
        monitor.handle(b"COORDINATOR 2", ("monitor_2", 9000))
        self.advance(monitor, 20, answering=["monitor_2"])
        self.assertEqual((monitor.role, monitor.leader), (FOLLOWER, 2))

    def test_answers_pings_from_other_monitors(self):
        monitor = self.monitor(1)
        monitor.handle(b"PING monitor_1:5", ("10.0.0.2", 9000))
        self.assertEqual(self.transport.replies, [(("10.0.0.2", 9000), "PONG monitor_1:5 ok")])

    def test_does_not_answer_pings_addressed_to_another_monitor(self):
        monitor = self.monitor(1)
        monitor.handle(b"PING monitor_2:5", ("10.0.0.2", 9000))
        self.assertEqual(self.transport.replies, [])

    def test_ignores_messages_from_itself_unknown_monitors_or_malformed(self):
        monitor = self.monitor(1)
        for message in (b"COORDINATOR 1", b"COORDINATOR 7", b"COORDINATOR x", b"ELECTION", b"", b"OTRO 0"):
            monitor.handle(message, ("x", 9000))
        self.assertEqual((monitor.role, monitor.leader), (FOLLOWER, None))
        self.assertEqual(self.transport.sent, [])

    def test_rejects_an_id_outside_the_monitors(self):
        with self.assertRaises(ValueError):
            Monitor(3, MONITORS, NODES, FakeTransport(), print)

    def test_startup_grace_does_not_replace_actual_heartbeat_time(self):
        monitor = self.monitor(2)
        monitor.start()
        self.assertNotIn("top20_0", monitor._last_seen)
        self.clock.now += 1
        monitor.handle(b"PONG top20_0:1 recuperando", ("top20_0", 9000))
        self.assertEqual(monitor._last_seen["top20_0"], 101)
        others = ["classifier_0", "monitor_0", "monitor_1"]
        self.advance(monitor, 8, others)
        self.assertEqual(self.restarted, [])
        self.advance(monitor, 1, others)
        self.assertEqual(self.restarted, ["top20_0"])

    def test_slow_request_gets_full_grace_after_observed_completion(self):
        restarter = ControlledRestarter()
        monitor = self.monitor(2, restarter)
        monitor.start()
        others = ["classifier_0", "monitor_0", "monitor_1"]
        self.advance(monitor, 30, others)
        self.assertEqual(len(restarter.requests), 1)
        self.assertEqual(monitor._restart_not_before["top20_0"], 110)
        restarter.requests[0][1].set_result(None)
        monitor.tick()
        self.assertEqual(monitor._restart_not_before["top20_0"], 140)
        monitor.handle(b"PONG top20_0:2 recuperando", ("top20_0", 9000))
        self.advance(monitor, 9, others)
        self.assertEqual(len(restarter.requests), 1)
        self.assertEqual(monitor._last_seen["top20_0"], 130)
        self.advance(monitor, 1, others)
        self.assertEqual(len(restarter.requests), 2)

    def test_busy_submission_does_not_log_or_extend_grace_and_uses_fresh_liveness(self):
        restarter = ControlledRestarter()
        restarter.available = False
        monitor = self.monitor(2, restarter)
        monitor.start()
        others = ["classifier_0", "monitor_0", "monitor_1"]
        with self.assertNoLogs(level="WARNING"):
            self.advance(monitor, 15, others)
        self.assertEqual(monitor._restart_not_before["top20_0"], 110)
        self.assertEqual(restarter.requests, [])
        restarter.available = True
        monitor.handle(b"PONG top20_0:3 ok", ("top20_0", 9000))
        self.advance(monitor, 1, others)
        self.assertEqual(restarter.requests, [])

    def test_timeout_is_unknown_and_requires_cooldown_and_continued_silence(self):
        restarter = ControlledRestarter()
        monitor = self.monitor(2, restarter)
        monitor.start()
        others = ["classifier_0", "monitor_0", "monitor_1"]
        self.advance(monitor, 12, others)
        restarter.requests[0][1].set_exception(TimeoutError("slow Docker"))
        with self.assertLogs(level="WARNING") as logs:
            monitor.tick()
        self.assertEqual(len(logs.records), 1)
        self.assertIn("resultado desconocido", logs.output[0])
        self.assertIsNone(logs.records[0].exc_info)
        self.assertEqual(monitor._restart_not_before["top20_0"], 122)
        self.advance(monitor, 8, others)
        monitor.handle(b"PONG top20_0:4 ok", ("top20_0", 9000))
        self.advance(monitor, 3, others)
        self.assertEqual(len(restarter.requests), 1)
        self.advance(monitor, 1, others)
        self.assertEqual(len(restarter.requests), 2)

    def test_unexpected_restart_failure_preserves_traceback(self):
        restarter = ControlledRestarter()
        monitor = self.monitor(2, restarter)
        monitor.start()
        self.advance(monitor, 10, ["classifier_0", "monitor_0", "monitor_1"])
        restarter.requests[0][1].set_exception(RuntimeError("programming failure"))
        with self.assertLogs(level="ERROR") as logs:
            monitor.tick()
        self.assertIsNotNone(logs.records[0].exc_info)

    def test_loop_pause_probes_before_restarting_a_silent_target(self):
        monitor = self.monitor(2)
        monitor.start()
        everyone = NODES + ["monitor_0", "monitor_1"]
        self.advance(monitor, 20, everyone)
        seen = dict(monitor._last_seen)
        self.transport.take()
        self.clock.now += 100
        monitor.tick()
        self.assertEqual(self.restarted, [])
        self.assertEqual(monitor._last_seen, seen)
        self.assertEqual(self.pings(), sorted(everyone))
        others = [name for name in everyone if name != "top20_0"]
        self.advance(monitor, 2, others)
        self.assertEqual(self.restarted, [])
        self.advance(monitor, 1, others)
        self.assertEqual(self.restarted, ["top20_0"])

    def test_loop_pause_then_fresh_responses_does_not_restart_healthy_targets(self):
        monitor = self.monitor(2)
        monitor.start()
        everyone = NODES + ["monitor_0", "monitor_1"]
        self.advance(monitor, 20, everyone)
        self.clock.now += 100
        monitor.tick()
        self.advance(monitor, 10, everyone)
        self.assertEqual(self.restarted, [])

    def test_stop_disables_future_ticks_and_unsent_requests(self):
        restarter = ControlledRestarter(running=False)
        monitor = self.monitor(2, restarter)
        monitor.start()
        self.advance(monitor, 10, ["classifier_0", "monitor_0", "monitor_1"])
        _, future, eligible = restarter.requests[0]
        self.assertTrue(eligible())
        self.transport.take()
        monitor.stop()
        self.assertFalse(eligible())
        self.assertTrue(future.cancelled())
        self.advance(monitor, 50)
        self.assertEqual(len(restarter.requests), 1)
        self.assertEqual(self.transport.sent, [])

    def test_demotion_disables_unsent_requests_even_after_reelection(self):
        restarter = ControlledRestarter(running=False)
        monitor = self.monitor(1, restarter)
        monitor.start()
        self.advance(monitor, 12, ["classifier_0", "monitor_0", "monitor_2"])
        _, future, eligible = restarter.requests[0]
        monitor.handle(b"COORDINATOR 2", ("monitor_2", 9000))
        self.assertFalse(eligible())
        self.assertTrue(future.cancelled())
        monitor._become_leader()
        self.advance(monitor, 10, ["classifier_0", "monitor_0", "monitor_2"])
        self.assertFalse(eligible())

    def test_repeated_lower_coordinator_does_not_extend_startup_grace(self):
        monitor = self.monitor(2)
        monitor.start()
        self.advance(monitor, 5, NODES + ["monitor_0", "monitor_1"])
        monitor.handle(b"COORDINATOR 0", ("monitor_0", 9000))
        self.assertEqual(monitor._restart_not_before["top20_0"], 110)

    def test_backlog_defers_restarts_but_keeps_probes_and_completion_observation(self):
        restarter = ControlledRestarter()
        monitor = self.monitor(2, restarter)
        monitor.start()
        others = ["classifier_0", "monitor_0", "monitor_1"]
        self.advance(monitor, 10, others)
        restarter.requests[0][1].set_result(None)
        monitor._receive_backlog = True
        self.transport.take()
        self.advance(monitor, 12, others)
        self.assertEqual(len(restarter.requests), 1)
        self.assertEqual(monitor._restart_not_before["top20_0"], 121)
        self.assertIn("top20_0", self.pings())
        monitor._receive_backlog = False
        self.advance(monitor, 1, others)
        self.assertEqual(len(restarter.requests), 2)


class UnixDockerRestartSmokeTest(unittest.TestCase):
    def test_real_http_timeouts_keep_cooldown_while_server_work_is_still_running(self):
        begin_requests, finish_operations = threading.Event(), threading.Event()
        received_two, received_retry = threading.Event(), threading.Event()
        requests, finished = [], []
        lock = threading.Lock()

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_POST(self):
                with lock:
                    requests.append(self.path)
                    if len(requests) == 2:
                        received_two.set()
                    if len(requests) == 3:
                        received_retry.set()
                finish_operations.wait(2)
                with lock:
                    finished.append(self.path)
                try:
                    self.send_response(204)
                    self.end_headers()
                except OSError:
                    pass  # The timed-out client has already closed its socket.

            def log_message(self, *args):
                pass

        class Server(socketserver.ThreadingMixIn, socketserver.UnixStreamServer):
            daemon_threads = True

        with tempfile.TemporaryDirectory(prefix="monitor-http-") as directory:
            path = os.path.join(directory, "docker.sock")
            server = Server(path, Handler)
            server_thread = threading.Thread(target=lambda: server.serve_forever(0.01), daemon=True)
            server_thread.start()
            docker = DockerRestarter(path, timeout=0.05)

            def restart(name):
                begin_requests.wait(2)
                docker.restart(name)

            restarter = BackgroundRestarter(restart)
            clock = Clock()
            monitor = Monitor(0, ["monitor_0"], ["worker_0", "worker_1"], FakeTransport(),
                              restarter, clock, missed_pings=3, grace_seconds=10)
            try:
                with self.assertLogs(level="WARNING") as logs:
                    monitor.start()
                    for _ in range(10):
                        clock.now += 1
                        monitor.tick()
                    self.assertEqual(len(monitor._pending), 2)
                    self.assertIsNone(restarter.submit("worker_2"))
                    first_requests = [future for future, _ in monitor._pending.values()]
                    begin_requests.set()
                    self.assertTrue(received_two.wait(2))
                    for future in first_requests:
                        with self.assertRaises(TimeoutError):
                            future.result(2)
                    monitor.tick()
                    self.assertEqual(monitor._restart_not_before,
                                     {"worker_0": 120, "worker_1": 120})
                    self.assertEqual(finished, [])
                    for _ in range(9):
                        clock.now += 1
                        monitor.tick()
                    self.assertEqual(len(requests), 2)
                    monitor.handle(b"PONG worker_0:99 ok", ("worker_0", 9000))
                    clock.now += 1
                    monitor.tick()
                    self.assertTrue(received_retry.wait(2))
                    self.assertEqual(requests.count("/containers/worker_0/restart?t=0"), 1)
                    self.assertEqual(requests.count("/containers/worker_1/restart?t=0"), 2)
                    self.assertEqual(finished, [])
                admissions = [entry for entry in logs.output if "reinicio admitido" in entry]
                self.assertEqual(sum("worker_0" in entry for entry in admissions), 1)
                self.assertEqual(sum("worker_1" in entry for entry in admissions), 2)
                unknown = [record for record in logs.records if "resultado desconocido" in record.message]
                self.assertEqual(len(unknown), 2)
                self.assertTrue(all(record.exc_info is None for record in unknown))
            finally:
                monitor.stop()
                begin_requests.set()
                finish_operations.set()
                restarter.close(1)
                server.shutdown()
                server.server_close()
                server_thread.join(1)


if __name__ == "__main__":
    unittest.main()
