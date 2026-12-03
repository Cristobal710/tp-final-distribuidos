import os
import socket
import unittest
from unittest.mock import patch

from common.heartbeat import OK, RECOVERING, HeartbeatServer, parse_pong, ping_message, pong_reply


class HeartbeatMessagesTest(unittest.TestCase):

    def test_a_ping_is_answered_with_its_token_and_the_state(self):
        self.assertEqual(pong_reply(ping_message("top20_0:7"), OK), b"PONG top20_0:7 ok")

    def test_malformed_pings_get_no_answer(self):
        for message in (b"", b"PING", b"PING a b", b"PONG a ok", b"HOLA a"):
            self.assertIsNone(pong_reply(message, OK))

    def test_a_named_node_only_answers_pings_addressed_to_it(self):
        self.assertEqual(pong_reply(ping_message("top20_0:7"), OK, "top20_0"), b"PONG top20_0:7 ok")
        for token in ("word_counter_3:7", "top20_01:7", "top20_0", "top20:7"):
            self.assertIsNone(pong_reply(ping_message(token), OK, "top20_0"))

    def test_parses_a_pong(self):
        self.assertEqual(parse_pong(b"PONG classifier_2:3 recuperando"), ("classifier_2:3", RECOVERING))
        for message in (b"PONG a", b"PING a ok", b"", b"PONG a ok extra"):
            self.assertIsNone(parse_pong(message))


class HeartbeatServerTest(unittest.TestCase):

    def setUp(self):
        self.server = HeartbeatServer(0, "127.0.0.1").start()
        self.client = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.client.settimeout(2)

    def tearDown(self):
        self.client.close()
        self.server.stop()

    def ask(self, message):
        self.client.sendto(message, ("127.0.0.1", self.server.port))
        return self.client.recvfrom(1024)[0]

    def test_answers_each_ping(self):
        self.assertEqual(self.ask(ping_message("n:1")), b"PONG n:1 ok")
        self.assertEqual(self.ask(ping_message("n:2")), b"PONG n:2 ok")

    def test_a_node_that_took_the_address_of_a_dead_one_does_not_answer_for_it(self):
        self.server.stop()
        with patch.dict(os.environ, {"HEARTBEAT_NAME": "text_processor_4"}):
            self.server = HeartbeatServer(0, "127.0.0.1").start()
        self.client.settimeout(0.3)
        with self.assertRaises(socket.timeout):
            self.ask(ping_message("word_counter_3:9"))
        self.client.settimeout(2)
        self.assertEqual(self.ask(ping_message("text_processor_4:10")), b"PONG text_processor_4:10 ok")

    def test_answers_with_the_current_state(self):
        self.server.set_state(RECOVERING)
        self.assertEqual(self.ask(ping_message("n:1")), b"PONG n:1 recuperando")
        self.server.set_state(OK)
        self.assertEqual(self.ask(ping_message("n:2")), b"PONG n:2 ok")

    def test_ignores_malformed_messages_and_keeps_answering(self):
        self.client.sendto(b"basura", ("127.0.0.1", self.server.port))
        self.assertEqual(self.ask(ping_message("n:1")), b"PONG n:1 ok")

    def test_recovery_notifies_registered_listeners_once(self):
        ready = []
        self.server.set_state(RECOVERING)
        self.server.when_ready(lambda: ready.append("recovered"))
        self.assertEqual(ready, [])
        self.server.set_state(OK)
        self.server.set_state(OK)
        self.assertEqual(ready, ["recovered"])
        self.server.when_ready(lambda: ready.append("already ready"))
        self.assertEqual(ready, ["recovered", "already ready"])

    def test_stops(self):
        self.server.stop()
        self.assertFalse(self.server._thread.is_alive())


if __name__ == "__main__":
    unittest.main()
