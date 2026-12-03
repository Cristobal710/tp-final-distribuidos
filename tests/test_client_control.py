import socket
import threading
import time
import unittest
from unittest.mock import Mock

from common.client_control import ClientControlListener
from common.protocol import articles, external, internal
from common.publisher.output_queue import OutputQueue
from generate_compose import STATEFUL_NODES, render
from server import Server
from tests.test_compose_tool import BASE
from tests.test_gateway import FakeQueue, article, free_port


class FakeControlInput:

    def __init__(self):
        self.on_message = None
        self.consuming = threading.Event()
        self.stopped = threading.Event()
        self.closed = False

    def start_consuming(self, on_message):
        self.on_message = on_message
        self.consuming.set()
        self.stopped.wait(5)

    def stop_consuming(self):
        self.stopped.set()

    def run_in_consumer_thread(self, callback):
        callback()

    def close(self):
        self.closed = True

    def resume_consuming(self):
        pass


class ClientControlListenerTest(unittest.TestCase):

    def listen(self, on_abort, start=True, on_done=None):
        self.input = FakeControlInput()
        self.errors = []
        listener = ClientControlListener(lambda: self.input, on_abort, self.errors.append, on_done=on_done)
        if start:
            listener.start()
        self.addCleanup(listener.close)
        return listener

    def test_hands_the_client_to_the_node_and_acks_only_when_the_node_is_done(self):
        aborted = []
        self.listen(lambda client_id, done: aborted.append((client_id, done)))
        self.assertTrue(self.input.consuming.wait(2))
        ack = Mock()
        self.input.on_message(internal.encode_client_abort("c1", 0), ack, Mock())
        [(client_id, done)] = aborted
        self.assertEqual(client_id, "c1")
        ack.assert_not_called()
        done()
        ack.assert_called_once_with()

    def test_does_not_listen_until_the_node_recovered(self):
        listener = self.listen(Mock(), start=False)
        self.assertFalse(self.input.consuming.is_set())
        listener.start()
        self.assertTrue(self.input.consuming.wait(2))

    def test_drops_anything_that_is_not_a_client_control(self):
        on_abort = Mock()
        self.listen(on_abort)
        self.assertTrue(self.input.consuming.wait(2))
        for message in (b"basura", internal.encode_texts("c1", 0, [], "b0:t")):
            ack = Mock()
            self.input.on_message(message, ack, Mock())
            ack.assert_called_once_with()
        on_abort.assert_not_called()

    def test_hands_the_end_of_a_client_to_the_node_that_cleans_it(self):
        finished = []
        on_abort = Mock()
        self.listen(on_abort, on_done=lambda client_id, message, done: finished.append((client_id, message, done)))
        self.assertTrue(self.input.consuming.wait(2))
        ack = Mock()
        message = internal.encode_client_done("c1", 0)
        self.input.on_message(message, ack, Mock())
        [(client_id, received, done)] = finished
        self.assertEqual((client_id, received), ("c1", message))
        ack.assert_not_called()
        done()
        ack.assert_called_once_with()
        on_abort.assert_not_called()

    def test_a_node_that_finishes_its_clients_by_itself_just_acks_the_end(self):
        on_abort = Mock()
        self.listen(on_abort)
        self.assertTrue(self.input.consuming.wait(2))
        ack = Mock()
        self.input.on_message(internal.encode_client_done("c1", 0), ack, Mock())
        ack.assert_called_once_with()
        on_abort.assert_not_called()

    def test_a_node_that_cannot_abort_stops_listening_and_reports_it(self):
        self.listen(Mock(side_effect=OSError("disco lleno")))
        self.assertTrue(self.input.consuming.wait(2))
        ack = Mock()
        self.input.on_message(internal.encode_client_abort("c1", 0), ack, Mock())
        ack.assert_not_called()
        self.assertEqual([str(error) for error in self.errors], ["disco lleno"])
        self.assertTrue(self.input.stopped.is_set())


class FakeResults:

    def __init__(self):
        self.on_failure = None
        self.sessions = {}

    def start(self):
        pass

    def wake_waiters(self):
        for session in self.sessions.values():
            session.wakeup.wake()

    def close(self):
        for session in self.sessions.values():
            session.wakeup.close()

    def register(self, client_id, sock):
        from results import _Session
        self.sessions[client_id] = _Session(sock, {})
        return self.sessions[client_id]

    def finish_input(self, client_id, batches):
        pass

    def unregister(self, client_id):
        pass


class GatewayClientControlTest(unittest.TestCase):

    def setUp(self):
        self.queues = []
        self.control = FakeQueue()
        self.results = FakeResults()
        self.port = free_port()
        self.server = Server("127.0.0.1", self.port, 7, self.open_queue, self.results, self.control)
        self.thread = threading.Thread(target=self.server.run)
        self.thread.start()

    def tearDown(self):
        self.server.stop()
        self.thread.join(timeout=10)

    def open_queue(self):
        queue = FakeQueue()
        self.queues.append(queue)
        return queue

    def connect(self):
        for _ in range(50):
            try:
                return socket.create_connection(("127.0.0.1", self.port))
            except ConnectionRefusedError:
                time.sleep(0.05)
        raise AssertionError("El gateway no acepto conexiones")

    def wait_for(self, condition, timeout=5):
        deadline = time.monotonic() + timeout
        while not condition():
            if time.monotonic() > deadline:
                raise AssertionError("No se cumplio la condicion a tiempo")
            time.sleep(0.05)

    def send_batch(self, sock):
        rows = [articles.encode_row(list(article(1)))]
        external.send_message(sock, external.MsgType.ARTICLES, articles.encode_batch(article(1)._fields, rows))

    def published(self):
        return [internal.decode(message) for message in self.control.messages]

    def client_id(self):
        self.wait_for(lambda: self.results.sessions)
        return next(iter(self.results.sessions))

    def test_a_client_that_disconnects_while_sending_is_aborted(self):
        with self.connect() as sock:
            self.send_batch(sock)
            client_id = self.client_id()
        self.wait_for(lambda: self.control.messages)
        [(kind, value)] = self.published()
        self.assertEqual(kind, internal.MsgType.CLIENT_ABORT)
        self.assertEqual((value["client_id"], value["gateway_id"], value["msg_id"]), (client_id, 7, "gateway_7:abort"))

    def test_a_client_that_disconnects_while_waiting_its_results_is_aborted(self):
        with self.connect() as sock:
            self.send_batch(sock)
            external.send_message(sock, external.MsgType.END_OF_DATA)
            client_id = self.client_id()
            self.wait_for(lambda: self.queues and self.queues[0].closed)
        self.wait_for(lambda: self.control.messages)
        self.assertEqual([value["client_id"] for _, value in self.published()], [client_id])

    def test_a_client_whose_results_cannot_be_delivered_is_aborted(self):
        with self.connect() as sock:
            external.send_message(sock, external.MsgType.END_OF_DATA)
            session = self.results.sessions[self.client_id()]
            session.failed = True
            session.finish()
            self.wait_for(lambda: self.control.messages)

    def test_a_client_that_got_all_its_results_is_announced_as_done_and_not_aborted(self):
        with self.connect() as sock:
            external.send_message(sock, external.MsgType.END_OF_DATA)
            client_id = self.client_id()
            self.results.sessions[client_id].finish()
            self.wait_for(lambda: self.control.messages)
        time.sleep(1.5)
        [(kind, value)] = self.published()
        self.assertEqual(kind, internal.MsgType.CLIENT_DONE)
        self.assertEqual((value["client_id"], value["msg_id"]), (client_id, "gateway_7:done"))

    def test_the_abort_is_retried_until_it_is_published(self):
        publish = self.control.send
        attempts = []

        def flaky(message):
            attempts.append(message)
            if len(attempts) == 1:
                raise ConnectionError("rabbit caido")
            publish(message)

        self.control.send = flaky
        with self.connect() as sock:
            self.send_batch(sock)
            self.client_id()
        self.wait_for(lambda: self.control.messages)
        self.assertEqual(len(attempts), 2)


class OutputQueueDiscardTest(unittest.TestCase):

    def test_discard_drops_only_the_pending_outputs_of_that_client(self):
        outbox = OutputQueue(Mock())
        for client_id in ("c1", "c2", "c1"):
            outbox.apply(client_id, {"outputs": [{"msg_id": f"m{len(outbox.items())}", "destination": "d",
                                                  "body": "xyz"}]})
        outbox.discard("c1")
        self.assertEqual([item.client_id for item in outbox.items()], ["c2"])
        self.assertEqual(outbox.pending_bytes, 3)
        self.assertFalse(outbox.has_pending("c1"))


class ComposeClientControlTest(unittest.TestCase):

    def test_the_gateway_declares_a_client_control_queue_for_every_node_that_keeps_client_state(self):
        compose = render(BASE)
        [subscribers] = [line.split(": ", 1)[1] for line in compose.splitlines()
                         if line.strip().startswith("CLIENT_CONTROL_NODES:")]
        names = subscribers.split(",")
        self.assertIn("comparator_1", names)
        self.assertIn("top20_0", names)
        self.assertNotIn("image_cache_0", names)
        self.assertTrue(all(name.rpartition("_")[0] in STATEFUL_NODES for name in names))


if __name__ == "__main__":
    unittest.main()
