import threading
import unittest
from unittest.mock import Mock

from common.protocol import internal
from download import DownloadCancelled
from q2_status import GatewayStatus


class GatewayStatusTest(unittest.TestCase):
    def test_registers_before_send_and_reuses_correlation_on_retry(self):
        helper = GatewayStatus(2, 0.001)
        messages = []

        def send(body):
            messages.append(body)
            request = internal.decode(body)[1]
            if len(messages) == 1:
                wrong = dict(request, correlation_id="stale")
                self.assertFalse(helper.deliver(internal.decode(internal.encode_q2_status_reply(wrong, "MISSING"))[1]))
            else:
                self.assertTrue(helper.deliver(internal.decode(internal.encode_q2_status_reply(request, "MISSING"))[1]))

        reply = helper.lookup("c", 0, "b0:b:i0", Mock(send=send))
        self.assertEqual(reply["status"], "MISSING")
        self.assertEqual(messages[0], messages[1])
        self.assertIsNone(helper._waiter)

    def test_wrong_client_gateway_job_downloader_never_wakes_and_cancel_does(self):
        helper = GatewayStatus(0, 5)
        entered = threading.Event()
        messages, errors = [], []

        def send(body):
            messages.append(internal.decode(body)[1])
            entered.set()

        def run():
            try:
                helper.lookup("c", 0, "b0:b:i0", Mock(send=send))
            except DownloadCancelled as error:
                errors.append(error)

        thread = threading.Thread(target=run)
        thread.start()
        self.assertTrue(entered.wait(1))
        try:
            for fields in ({"client_id": "other"}, {"gateway_id": 1}, {"job_id": "b0:b:i1"}, {"downloader_id": 1}):
                reply = internal.decode(internal.encode_q2_status_reply(dict(messages[0], **fields), "MISSING"))[1]
                self.assertFalse(helper.deliver(reply))
            with self.assertRaises(RuntimeError):
                helper.lookup("other", 0, "b0:b:i1", Mock())
            helper.cancel_client("other")
            self.assertTrue(thread.is_alive())
            helper.cancel_client("c")
        finally:
            helper.cancel_all()
            thread.join(2)
        self.assertEqual(len(errors), 1)
        self.assertIsNone(helper._waiter)

    def test_client_cancel_before_registration_does_not_leave_a_waiter(self):
        helper = GatewayStatus(0)
        helper.cancel_client("c")
        publisher = Mock()
        with self.assertRaises(DownloadCancelled):
            helper.lookup("c", 0, "b0:b:i0", publisher)
        publisher.send.assert_not_called()
        self.assertIsNone(helper._waiter)

    def test_new_boot_changes_correlation_and_cancel_all_is_terminal(self):
        helpers = [GatewayStatus(0), GatewayStatus(0)]
        self.assertNotEqual(helpers[0]._boot, helpers[1]._boot)
        helpers[0].cancel_all()
        with self.assertRaises(DownloadCancelled):
            helpers[0].lookup("c", 0, "b0:b:i0", Mock())
