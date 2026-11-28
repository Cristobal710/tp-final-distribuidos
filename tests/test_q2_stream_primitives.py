import errno
import hashlib
import json
import socket
import struct
import tempfile
import threading
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from common.protocol import cache_protocol, image_stream, q2_stream
from common.protocol.external import ProtocolError
from common.storage.image_store import ImageStore, require_space


class Q2StreamPrimitivesTest(unittest.TestCase):
    def descriptor(self, data=b'abcdef', **kw):
        return q2_stream.make_descriptor('client', 0, 'b0:b:i0', 1, 'Ada', 'article',
                                         size=len(data), sha256=hashlib.sha256(data).hexdigest(), **kw)

    def test_total_size_exceeds_32_bits_while_metadata_stays_small(self):
        descriptor = self.descriptor()
        descriptor = q2_stream.make_descriptor('client', 0, 'b0:b:i0', 1, 'Ada', 'article',
                                               size=2**40, sha256=descriptor['sha256'])
        for kind in ('BEGIN', 'END'):
            frame = q2_stream.encode_frame(kind, descriptor)
            self.assertLess(len(frame), image_stream.MAX_METADATA)
            self.assertEqual(q2_stream.decode_frame(frame), (kind, descriptor, b'', None))

    def test_chunks_have_exact_index_and_length(self):
        descriptor = self.descriptor(chunk_bytes=4)
        self.assertEqual(q2_stream.decode_frame(q2_stream.encode_frame('CHUNK', descriptor, b'ef', 1)),
                         ('CHUNK', descriptor, b'ef', 1))
        for index, body in ((1, b'efg'), (2, b''), (-1, b'abcd'), (True, b'ef')):
            with self.assertRaises(ProtocolError):
                q2_stream.encode_frame('CHUNK', descriptor, body, index)

    def test_journal_key_order_does_not_change_replayed_frame_bytes(self):
        descriptor = self.descriptor()
        replayed = json.loads(json.dumps(descriptor, sort_keys=True))
        self.assertEqual(q2_stream.encode_frame('END', descriptor), q2_stream.encode_frame('END', replayed))

    def test_evidence_binds_destination_and_row_not_only_image_hash(self):
        descriptor = self.descriptor()
        modified = q2_stream.make_descriptor('client', 1, 'b0:b:i0', 1, 'Ada', 'article',
                                             size=descriptor['size'], sha256=descriptor['sha256'])
        self.assertNotEqual(q2_stream.publication_evidence(descriptor), q2_stream.publication_evidence(modified))
        descriptor['name'] = 'changed'
        with self.assertRaises(ProtocolError):
            q2_stream.validate_descriptor(descriptor)

    def test_malformed_envelopes_are_protocol_errors(self):
        descriptor = self.descriptor()
        bad_metadata = json.dumps(dict(kind={}, descriptor=descriptor, index=None)).encode()
        for body in (b'Q2S2', b'Q2S2' + struct.pack('>I', image_stream.MAX_METADATA + 1),
                     b'Q2S2' + struct.pack('>I', len(bad_metadata)) + bad_metadata):
            with self.assertRaises(ProtocolError):
                q2_stream.decode_frame(body)
        with self.assertRaises(ProtocolError):
            q2_stream.make_descriptor('c', 0, 'b0:b:i0', 0, None, None, size=4)

    def test_mutation_identity_survives_new_live_request(self):
        first = cache_protocol.request('SET', 'IMAGE', 'c', 'b0:b:i0', 0,
                                       image_url='url', size=6, sha256=self.descriptor()['sha256'])
        retry = dict(first, request_id='new-live-attempt')
        self.assertEqual(cache_protocol.operation_id(first), cache_protocol.operation_id(retry))
        self.assertEqual(cache_protocol.decode(cache_protocol.encode(first)), first)

    def test_raw_body_leaves_following_protocol_bytes_unconsumed(self):
        data = bytes(range(256)) * 1000
        with tempfile.TemporaryDirectory() as directory:
            store = ImageStore(directory)
            source = store.write_chunks(data[i:i+1024] for i in range(0, len(data), 1024))
            target = store.new_temp()
            left, right = socket.socketpair()
            self.addCleanup(left.close)
            self.addCleanup(right.close)
            errors = []
            def sender():
                try:
                    image_stream.send_file(left, store.path(source), source['size'], chunk_bytes=197)
                    left.sendall(b'NEXT')
                except Exception as error:
                    errors.append(error)
            thread = threading.Thread(target=sender)
            thread.start()
            image_stream.receive_file(right, target, source['size'], source['sha256'], chunk_bytes=113)
            self.assertEqual(right.recv(4), b'NEXT')
            thread.join(2)
            self.assertFalse(thread.is_alive())
            self.assertFalse(errors)
            self.assertEqual(store.commit(target), source)

    def test_truncated_or_corrupt_body_cannot_commit(self):
        for body in (b'ab', b'wrong!'):
            with self.subTest(body=body), tempfile.TemporaryDirectory() as directory:
                left, right = socket.socketpair()
                try:
                    left.sendall(body)
                    left.shutdown(socket.SHUT_WR)
                    with self.assertRaises((ConnectionError, ProtocolError)):
                        image_stream.receive_file(right, Path(directory) / 'image.part', 6,
                                                  self.descriptor()['sha256'])
                finally:
                    left.close()
                    right.close()

    def test_store_replay_keeps_committed_reference_and_removes_partial(self):
        with tempfile.TemporaryDirectory() as directory:
            store = ImageStore(directory)
            retained = store.write_chunks([b'keep'])
            orphan = store.write_chunks([b'orphan'])
            partial = store.new_temp()
            partial.write_bytes(b'partial')
            store.reconcile([retained])
            store.validate(retained)
            self.assertFalse(store.path(orphan).exists())
            self.assertFalse(partial.exists())
            with self.assertRaises(ValueError):
                store.path(dict(retained, path='../outside'))

    def test_disk_watermark_keeps_partial_uncommitted_and_resumes_after_space_returns(self):
        with tempfile.TemporaryDirectory() as directory:
            store = ImageStore(directory)
            usage = 'common.storage.image_store.shutil.disk_usage'
            with patch.dict('os.environ', IMAGE_DISK_RESERVE_BYTES='100'), patch(usage) as disk:
                disk.side_effect = [SimpleNamespace(free=104), SimpleNamespace(free=103)]
                with self.assertRaises(OSError) as failure:
                    store.write_chunks([b'abcd'])
                self.assertEqual(failure.exception.errno, errno.ENOSPC)
                self.assertEqual(list((Path(directory) / 'tmp').iterdir()), [])
                self.assertEqual(list((Path(directory) / 'blobs').iterdir()), [])
                disk.side_effect = None
                disk.return_value = SimpleNamespace(free=104)
                saved = store.write_chunks([b'abcd'])
                self.assertEqual(saved['size'], 4)
                store.validate(saved)
                disk.return_value = SimpleNamespace(free=0)
                # Low space must not prevent retirement of an existing file.
                store.delete(saved)

    def test_disk_watermark_uses_capacity_without_a_fixed_image_size_limit(self):
        with patch('common.storage.image_store.shutil.disk_usage', return_value=SimpleNamespace(free=2**41)):
            self.assertEqual(require_space('/unused', 2**40, 64 * 1024**2), 2**41)
            with self.assertRaises(ValueError):
                require_space('/unused', 0, -1)


if __name__ == '__main__':
    unittest.main()
