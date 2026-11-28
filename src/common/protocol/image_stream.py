"""Bounded metadata and raw-file TCP transfers. Total file size is not a frame size."""

import hashlib
import json
import os
import re
import struct

from .external import ProtocolError

CHUNK_BYTES = 65536
MAX_METADATA = 65536
_LENGTH = struct.Struct('>I')
_UNSET = object()


def check_cancelled(cancelled):
    if cancelled is not None and (cancelled() if callable(cancelled) else cancelled.is_set()):
        raise InterruptedError('Image transfer cancelled')


def validate_file(size, sha256=_UNSET):
    if type(size) is not int or size <= 0:
        raise ProtocolError('Invalid image size')
    if sha256 is not _UNSET and (not isinstance(sha256, str) or not re.fullmatch('[0-9a-f]{64}', sha256)):
        raise ProtocolError('Invalid image digest')


def _send(sock, data, cancelled=None, progress=None):
    view = memoryview(data)
    while view:
        check_cancelled(cancelled)
        sent = sock.send(view)
        if not sent:
            raise ConnectionError('Closed image stream')
        view = view[sent:]
        if progress:
            progress(sent)


def _read(sock, size, cancelled=None):
    # Only bounded callers may use this helper.
    result = bytearray(size)
    view = memoryview(result)
    while view:
        check_cancelled(cancelled)
        count = sock.recv_into(view)
        if not count:
            raise ConnectionError('Truncated image stream')
        view = view[count:]
    return result


def send_header(sock, metadata):
    if not isinstance(metadata, dict):
        raise ProtocolError('Invalid image metadata')
    body = json.dumps(metadata, ensure_ascii=False, separators=(',', ':'), allow_nan=False).encode()
    if not 0 < len(body) <= MAX_METADATA:
        raise ProtocolError('Image metadata exceeds limit')
    _send(sock, _LENGTH.pack(len(body)) + body)


def receive_header(sock):
    size, = _LENGTH.unpack(_read(sock, _LENGTH.size))
    if not 0 < size <= MAX_METADATA:
        raise ProtocolError('Invalid image metadata length')
    try:
        metadata = json.loads(_read(sock, size))
    except (ValueError, UnicodeError, RecursionError) as error:
        raise ProtocolError('Invalid image metadata') from error
    if not isinstance(metadata, dict):
        raise ProtocolError('Invalid image metadata')
    return metadata


def send_file(sock, path, size, *, cancelled=None, chunk_bytes=CHUNK_BYTES, progress=None):
    validate_file(size)
    if not 0 < chunk_bytes <= 1024 * 1024:
        raise ValueError('Invalid transfer buffer size')
    remaining = size
    with open(path, 'rb') as source:
        while remaining:
            check_cancelled(cancelled)
            piece = source.read(min(chunk_bytes, remaining))
            if not piece:
                raise OSError('Image source truncated')
            _send(sock, piece, cancelled, progress)
            remaining -= len(piece)
        if source.read(1):
            raise OSError('Image source changed size')


def receive_file(sock, path, size, sha256, *, cancelled=None, chunk_bytes=CHUNK_BYTES, progress=None):
    validate_file(size, sha256)
    if not 0 < chunk_bytes <= 1024 * 1024:
        raise ValueError('Invalid transfer buffer size')
    remaining, digest = size, hashlib.sha256()
    with open(path, 'wb') as target:
        buffer = bytearray(chunk_bytes)
        while remaining:
            check_cancelled(cancelled)
            count = sock.recv_into(memoryview(buffer)[:min(chunk_bytes, remaining)])
            if not count:
                raise ConnectionError('Truncated image stream')
            piece = memoryview(buffer)[:count]
            target.write(piece)
            digest.update(piece)
            remaining -= count
            if progress:
                progress(count)
        if digest.hexdigest() != sha256:
            raise ProtocolError('Image checksum mismatch')
        target.flush()
        os.fsync(target.fileno())
