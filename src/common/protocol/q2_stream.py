"""Q2 v2: bounded binary result frames and immutable publication evidence."""

import json
import struct

from . import q2
from .cache_protocol import fingerprint
from .external import ProtocolError
from .image_stream import CHUNK_BYTES, MAX_METADATA, validate_file

MAGIC = b'Q2S2'
_LENGTH = struct.Struct('>I')
MAX_CHUNK_BYTES = 1024 * 1024
KINDS = {'BEGIN', 'CHUNK', 'END', 'SKIP'}


def make_descriptor(client_id, gateway_id, job_id, owner_id, name, article_url, *, size=None,
                    sha256=None, chunk_bytes=CHUNK_BYTES, outcome='success', reason=None):
    value = dict(version=2, query=2, client_id=client_id, gateway_id=gateway_id, job_id=job_id,
                 result_id=job_id + ':q2', owner_id=owner_id, name=name, article_url=article_url,
                 outcome=outcome)
    if outcome == 'success':
        validate_file(size, sha256)
        if type(chunk_bytes) is not int or not 0 < chunk_bytes <= MAX_CHUNK_BYTES:
            raise ProtocolError('Invalid image chunk size')
        value.update(size=size, sha256=sha256, chunk_bytes=chunk_bytes,
                     chunk_count=(size + chunk_bytes - 1) // chunk_bytes)
    else:
        value['reason'] = reason
    value['fingerprint'] = fingerprint(value)
    return validate_descriptor(value)


def validate_descriptor(value):
    if not isinstance(value, dict) or value.get('version') != 2 or value.get('query') != 2:
        raise ProtocolError('Invalid Q2 stream version')
    q2.envelope(value)
    if len(value['client_id']) > 256:
        raise ProtocolError('Invalid client identity length')
    q2.job_parts(value.get('job_id'))
    if value.get('result_id') != value['job_id'] + ':q2':
        raise ProtocolError('Invalid result identity')
    q2.count(value.get('owner_id'))
    for key in ('name', 'article_url'):
        field = value.get(key)
        if field is not None and (not isinstance(field, str) or len(field) > 16384):
            raise ProtocolError('Invalid Q2 row metadata')
    if value.get('outcome') == 'success':
        validate_file(value.get('size'), value.get('sha256'))
        chunk = value.get('chunk_bytes')
        if type(chunk) is not int or not 0 < chunk <= MAX_CHUNK_BYTES:
            raise ProtocolError('Invalid Q2 chunk size')
        if type(value.get('chunk_count')) is not int or value['chunk_count'] != (value['size'] + chunk - 1) // chunk:
            raise ProtocolError('Invalid Q2 chunk count')
    elif value.get('outcome') == 'skip':
        reason = value.get('reason')
        if not isinstance(reason, str) or not 0 < len(reason) <= 256:
            raise ProtocolError('Invalid SKIP reason')
    else:
        raise ProtocolError('Invalid Q2 outcome')
    try:
        expected = fingerprint({key: entry for key, entry in value.items() if key != 'fingerprint'})
    except (ValueError, TypeError, RecursionError) as error:
        raise ProtocolError('Invalid Q2 descriptor values') from error
    if value.get('fingerprint') != expected:
        raise ProtocolError('Conflicting Q2 descriptor fingerprint')
    return value


def publication_evidence(descriptor):
    validate_descriptor(descriptor)
    return {key: descriptor[key] for key in ('outcome', 'fingerprint', 'size', 'sha256') if key in descriptor}


def is_frame(body):
    return body.startswith(MAGIC)


def _validate_frame(kind, descriptor, payload, index):
    validate_descriptor(descriptor)
    if not isinstance(kind, str) or kind not in KINDS or (kind == 'SKIP') != (descriptor['outcome'] == 'skip'):
        raise ProtocolError('Invalid Q2 stream kind')
    if kind == 'CHUNK':
        if type(index) is not int or not 0 <= index < descriptor['chunk_count']:
            raise ProtocolError('Invalid Q2 chunk index')
        size = min(descriptor['chunk_bytes'], descriptor['size'] - index * descriptor['chunk_bytes'])
        if len(payload) != size:
            raise ProtocolError('Invalid Q2 chunk body length')
    elif payload or index is not None:
        raise ProtocolError('Metadata frame contains image bytes/index')


def encode_frame(kind, descriptor, data=b'', index=None):
    _validate_frame(kind, descriptor, data, index)
    metadata = json.dumps(dict(kind=kind, descriptor=descriptor, index=index),
                          sort_keys=True, ensure_ascii=False, separators=(',', ':'), allow_nan=False).encode()
    if len(metadata) > MAX_METADATA:
        raise ProtocolError('Q2 metadata exceeds limit')
    return MAGIC + _LENGTH.pack(len(metadata)) + metadata + data


def decode_frame(body):
    if not is_frame(body) or len(body) < 8 or len(body) > 8 + MAX_METADATA + MAX_CHUNK_BYTES:
        raise ProtocolError('Invalid Q2 binary envelope')
    length, = _LENGTH.unpack(body[4:8])
    if not 0 < length <= MAX_METADATA or 8 + length > len(body):
        raise ProtocolError('Invalid Q2 metadata length')
    try:
        metadata = json.loads(body[8:8 + length])
    except (ValueError, UnicodeError, RecursionError) as error:
        raise ProtocolError('Invalid Q2 frame JSON') from error
    if not isinstance(metadata, dict):
        raise ProtocolError('Invalid Q2 frame metadata')
    kind, descriptor, index = metadata.get('kind'), metadata.get('descriptor'), metadata.get('index')
    payload = body[8 + length:]
    _validate_frame(kind, descriptor, payload, index)
    return kind, descriptor, payload, index
