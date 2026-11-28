"""Small typed cache RPC envelopes; mutation identity is independent of attempts."""

import hashlib
import json
import uuid

from .external import ProtocolError
from .image_stream import MAX_METADATA, validate_file
from . import q2


def fingerprint(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(',', ':'),
                                     ensure_ascii=False, allow_nan=False).encode()).hexdigest()


def request(method, resource, client_id, job_id, requester_id, request_id=None, **fields):
    value = dict(version=2, type='Q2_CACHE_REQUEST', method=method, resource=resource,
                 client_id=client_id, job_id=job_id, requester_id=requester_id,
                 request_id=request_id or uuid.uuid4().hex, **fields)
    validate(value)
    return value


def reply(req, status, **fields):
    value = {key: req[key] for key in ('version', 'method', 'resource', 'client_id', 'job_id',
                                      'requester_id', 'request_id')}
    value.update(type='Q2_CACHE_REPLY', status=status, **fields)
    return value


def validate(value):
    if not isinstance(value, dict) or value.get('version') != 2:
        raise ProtocolError('Invalid cache version')
    if value.get('type') not in ('Q2_CACHE_REQUEST', 'Q2_CACHE_REPLY'):
        raise ProtocolError('Invalid cache message type')
    if value.get('method') not in ('GET', 'SET') or value.get('resource') not in ('IMAGE', 'JOB'):
        raise ProtocolError('Invalid cache operation')
    for key in ('client_id', 'job_id', 'request_id'):
        if not isinstance(value.get(key), str) or not 0 < len(value[key]) <= 256:
            raise ProtocolError('Invalid cache identity')
    q2.job_parts(value['job_id'])
    q2.count(value.get('requester_id'))
    if value['type'] == 'Q2_CACHE_REPLY':
        if value.get('status') not in ('JOB', 'HIT', 'MISS', 'SET_OK', 'ERROR', 'BUSY'):
            raise ProtocolError('Invalid cache reply status')
        return value
    if value['resource'] == 'IMAGE':
        url = value.get('image_url')
        if not isinstance(url, str) or not 0 < len(url) <= 16384:
            raise ProtocolError('Invalid cache URL')
        if value['method'] == 'SET':
            validate_file(value.get('size'), value.get('sha256'))
        elif 'sha256' in value:
            validate_file(1, value['sha256'])
    elif value['method'] == 'SET':
        if value.get('action') not in ('REGISTER', 'PUBLISHED_TO_GATEWAY_QUEUE'):
            raise ProtocolError('Invalid job transition')
        if value['action'] == 'REGISTER':
            job = value.get('job')
            if not isinstance(job, dict) or set(job) != {'name', 'article_url', 'image_url'}:
                raise ProtocolError('Invalid job description')
            if any(x is not None and (not isinstance(x, str) or len(x) > 16384) for x in job.values()):
                raise ProtocolError('Invalid job fields')
        else:
            evidence = value.get('evidence')
            if not isinstance(evidence, dict) or evidence.get('outcome') not in ('success', 'skip'):
                raise ProtocolError('Invalid publication evidence')
            validate_file(1, evidence.get('fingerprint'))
    return value


def operation_id(req):
    identity = [req['client_id'], req['job_id'], req['resource'], req.get('action', req['method'])]
    if req['resource'] == 'IMAGE':
        identity.append(req.get('sha256'))
    return fingerprint(identity)


def encode(value):
    validate(value)
    body = json.dumps(value, ensure_ascii=False, separators=(',', ':'), allow_nan=False).encode()
    if len(body) > MAX_METADATA:
        raise ProtocolError('Cache metadata exceeds limit')
    return body


def decode(body):
    if len(body) > MAX_METADATA:
        raise ProtocolError('Cache metadata exceeds limit')
    try:
        return validate(json.loads(body))
    except (ValueError, UnicodeError, RecursionError) as error:
        raise ProtocolError('Invalid cache JSON') from error
