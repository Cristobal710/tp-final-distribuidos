from common.protocol import external, internal, q2


class OversizedResult(Exception):
    pass


def result_chunks(client_id, gateway_id, job_id, name, url, data, max_bytes):
    q2.job_parts(job_id)
    if not isinstance(data, bytes) or not data:
        raise ValueError("La descarga debe devolver bytes completos")
    prefix = external.serialize(dict(type=internal.MsgType.RESULTS, client_id=client_id,
                                     gateway_id=gateway_id, query=2, msg_id=job_id + ":q2",
                                     outcome="success"))[:-1] + b',"rows":[['
    row_prefix = external.serialize(name) + b"," + external.serialize(url) + b",["
    suffix = b"]]]}"
    internal_size = len(prefix) + len(row_prefix) + len(suffix)
    external_size = len(b'{"query":2,"rows":[[') + len(row_prefix) + len(suffix)

    def check():
        if internal_size > max_bytes or external_size > external.MAX_VALUE_SIZE:
            raise OversizedResult("Resultado Q2 demasiado grande")

    check()
    yield prefix + row_prefix
    for offset in range(0, len(data), 16384):
        chunk = b",".join(str(byte).encode("ascii") for byte in data[offset:offset + 16384])
        if offset:
            chunk = b"," + chunk
        internal_size += len(chunk)
        external_size += len(chunk)
        check()
        yield chunk
    yield suffix
