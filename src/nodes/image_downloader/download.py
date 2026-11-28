"""One bounded-memory HTTP attempt; the worker journals retries and backoff."""
import logging
import math
import sys
import threading
from http.client import HTTPException
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import Request, urlopen

CHUNK_BYTES = 64 * 1024
USER_AGENT = (
    "WikipediaQ2Bot/2.0 "
    "(https://github.com/Cristobal710/tp-final-distribuidos) "
    f"Python-urllib/{sys.version_info.major}.{sys.version_info.minor}"
)


class DownloadError(Exception):
    """A permanent origin/response error, eligible for SKIP."""
    retryable = False


class RetryableDownloadError(DownloadError):
    retryable = True


class DownloadCancelled(Exception):
    pass


def _check_cancelled(stop_event):
    if stop_event.is_set():
        raise DownloadCancelled()


def _request(image_url):
    try:
        if not isinstance(image_url, str) or not image_url.strip():
            raise ValueError("Falta la URL")
        parsed = urlsplit(image_url)
        if parsed.scheme not in ("http", "https") or not parsed.hostname:
            raise ValueError("Se necesita una URL HTTP o HTTPS")
        parsed.port
        return Request(image_url, headers={"User-Agent": USER_AGENT})
    except ValueError as error:
        raise DownloadError(f"URL de imagen invalida: {error}") from error


def _open(request, timeout):
    try:
        return urlopen(request, timeout=timeout)
    except HTTPError as error:
        status = error.code
        retry_after = error.headers.get("Retry-After") if error.headers else None
        error.close()
        if status == 429 or 500 <= status < 600:
            if retry_after is not None:
                logging.warning("HTTP %s Retry-After=%s; se conserva la politica fija Q2", status, retry_after)
            raise RetryableDownloadError(f"HTTP {status}") from error
        raise DownloadError(f"HTTP {status}") from error
    except (URLError, OSError, HTTPException) as error:
        raise RetryableDownloadError(str(error)) from error
    except ValueError as error:
        raise DownloadError(str(error)) from error


def _response_chunks(response, stop_event):
    if not response.headers.get_content_type().lower().startswith("image/"):
        raise DownloadError("La respuesta no es una imagen")
    declared = response.headers.get("Content-Length")
    try:
        declared = int(declared) if declared is not None else None
    except ValueError as error:
        raise DownloadError("Content-Length invalido") from error
    if declared is not None and declared < 0:
        raise DownloadError("Content-Length invalido")
    count = 0
    while True:
        _check_cancelled(stop_event)
        # A read-idle timeout bounds each network read, not the whole image.
        try:
            chunk = response.read1(CHUNK_BYTES)
        except (URLError, OSError, HTTPException) as error:
            raise RetryableDownloadError(str(error)) from error
        if not chunk:
            break
        count += len(chunk)
        if declared is not None and count > declared:
            raise RetryableDownloadError("Content-Length inconsistente")
        yield chunk
    if declared is not None and count != declared:
        raise RetryableDownloadError("Respuesta de imagen truncada")
    if count == 0:
        raise DownloadError("La imagen esta vacia")


def download_image(image_url, *, store, connect_timeout=10, read_idle_timeout=30,
                   stop_event=None, throttle=None):
    """Fetch once into ImageStore and return a durable file reference.

    Filesystem errors deliberately escape: a failed disk is not a failed
    Wikimedia attempt and must never manufacture an exhausted-download SKIP.
    """
    for value in (connect_timeout, read_idle_timeout):
        if not math.isfinite(value) or value <= 0:
            raise ValueError("El timeout tiene que ser finito y positivo")
    stop_event = stop_event if stop_event is not None else threading.Event()
    _check_cancelled(stop_event)
    request = _request(image_url)
    if throttle is not None and not throttle.wait(stop_event):
        raise DownloadCancelled()
    _check_cancelled(stop_event)
    with _open(request, connect_timeout) as response:
        # HTTPResponse owns this socket for urllib HTTP and HTTPS handlers.
        raw = getattr(getattr(response, "fp", None), "raw", None)
        sock = getattr(raw, "_sock", None)
        if sock is not None:
            sock.settimeout(read_idle_timeout)
        return store.write_chunks(_response_chunks(response, stop_event))
