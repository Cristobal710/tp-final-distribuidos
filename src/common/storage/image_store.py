"""Immutable raw image files, committed before any recovery-log reference."""

import errno
import hashlib
import os
from pathlib import Path
import shutil
import tempfile

from common.protocol.image_stream import CHUNK_BYTES, validate_file


def require_space(directory, additional_bytes=0, reserve_bytes=None):
    """Admission watermark, not a reservation or a maximum image size."""
    if reserve_bytes is None:
        reserve_bytes = int(os.environ.get('IMAGE_DISK_RESERVE_BYTES', '67108864'))
    if any(type(value) is not int or value < 0 for value in (additional_bytes, reserve_bytes)):
        raise ValueError('Invalid image storage reserve')
    free = shutil.disk_usage(directory).free
    if free < additional_bytes + reserve_bytes:
        raise OSError(errno.ENOSPC,
                      f'Image storage needs {additional_bytes} bytes plus {reserve_bytes} reserve; {free} free',
                      str(directory))
    return free


def sync_directory(path):
    descriptor = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def file_digest(path, progress=None):
    digest, size = hashlib.sha256(), 0
    with open(path, 'rb') as source:
        while piece := source.read(CHUNK_BYTES):
            digest.update(piece)
            size += len(piece)
            if progress:
                progress(len(piece))
    return size, digest.hexdigest()


class ImageStore:
    def __init__(self, directory):
        self.directory = Path(directory)
        missing, current = [], self.directory
        while not current.exists():
            missing.append(current)
            current = current.parent
        for current in reversed(missing):
            current.mkdir(exist_ok=True)
            sync_directory(current.parent)
        self._tmp = self.directory / 'tmp'
        self._blobs = self.directory / 'blobs'
        self._tmp.mkdir(exist_ok=True)
        self._blobs.mkdir(exist_ok=True)
        sync_directory(self.directory)

    def check_space(self, additional_bytes=0):
        return require_space(self.directory, additional_bytes)

    def new_temp(self):
        self.check_space()
        fd, path = tempfile.mkstemp(suffix='.part', dir=self._tmp)
        os.close(fd)
        return Path(path)

    def path(self, reference):
        relative = Path(reference['path'])
        if relative.is_absolute() or len(relative.parts) != 2 or relative.parts[0] != 'blobs':
            raise ValueError('Invalid image file reference')
        validate_file(reference['size'], reference['sha256'])
        if relative.name != reference['sha256'] + '.bin':
            raise ValueError('Image filename does not match digest')
        return self.directory / relative

    def commit(self, temporary, expected_size=None, expected_digest=None, progress=None):
        temporary = Path(temporary)
        if temporary.parent.resolve() != self._tmp.resolve():
            raise ValueError('Image temporary is outside this store')
        size, digest = file_digest(temporary, progress)
        validate_file(size, digest)
        if expected_size is not None and size != expected_size:
            raise ValueError('Image size mismatch')
        if expected_digest is not None and digest != expected_digest:
            raise ValueError('Image checksum mismatch')
        reference = dict(path=f'blobs/{digest}.bin', size=size, sha256=digest)
        with temporary.open('rb') as source:
            os.fsync(source.fileno())
        destination = self.path(reference)
        if destination.exists():
            self.validate(reference, progress=progress)
            temporary.unlink()
        else:
            os.replace(temporary, destination)
        sync_directory(self._blobs)
        sync_directory(self._tmp)
        return reference

    def validate(self, reference, progress=None):
        size, digest = file_digest(self.path(reference), progress)
        if (size, digest) != (reference['size'], reference['sha256']):
            raise ValueError('Corrupt image file')
        return reference

    def delete(self, reference):
        self.path(reference).unlink(missing_ok=True)
        sync_directory(self._blobs)

    def write_chunks(self, chunks):
        temporary = self.new_temp()
        try:
            with temporary.open('wb') as target:
                for chunk in chunks:
                    self.check_space(len(chunk))
                    target.write(chunk)
                target.flush()
                os.fsync(target.fileno())
            return self.commit(temporary)
        finally:
            temporary.unlink(missing_ok=True)

    def reconcile(self, references):
        retained = {str(self.path(reference)) for reference in references}
        for temporary in self._tmp.iterdir():
            if temporary.is_file():
                temporary.unlink()
        for blob in self._blobs.iterdir():
            if blob.is_file() and str(blob) not in retained:
                blob.unlink()
        sync_directory(self._tmp)
        sync_directory(self._blobs)
