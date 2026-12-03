"""Cancellable flock acquisition; the parent always owns the lock descriptor."""
import fcntl
import os
import subprocess
import sys
import threading


def acquire_lock(descriptor, condition, cancelled=lambda: False, timeout=None):
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if cancelled():
            fcntl.flock(descriptor, fcntl.LOCK_UN)
            return False
        return True
    except BlockingIOError:
        pass

    process = subprocess.Popen(
        [sys.executable, __file__, str(descriptor.fileno()), str(os.getpid())],
        pass_fds=(descriptor.fileno(),), stdout=subprocess.PIPE)
    result = []

    def completed():
        grant = process.stdout.read()
        status = process.wait()
        with condition:
            result.append((grant, status))
            condition.notify_all()

    reader = threading.Thread(target=completed, name='cache-lock')
    accepted = False
    try:
        reader.start()
        with condition:
            condition.wait_for(lambda: bool(result) or cancelled(), timeout)
            if cancelled():
                return False
            if not result:
                raise TimeoutError('Cache lock acquisition timed out')
            if result[0] != (b'locked', 0):
                raise RuntimeError('Cache lock acquisition helper failed')
            accepted = True
            return True
    finally:
        # Reap before the caller closes its descriptor: acquisition can race
        # cancellation, and both processes share this open file description.
        if process.poll() is None:
            process.kill()
        process.wait()
        if reader.ident is not None:
            reader.join()
        process.stdout.close()
        if not accepted:
            fcntl.flock(descriptor, fcntl.LOCK_UN)


if __name__ == '__main__':
    import ctypes
    import signal

    # A stopped/killed cache must not leave a lock waiter behind. Check the
    # parent again after installing PDEATHSIG to cover death during startup.
    libc = ctypes.CDLL(None, use_errno=True)
    if libc.prctl(1, signal.SIGKILL, 0, 0, 0) != 0:
        raise OSError(ctypes.get_errno(), 'prctl(PR_SET_PDEATHSIG) failed')
    if os.getppid() != int(sys.argv[2]):
        raise SystemExit(1)
    fcntl.flock(int(sys.argv[1]), fcntl.LOCK_EX)
    os.write(1, b'locked')
