"""Bound subprocess output in memory; terminate on overflow or wall deadline."""
import os
import selectors
import signal
import subprocess
import time


class CaptureLimitExceeded(RuntimeError):
    pass


def run(cmd, *, timeout, limit=1024 * 1024, **kwargs):
    p = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                         start_new_session=True, **kwargs)
    sel = selectors.DefaultSelector()
    buffers = {p.stdout: bytearray(), p.stderr: bytearray()}
    try:
        for stream in buffers:
            os.set_blocking(stream.fileno(), False)
            sel.register(stream, selectors.EVENT_READ)
        deadline = time.monotonic() + timeout
        while sel.get_map():
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise subprocess.TimeoutExpired(cmd, timeout)
            for key, _ in sel.select(remaining):
                chunk = os.read(key.fd, 65536)
                if not chunk:
                    sel.unregister(key.fileobj)
                else:
                    buf = buffers[key.fileobj]
                    if len(buf) + len(chunk) > limit:
                        raise CaptureLimitExceeded('subprocess output exceeded limit')
                    buf.extend(chunk)
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise subprocess.TimeoutExpired(cmd, timeout)
        p.wait(timeout=remaining)
        return subprocess.CompletedProcess(cmd, p.returncode,
            bytes(buffers[p.stdout]).decode('utf-8', 'replace'),
            bytes(buffers[p.stderr]).decode('utf-8', 'replace'))
    finally:
        # Also terminate children retaining pipes, including after the leader exits.
        try:
            os.killpg(p.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        p.wait()
        sel.close()
        p.stdout.close(); p.stderr.close()
