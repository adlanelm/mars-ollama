"""CPU-only proof that bwrap passes a controlled socket on standard input.

This is not an agent sandbox or authorization to use a model.
"""
import shutil
import socket
import subprocess
import unittest
import threading
from pathlib import Path

from transport import relay


@unittest.skipUnless(shutil.which('bwrap'), 'bubblewrap unavailable')
class BubblewrapSocketTest(unittest.TestCase):
    def test_socket_on_stdin_in_unshared_network(self):
        parent, child = socket.socketpair()
        mounts = []
        for path in ('/usr', '/lib', '/lib64'):
            if Path(path).exists():
                mounts += ['--ro-bind', path, path]
        code = ("import socket; s=socket.socket(fileno=0); "
                "data=s.recv(16); s.sendall(data.upper()); s.close()")
        try:
            with subprocess.Popen(['bwrap', '--unshare-net', '--die-with-parent',
                                   *mounts, '--proc', '/proc', '--dev', '/dev',
                                   '/usr/bin/python3', '-c', code],
                                  stdin=child, stdout=subprocess.PIPE,
                                  stderr=subprocess.PIPE) as proc:
                child.close()
                parent.settimeout(5)
                parent.sendall(b'mock')
                self.assertEqual(parent.recv(16), b'MOCK')
                out, err = proc.communicate(timeout=5)
                self.assertEqual(proc.returncode, 0, (out, err))
        finally:
            parent.close()
            child.close()

    def test_namespace_relay_to_mock_http(self):
        parent, child = socket.socketpair()
        mounts = []
        for path in ('/usr', '/lib', '/lib64'):
            if Path(path).exists():
                mounts += ['--ro-bind', path, path]
        transport = str(Path(__file__).with_name('transport.py').resolve())
        code = '''import socket, threading, time, sys
sys.path.insert(0, '/sandbox')
from transport import relay
listener = socket.socket(); listener.bind(('127.0.0.1', 0)); listener.listen(1)
port = listener.getsockname()[1]
def serve():
    peer, _ = listener.accept()
    with peer, socket.socket(fileno=0) as channel: relay(channel, peer, deadline=5)
t = threading.Thread(target=serve); t.start()
with socket.create_connection(('127.0.0.1', port), timeout=3) as c:
    c.sendall(b'GET /mock HTTP/1.0\\r\\n\\r\\n'); c.shutdown(socket.SHUT_WR)
    response = b''
    while True:
        part = c.recv(4096)
        if not part: break
        response += part
    assert response == b'HTTP/1.0 200 OK\\r\\nContent-Length: 2\\r\\n\\r\\nOK', response
t.join(5); assert not t.is_alive()
'''
        errors = []
        # Host endpoint is a private socketpair, not a listening host socket.
        host, upstream = socket.socketpair()
        def forward():
            try:
                with host: relay(parent, host, deadline=5)
            except Exception as exc:
                errors.append(exc)
        def respond():
            try:
                with upstream:
                    request = b''
                    while True:
                        part = upstream.recv(4096)
                        if not part: break
                        request += part
                    if request != b'GET /mock HTTP/1.0\r\n\r\n':
                        raise AssertionError(request)
                    upstream.sendall(b'HTTP/1.0 200 OK\r\nContent-Length: 2\r\n\r\nOK')
            except Exception as exc:
                errors.append(exc)
        threads = [threading.Thread(target=forward), threading.Thread(target=respond)]
        try:
            for thread in threads: thread.start()
            with subprocess.Popen(['bwrap', '--unshare-net', '--die-with-parent',
                                   *mounts, '--proc', '/proc', '--dev', '/dev',
                                   '--dir', '/sandbox', '--ro-bind', transport,
                                   '/sandbox/transport.py', '/usr/bin/python3', '-c', code],
                                  stdin=child, stdout=subprocess.PIPE,
                                  stderr=subprocess.PIPE) as proc:
                child.close()
                out, err = proc.communicate(timeout=10)
                self.assertEqual(proc.returncode, 0, (out, err))
            for thread in threads: thread.join(6)
            self.assertFalse(any(thread.is_alive() for thread in threads))
            self.assertEqual(errors, [])
        finally:
            parent.close(); child.close(); host.close(); upstream.close()
