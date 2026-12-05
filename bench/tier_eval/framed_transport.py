#!/usr/bin/env python3
"""Experimental sequential, bounded HTTP-over-stdio bridge; CPU mock only."""
import socket, struct, sys, time

LIMIT = 5 * 1024 * 1024
REQUEST_SECONDS = 35
SESSION_SECONDS = 120

def remaining(sock, deadline):
    duration = deadline - time.monotonic()
    if duration <= 0: raise TimeoutError('absolute deadline exceeded')
    sock.settimeout(duration)

def exact(s, n, deadline):
    out = bytearray()
    while len(out) < n:
        remaining(s, deadline)
        part = s.recv(n - len(out))
        if not part: raise EOFError('truncated frame')
        out.extend(part)
    return bytes(out)

def receive(s, deadline):
    n = struct.unpack('!I', exact(s, 4, deadline))[0]
    if n > LIMIT: raise ValueError('frame too large')
    return exact(s, n, deadline)

def send(s, data, deadline):
    if len(data) > LIMIT: raise ValueError('frame too large')
    remaining(s, deadline)
    s.sendall(struct.pack('!I', len(data)) + data)

def host(channel, port):
    session = time.monotonic() + SESSION_SECONDS
    while True:
        deadline = min(session, time.monotonic() + REQUEST_SECONDS)
        try: request = receive(channel, deadline)
        except EOFError: return
        with socket.create_connection(('127.0.0.1', port), timeout=max(.001, deadline - time.monotonic())) as peer:
            remaining(peer, deadline)
            peer.sendall(request)
            result = bytearray()
            while True:
                remaining(peer, deadline)
                data = peer.recv(min(65536, LIMIT + 1 - len(result)))
                if not data: break
                result.extend(data)
                if len(result) > LIMIT: raise ValueError('response too large')
            send(channel, result, deadline)

def guest(channel, port):
    session = time.monotonic() + SESSION_SECONDS
    with socket.socket() as listener:
        listener.bind(('127.0.0.1', port)); listener.listen(1)
        while True:
            remaining(listener, session)
            peer, _ = listener.accept()
            deadline = min(session, time.monotonic() + REQUEST_SECONDS)
            with peer:
                data = bytearray()
                while b'\r\n\r\n' not in data:
                    remaining(peer, deadline)
                    part = peer.recv(1)
                    if not part: raise EOFError('headers')
                    data.extend(part)
                    if len(data) > 16384: raise ValueError('headers too large')
                headers = bytes(data).split(b'\r\n')
                lengths = [x.split(b':',1)[1].strip() for x in headers[1:] if x.lower().startswith(b'content-length:')]
                if len(lengths) != 1 or any(x.lower().startswith(b'transfer-encoding:') for x in headers): raise ValueError('invalid length')
                n = int(lengths[0])
                if n < 0 or n + len(data) > LIMIT: raise ValueError('body too large')
                data.extend(exact(peer, n, deadline)); send(channel, data, deadline)
                response = receive(channel, deadline)
                remaining(peer, deadline)
                peer.sendall(response)

if __name__ == '__main__':
    sock = socket.socket(fileno=0)
    (host if sys.argv[1] == 'host' else guest)(sock, int(sys.argv[2]))
