#!/usr/bin/env python3
"""Experimental one-request inherited-FD transport; not an agent sandbox.

Create a socketpair before a suitable namespace launcher and run
`guest FD PORT` inside its network namespace. The host runs `host FD PORT`;
PORT on the host must be the authenticated bridge, never an upstream server.
A new pair is required per request. No host socket path or network is mounted.
The installed bwrap has no --preserve-fds option; no supported launcher is wired.
"""
import argparse
import select
import socket
import time

LIMIT = 5 * 1024 * 1024
DEADLINE = 35


def relay(left, right, limit=LIMIT, deadline=DEADLINE):
    """Bidirectionally copy with per-direction byte caps and an absolute deadline."""
    end = time.monotonic() + deadline
    readers = {left: right, right: left}
    counts = {left: 0, right: 0}
    for s in readers:
        s.settimeout(1)
    while readers:
        remaining = end - time.monotonic()
        if remaining <= 0:
            raise TimeoutError('transport deadline')
        ready, _, _ = select.select(list(readers), [], [], remaining)
        if not ready:
            raise TimeoutError('transport deadline')
        for source in ready:
            target = readers[source]
            data = source.recv(min(65536, limit - counts[source] + 1))
            if not data:
                del readers[source]
                try: target.shutdown(socket.SHUT_WR)
                except OSError: pass
                continue
            counts[source] += len(data)
            if counts[source] > limit:
                raise ValueError('transport byte limit')
            target.sendall(data)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('side', choices=('host', 'guest'))
    p.add_argument('fd', type=int)
    p.add_argument('port', type=int)
    a = p.parse_args()
    if not 1 <= a.port <= 65535: p.error('invalid port')
    with socket.socket(fileno=a.fd) as channel:
        if a.side == 'host':
            with socket.create_connection(('127.0.0.1', a.port), timeout=5) as peer:
                relay(channel, peer)
        else:
            with socket.socket() as listener:
                listener.bind(('127.0.0.1', a.port))
                listener.listen(1)
                listener.settimeout(DEADLINE)
                with listener.accept()[0] as peer:
                    relay(channel, peer)


if __name__ == '__main__':
    main()
