"""CPU-only adversarial bounds for the experimental framed transport."""
import socket
import struct
import threading
import time
import unittest
from unittest.mock import patch

import framed_transport as ft


class FramedLimits(unittest.TestCase):
    def test_slow_trickle_has_absolute_deadline(self):
        a, b = socket.socketpair()
        stop = threading.Event()
        def trickle():
            while not stop.wait(.02):
                try:
                    a.sendall(b'x')
                except OSError:
                    break
        t = threading.Thread(target=trickle)
        t.start()
        try:
            started = time.monotonic()
            with self.assertRaises((TimeoutError, socket.timeout)):
                ft.exact(b, 1000, started + .12)
            self.assertLess(time.monotonic() - started, .8)
        finally:
            stop.set(); t.join(); a.close(); b.close()

    def test_oversize_frame_rejected_before_body(self):
        a, b = socket.socketpair()
        try:
            a.sendall(struct.pack('!I', ft.LIMIT + 1))
            with self.assertRaises(ValueError):
                ft.receive(b, time.monotonic() + 1)
        finally:
            a.close(); b.close()

    def test_truncated_frame_rejected(self):
        a, b = socket.socketpair()
        try:
            a.sendall(struct.pack('!I', 20) + b'x'); a.shutdown(socket.SHUT_WR)
            with self.assertRaises(EOFError):
                ft.receive(b, time.monotonic() + 1)
        finally:
            a.close(); b.close()

    def test_send_oversize_rejected(self):
        a, b = socket.socketpair()
        try:
            with patch.object(ft, 'LIMIT', 4):
                with self.assertRaises(ValueError):
                    ft.send(a, b'12345', time.monotonic() + 1)
        finally:
            a.close(); b.close()


if __name__ == '__main__':
    unittest.main()
