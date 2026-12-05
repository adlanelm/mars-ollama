import socket
import threading
import unittest
import transport


class TransportTests(unittest.TestCase):
    def run_relay(self, limit=1024, deadline=1):
        a, b = socket.socketpair()
        c, d = socket.socketpair()
        errors = []
        def worker():
            try:
                transport.relay(b, c, limit, deadline)
            except (ValueError, TimeoutError, OSError) as exc:
                errors.append(exc)
            finally:
                b.close(); c.close()
        t = threading.Thread(target=worker)
        t.start()
        self.addCleanup(a.close); self.addCleanup(d.close)
        return a, d, t, errors

    def test_bidirectional_and_half_close(self):
        a, d, t, errors = self.run_relay()
        a.sendall(b'request'); a.shutdown(socket.SHUT_WR)
        self.assertEqual(d.recv(7), b'request')
        self.assertEqual(d.recv(1), b'')
        d.sendall(b'response'); d.shutdown(socket.SHUT_WR)
        self.assertEqual(a.recv(8), b'response')
        t.join(2); self.assertFalse(t.is_alive()); self.assertFalse(errors)

    def test_oversize_fails_closed(self):
        a, d, t, errors = self.run_relay(limit=4)
        a.sendall(b'12345')
        t.join(2); self.assertFalse(t.is_alive())
        self.assertIsInstance(errors[0], ValueError)
        self.assertEqual(d.recv(1), b'')

    def test_idle_deadline(self):
        a, d, t, errors = self.run_relay(deadline=.05)
        t.join(2); self.assertFalse(t.is_alive())
        self.assertIsInstance(errors[0], TimeoutError)


if __name__ == '__main__': unittest.main()
