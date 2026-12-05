import socket
import threading
import time
import unittest
from http.server import HTTPServer
import bridge


class DeadlineTests(unittest.TestCase):
    def test_slow_header_does_not_hold_single_server(self):
        old = bridge.REQUEST_DEADLINE
        bridge.REQUEST_DEADLINE = .25
        server = HTTPServer(('127.0.0.1', 0), bridge.Handler)
        server.token = 'a' * 32
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            slow = socket.create_connection(server.server_address, timeout=2)
            slow.sendall(b'POST / HTTP/1.1\r\nX: ')
            time.sleep(.5)
            client = socket.create_connection(server.server_address, timeout=2)
            client.sendall(b'GET / HTTP/1.1\r\nHost: localhost\r\n\r\n')
            self.assertIn(b'501', client.recv(1024))
            client.close()
            slow.close()
        finally:
            server.shutdown(); server.server_close(); thread.join()
            bridge.REQUEST_DEADLINE = old

if __name__ == '__main__': unittest.main()
