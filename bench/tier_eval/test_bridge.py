import http.client
import json
import threading
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer
import bridge


class Upstream(BaseHTTPRequestHandler):
    seen = []
    def log_message(self, *args): pass
    def do_POST(self):
        data = self.rfile.read(int(self.headers['Content-Length']))
        self.seen.append((self.path, data, self.headers.get('Authorization')))
        self.send_response(200); self.send_header('Content-Length', '2'); self.end_headers(); self.wfile.write(b'{}')


class BridgeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.up = HTTPServer(('127.0.0.1', 0), Upstream)
        cls.proxy = HTTPServer(('127.0.0.1', 0), bridge.Handler)
        cls.proxy.token = 'a'*32; cls.proxy.model = 'allowed'
        cls.proxy.upstream_port = cls.up.server_port; cls.proxy.upstream_token = 'host-only'
        for server in (cls.up, cls.proxy): threading.Thread(target=server.serve_forever, daemon=True).start()
    @classmethod
    def tearDownClass(cls):
        for server in (cls.up, cls.proxy): server.shutdown(); server.server_close()
    def request(self, path='/v1/chat/completions', token='a'*32, obj=None, method='POST'):
        c = http.client.HTTPConnection('127.0.0.1', self.proxy.server_port, timeout=3)
        c.request(method, path, body=json.dumps(obj or {'model':'allowed'}), headers={'Authorization':'Bearer '+token})
        r = c.getresponse(); status = r.status; r.read(); c.close(); return status
    def test_allowed_and_rejected(self):
        Upstream.seen.clear()
        self.assertEqual(self.request(), 200)
        self.assertEqual(Upstream.seen[0][0], '/v1/chat/completions')
        self.assertEqual(Upstream.seen[0][2], 'Bearer host-only')
        self.assertEqual(self.request(path='/v1/models'), 404)
        self.assertEqual(self.request(token='wrong'), 401)
        self.assertEqual(self.request(obj={'model':'other'}), 400)
        self.assertEqual(self.request(obj={'model':'allowed', 'stream':True}), 200)
        self.assertEqual(self.request(obj={'model':'allowed', 'stream':'yes'}), 400)
        self.assertEqual(self.request(method='GET'), 501)
        self.assertEqual(len(Upstream.seen), 2)

if __name__ == '__main__': unittest.main()
