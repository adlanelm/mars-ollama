#!/usr/bin/env python3
"""Experimental HTTP inference filter; CPU mock integration only.

Loopback listener only. Streaming responses are buffered with a byte cap, not
streamed incrementally. Not approved for production or agent benchmarks.
"""
import argparse
import hmac
import http.client
import json
import os
import socket
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

MAX_BODY = 256 * 1024
MAX_RESPONSE = 4 * 1024 * 1024
REQUEST_DEADLINE = 35


class Handler(BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'

    def setup(self):
        super().setup()
        self.upstream = None
        self.connection.settimeout(5)
        self.deadline = threading.Timer(REQUEST_DEADLINE, self.expire)
        self.deadline.daemon = True
        self.deadline.start()

    def expire(self):
        for sock in (self.connection, getattr(self.upstream, 'sock', None)):
            if sock is not None:
                try: sock.shutdown(socket.SHUT_RDWR)
                except OSError: pass

    def finish(self):
        try: super().finish()
        finally: self.deadline.cancel()

    def log_message(self, fmt, *args):
        pass  # requests and model output are untrusted; do not log them

    def reply(self, status, data):
        self.send_response(status)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(data)))
        self.send_header('Connection', 'close')
        self.end_headers()
        self.wfile.write(data)
        self.close_connection = True

    def do_POST(self):
        self.connection.settimeout(5)
        if self.path != '/v1/chat/completions':
            return self.reply(404, b'{}')
        auth = self.headers.get('Authorization', '')
        if not hmac.compare_digest(auth, 'Bearer ' + self.server.token):
            return self.reply(401, b'{}')
        if self.headers.get('Transfer-Encoding') or len(self.headers.get_all('Content-Length', [])) != 1:
            return self.reply(400, b'{}')
        try:
            n = int(self.headers['Content-Length'])
            if n < 1 or n > MAX_BODY: return self.reply(413, b'{}')
            body = self.rfile.read(n)
            if len(body) != n: return self.reply(400, b'{}')
            obj = json.loads(body)
            if not isinstance(obj, dict) or obj.get('model') != self.server.model or not isinstance(obj.get('stream', False), bool):
                return self.reply(400, b'{}')
        except (ValueError, UnicodeDecodeError, socket.timeout):
            return self.reply(400, b'{}')
        if hasattr(self.server, 'request_metadata'):
            self.server.request_metadata.append({k: obj.get(k) for k in ('max_tokens', 'max_completion_tokens', 'stream')})
        # The owned Qwen server needs its native template setting; Pi's
        # --thinking off alone does not set llama.cpp's enable_thinking flag.
        if getattr(self.server, 'disable_thinking', False):
            obj['chat_template_kwargs'] = {'enable_thinking': False}
            body = json.dumps(obj).encode('utf-8')
        conn = http.client.HTTPConnection('127.0.0.1', self.server.upstream_port, timeout=30)
        self.upstream = conn
        try:
            headers = {'Content-Type': 'application/json'}
            if self.server.upstream_token:
                headers['Authorization'] = 'Bearer ' + self.server.upstream_token
            conn.request('POST', '/v1/chat/completions', body=body, headers=headers)
            response = conn.getresponse()
            data = response.read(MAX_RESPONSE + 1)
            if len(data) > MAX_RESPONSE: return self.reply(502, b'{}')
            self.send_response(response.status)
            self.send_header('Content-Type', response.getheader('Content-Type', 'application/json'))
            self.send_header('Content-Length', str(len(data)))
            self.send_header('Connection', 'close')
            self.end_headers()
            self.wfile.write(data)
            self.close_connection = True
        except (OSError, http.client.HTTPException):
            try: self.reply(502, b'{}')
            except OSError: pass
        finally:
            conn.close()


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--port', type=int, required=True)
    p.add_argument('--upstream-port', type=int, required=True)
    p.add_argument('--model', required=True)
    a = p.parse_args()
    token = os.environ.get('TIER_BRIDGE_TOKEN', '')
    if len(token) < 32 or not token.isascii() or not token.isprintable():
        p.error('TIER_BRIDGE_TOKEN must be at least 32 printable ASCII characters')
    server = HTTPServer(('127.0.0.1', a.port), Handler)
    server.token, server.model = token, a.model
    server.upstream_port = a.upstream_port
    server.upstream_token = os.environ.get('TIER_UPSTREAM_TOKEN', '')
    server.serve_forever()

if __name__ == '__main__': main()
