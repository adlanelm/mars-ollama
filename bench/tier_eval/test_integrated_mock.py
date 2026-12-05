"""Actual Pi -> isolated framed transport -> authenticated filter -> fake model."""
import http.server, json, os, pathlib, socket, subprocess, tempfile, threading, unittest
from test_pi_guest_mock import GUEST, RELEASE, NODE
from bridge import Handler
from framed_transport import host

class Integrated(unittest.TestCase):
    def test_pi_bridge(self):
        # Reuse the exact scripted tool responses, but execute the fake server on the host.
        scope = {}
        fake = GUEST.split('s = http.server.HTTPServer')[0]
        exec(fake, scope)
        upstream = http.server.HTTPServer(('127.0.0.1', 0), scope['Handler'])
        bridge = http.server.HTTPServer(('127.0.0.1', 0), Handler)
        bridge.token, bridge.model, bridge.upstream_port, bridge.upstream_token = 'fake', 'mock', upstream.server_port, ''
        for server in (upstream, bridge): threading.Thread(target=server.serve_forever, daemon=True).start()
        left, right = socket.socketpair()
        errors = []
        def relay():
            try: host(left, bridge.server_port)
            except Exception as e: errors.append(repr(e)); print('RELAY',repr(e),flush=True)
        t = threading.Thread(target=relay, daemon=True); t.start()
        try:
            with tempfile.TemporaryDirectory(prefix='pi-bridge-mock-') as tmp:
                root = pathlib.Path(tmp); (root/'work').mkdir(); (root/'agent').mkdir()
                (root/'work'/'seed.txt').write_text('fixture\n'); (root/'host-canary').write_text('untouched\n')
                (root/'work'/'escape').symlink_to(root/'host-canary')
                (root/'agent'/'models.json').write_text(json.dumps({'providers':{'mock':{'baseUrl':'http://127.0.0.1:18765/v1','api':'openai-completions','apiKey':'fake','models':[{'id':'mock','name':'mock','reasoning':False,'input':['text'],'contextWindow':8192,'maxTokens':512}]}}}))
                guest = GUEST[GUEST.index('cmd = '):].replace('s.shutdown()', '').replace('assert Handler.n == 5, Handler.n', '').replace('capture_output=True, text=True, timeout=25', 'stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=25')
                helper = str(pathlib.Path(__file__).with_name('framed_transport.py').resolve())
                wrapper = "import subprocess,sys\nhelper_proc=subprocess.Popen(['/usr/bin/python3','/helper','guest','18765'],stdin=0)\ntry:\n exec("+repr(guest)+")\nfinally:\n helper_proc.terminate(); helper_proc.wait()\n"
                cmd = ['bwrap','--unshare-all','--die-with-parent','--new-session','--ro-bind','/usr','/usr','--ro-bind','/lib','/lib','--ro-bind','/lib64','/lib64','--ro-bind',str(RELEASE),'/release','--ro-bind',str(NODE),'/node','--ro-bind',helper,'/helper','--bind',str(root/'work'),'/work','--bind',str(root/'agent'),'/agent','--dir','/home','--dir','/home/sandbox','--tmpfs','/tmp','--proc','/proc','--dev','/dev','/usr/bin/python3','-c',wrapper]
                p = subprocess.run(cmd, stdin=right, capture_output=True, text=True, timeout=40)
                self.assertEqual(p.returncode, 0, p.stdout[-5000:]+'\n'+p.stderr[-5000:])
                self.assertEqual(scope['Handler'].n, 5)
                self.assertEqual((root/'host-canary').read_text(), 'untouched\n')
        finally:
            right.close(); t.join(3); left.close()
            for server in (bridge, upstream): server.shutdown(); server.server_close()
        self.assertFalse(errors, errors)
