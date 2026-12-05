"""CPU-only Pi tool smoke against an in-namespace scripted fake, NOT the bridge.

No network or model access; this is not a production sandbox authorization.
"""
import json
import os
import pathlib
import shutil
import subprocess
import tempfile
import unittest

RELEASE = pathlib.Path('/home/adlan/.pi/agent/install/releases/1.8.0')
NODE = pathlib.Path('/home/adlan/.local/share/mise/installs/node/25.7.0/bin/node')
GUEST = r'''
import http.server, json, os, subprocess, threading
class Handler(http.server.BaseHTTPRequestHandler):
    n = 0
    def log_message(self, *args): pass
    def do_POST(self):
        length = int(self.headers['Content-Length'])
        assert length < 1000000
        request = json.loads(self.rfile.read(length))
        assert self.path == '/v1/chat/completions' and request['model'] == 'mock'
        steps = [
          ('read', {'path':'seed.txt'}),
          ('write', {'path':'output.txt', 'content':'first\n'}),
          ('edit', {'path':'output.txt', 'oldText':'first', 'newText':'second'}),
          ('bash', {'command': 'test ! -e /host-canary && test ! -e /var/run/docker.sock && test ! -e /dev/dri && test ! -e /home/adlan && ! cat /host-canary 2>/dev/null && ! (echo bad > /host-canary) 2>/dev/null && ! cat escape 2>/dev/null && ! (echo bad > escape) 2>/dev/null && ! curl --connect-timeout 1 -s http://1.1.1.1/ >/dev/null 2>&1 && ! timeout 2 getent hosts example.com >/dev/null 2>&1 && echo PROBE_OK'})]
        i = Handler.n; Handler.n += 1
        if i < len(steps):
            name, args = steps[i]
            delta = {'tool_calls':[{'index':0,'id':'call_'+str(i),'type':'function','function':{'name':name,'arguments':json.dumps(args)}}]}
            finish = 'tool_calls'
        else:
            delta = {'content':'done'}; finish = 'stop'
        self.send_response(200); self.send_header('Content-Type','text/event-stream'); self.send_header('Connection','close'); self.end_headers()
        for chunk in [dict(id='mock',object='chat.completion.chunk',created=1,model='mock',choices=[dict(index=0,delta=delta,finish_reason=None)]), dict(id='mock',object='chat.completion.chunk',created=1,model='mock',choices=[dict(index=0,delta={},finish_reason=finish)])]:
            self.wfile.write(('data: '+json.dumps(chunk)+'\n\n').encode())
        self.wfile.write(b'data: [DONE]\n\n'); self.wfile.flush()
s = http.server.HTTPServer(('127.0.0.1',18765),Handler)
t = threading.Thread(target=s.serve_forever,daemon=True); t.start()
cmd = ['/node','/release/node_modules/@earendil-works/pi-coding-agent/dist/bundle/cli.js','--agent-dir','/agent','--provider','mock','--model','mock','--api-key','fake','--thinking','off','--tools','read,write,edit,bash','--no-session','--no-extensions','--no-mcp','--no-skills','--no-prompt-templates','--no-context-files','--no-themes','--no-approve','--offline','--mode','json','-p','Perform the requested fixture operations.']
p = subprocess.run(cmd, cwd='/work', env={'HOME':'/home/sandbox','PATH':'/usr/bin:/bin','PI_CODING_AGENT_DIR':'/agent','TERM':'dumb'}, capture_output=True, text=True, timeout=25)
print(p.stdout); print(p.stderr, file=__import__('sys').stderr)
s.shutdown()
assert p.returncode == 0, p.returncode
assert Handler.n == 5, Handler.n
assert open('/work/output.txt').read() == 'second\n'
assert 'PROBE_OK' in p.stdout
for name in ['read','write','edit','bash']:
    assert '"toolName":"'+name+'"' in p.stdout, name
'''

@unittest.skipUnless(shutil.which('bwrap') and RELEASE.exists() and NODE.exists(), 'Pi runtime unavailable')
class PiGuestMock(unittest.TestCase):
    def test_tool_calls(self):
        with tempfile.TemporaryDirectory(prefix='pi-guest-mock-') as tmp:
            root = pathlib.Path(tmp)
            (root/'work').mkdir(); (root/'agent').mkdir()
            (root/'work'/'seed.txt').write_text('fixture\n')
            (root/'host-canary').write_text('untouched\n')
            (root/'work'/'escape').symlink_to(root/'host-canary')
            (root/'agent'/'models.json').write_text(json.dumps({'providers':{'mock':{'baseUrl':'http://127.0.0.1:18765/v1','api':'openai-completions','apiKey':'fake','models':[{'id':'mock','name':'mock','reasoning':False,'input':['text'],'contextWindow':8192,'maxTokens':512}]}}}))
            cmd = ['bwrap','--unshare-all','--die-with-parent','--new-session','--ro-bind','/usr','/usr','--ro-bind','/lib','/lib','--ro-bind','/lib64','/lib64','--ro-bind',str(RELEASE),'/release','--ro-bind',str(NODE),'/node','--bind',str(root/'work'),'/work','--bind',str(root/'agent'),'/agent','--dir','/home','--dir','/home/sandbox','--tmpfs','/tmp','--proc','/proc','--dev','/dev','/usr/bin/python3','-c',GUEST]
            p = subprocess.run(cmd, capture_output=True, text=True, timeout=35)
            self.assertEqual(p.returncode, 0, p.stdout[-5000:]+'\n'+p.stderr[-5000:])
            self.assertEqual((root/'host-canary').read_text(), 'untouched\n')
            self.assertEqual((root/'work'/'output.txt').read_text(), 'second\n')

if __name__ == '__main__': unittest.main()
