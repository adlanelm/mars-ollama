#!/usr/bin/env python3
"""Experimental supervised Pi-to-owned-model trial; requires a delegated scope."""
import argparse
import http.server
import json
import os
import pathlib
import signal
import socket
import subprocess
import sys
import threading
import time
import uuid

from bridge import Handler
from framed_transport import host
from model_runner import MODEL, run
from owned_monitor import configure_limits, oom_counts
from task_runner import write_result_atomic
from test_pi_guest_mock import RELEASE, NODE

HERE = pathlib.Path(__file__).resolve().parent
MODEL_ID = 'tier-owned-model'

# All writable guest paths are tmpfs. The guest cgroup memory.max bounds tmpfs
# pages as well as processes; there are no host writable workspace binds.
GUEST = r'''
import json, os, subprocess, sys
sys.path.insert(0, '/')
from bounded_capture import run
os.makedirs('/agent', exist_ok=True)
os.makedirs('/work', exist_ok=True)
open('/work/seed.txt','w').write('fixture\n')
config = {'providers': {'owned': {'baseUrl': 'http://127.0.0.1:18765/v1', 'api': 'openai-completions', 'apiKey': 'fake', 'models': [{'id': 'tier-owned-model', 'name': 'owned', 'reasoning': False, 'input': ['text'], 'contextWindow': 4096, 'maxTokens': 512}]}}}
open('/agent/models.json','w').write(json.dumps(config))
h = subprocess.Popen(['/usr/bin/python3','/helper','guest','18765'], stdin=0)
try:
    cmd = ['/node','/release/node_modules/@earendil-works/pi-coding-agent/dist/bundle/cli.js','--agent-dir','/agent','--provider','owned','--model','tier-owned-model','--api-key','fake','--thinking','off','--tools','read,write,edit,bash','--no-session','--no-extensions','--no-mcp','--no-skills','--no-prompt-templates','--no-context-files','--no-themes','--no-approve','--offline','--mode','json','-p','Read seed.txt. Write output.txt containing first followed by a newline. Use the edit tool to change first to second in output.txt, then use bash to check the file. Stop after the check.']
    p = run(cmd, cwd='/work', env={'HOME':'/home/sandbox','PATH':'/usr/bin:/bin','PI_CODING_AGENT_DIR':'/agent','TERM':'dumb'}, stdin=subprocess.DEVNULL, timeout=120)
    good = p.returncode == 0 and os.path.isfile('/work/output.txt') and open('/work/output.txt','rb').read(64) == b'second\n'
    events = [json.loads(line) for line in p.stdout.splitlines() if line.startswith('{')]
    tools = [event.get('toolName') for event in events if event.get('type') == 'tool_execution_end' and not event.get('isError')]
    good = good and 'edit' in tools and 'bash' in tools and tools.index('edit') < tools.index('bash')
    # Keep a bounded JSON-event tail for diagnosing tool/protocol failures. This
    # is model-generated data, not a trusted success signal or safe HTML.
    print(json.dumps({'status':'passed' if good else 'failed', 'exit_code':p.returncode, 'output_exact':good, 'completed_tools':tools, 'stdout_tail':p.stdout[-4000:], 'stderr_tail':p.stderr[-1000:]}))
finally:
    h.terminate(); h.wait(timeout=5)
'''


def delegated_parent():
    path = pathlib.Path(os.environ.get('TIER_DELEGATED_PARENT', '')).resolve()
    current = pathlib.Path('/sys/fs/cgroup') / pathlib.Path('/proc/self/cgroup').read_text().strip().split(':')[-1].lstrip('/')
    if not path.name.startswith('run-') or not path.name.endswith('.scope') or current.parent.resolve() != path:
        raise RuntimeError('fresh delegated scope required')
    return path


class Agent:
    def __init__(self, parent):
        self.parent = parent
        self.group = None
        self.server = None
        self.left = self.right = None
        self.thread = None
        self.errors = []
        self.before = None
        self.capture_thread = None
        self.capture_error = None

    def start(self, port, output):
        self.group = self.parent / ('tier-agent-' + uuid.uuid4().hex)
        self.group.mkdir()
        configure_limits(self.group, 512 * 1024**2, 64, 200000)
        (self.group / 'memory.swap.max').write_text('0')
        self.before = oom_counts(self.group)
        self.server = http.server.HTTPServer(('127.0.0.1', 0), Handler)
        self.server.token, self.server.model = 'fake', MODEL_ID
        self.server.disable_thinking = True
        self.server.request_metadata = []
        self.server.upstream_port, self.server.upstream_token = port, ''
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.left, self.right = socket.socketpair()
        def relay():
            try: host(self.left, self.server.server_port)
            except Exception as exc: self.errors.append(repr(exc))
        self.thread = threading.Thread(target=relay, daemon=True)
        self.thread.start()
        cmd = [sys.executable, str(HERE/'scoped_exec.py'), str(self.group), 'bwrap', '--unshare-all', '--die-with-parent', '--new-session', '--ro-bind','/usr','/usr','--ro-bind','/lib','/lib','--ro-bind','/lib64','/lib64','--ro-bind',str(RELEASE),'/release','--ro-bind',str(NODE),'/node','--ro-bind',str(HERE/'framed_transport.py'),'/helper','--ro-bind',str(HERE/'bounded_capture.py'),'/bounded_capture.py','--tmpfs','/work','--tmpfs','/agent','--tmpfs','/tmp','--dir','/home','--dir','/home/sandbox','--proc','/proc','--dev','/dev','/usr/bin/python3','-c',GUEST]
        process = subprocess.Popen(cmd, stdin=self.right, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, start_new_session=True)
        def capture():
            total = 0
            while True:
                chunk = process.stdout.read(4096)
                if not chunk: break
                total += len(chunk)
                if total <= 65536:
                    output.write(chunk.decode('utf-8', 'replace'))
                else:
                    self.capture_error = 'agent result exceeded 64 KiB'
            output.flush()
        self.capture_thread = threading.Thread(target=capture, daemon=True)
        self.capture_thread.start()
        self.right.close(); self.right = None
        return process

    def finish(self):
        self.capture_thread.join(2)
        if self.capture_thread.is_alive(): raise RuntimeError('agent output pipe remains open')
        if self.capture_error: raise RuntimeError(self.capture_error)

    def close(self):
        errors = ['relay: ' + e for e in self.errors]
        if self.right: self.right.close()
        if self.left:
            try: self.left.shutdown(socket.SHUT_RDWR)
            except OSError: pass
            self.left.close()
        if self.thread:
            self.thread.join(3)
            if self.thread.is_alive(): errors.append('relay did not stop')
        if self.server:
            self.server.shutdown(); self.server.server_close()
        if self.group:
            try:
                (self.group/'cgroup.kill').write_text('1')
                deadline = time.monotonic() + 5
                while 'populated 1' in (self.group/'cgroup.events').read_text():
                    if time.monotonic() >= deadline: raise RuntimeError('agent cgroup remains populated')
                    time.sleep(.05)
                try:
                    if self.before is not None and oom_counts(self.group) != self.before: errors.append('agent cgroup OOM')
                except Exception as exc:
                    errors.append('OOM check: ' + repr(exc))
                self.group.rmdir()
            except Exception as exc: errors.append('cgroup cleanup: '+repr(exc))
        if errors: raise RuntimeError('; '.join(errors))


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--output', type=pathlib.Path, required=True)
    p.add_argument('--log', type=pathlib.Path, required=True)
    a = p.parse_args()
    if a.output.exists() or a.log.exists(): p.error('new output and log required')
    parent = delegated_parent()  # Fail before creating a container.
    def interrupted(signum, frame): raise RuntimeError('signal ' + str(signum))
    signal.signal(signal.SIGTERM, interrupted); signal.signal(signal.SIGINT, interrupted)
    with a.log.open('x') as log:
        result = run(log, agent=Agent(parent))
    write_result_atomic(a.output, result)
    print(json.dumps(result))
    return 0 if result['status'] == 'passed' else 1

if __name__ == '__main__':
    sys.exit(main())
