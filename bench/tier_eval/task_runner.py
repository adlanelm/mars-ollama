#!/usr/bin/env python3
"""Run one disposable scripted CPU Pi task. Real-model mode is deliberately unavailable."""
import argparse
import http.server
import json
import os
import pathlib
import socket
import subprocess
import tempfile
import threading
import time
import sys
import uuid

from owned_monitor import configure_limits, oom_counts
from bounded_capture import run as bounded_run
from bridge import Handler
from framed_transport import host
from test_pi_guest_mock import GUEST, RELEASE, NODE


def run():
    start = time.monotonic()
    scope = {}
    exec(GUEST.split('s = http.server.HTTPServer')[0], scope)
    upstream = http.server.HTTPServer(('127.0.0.1', 0), scope['Handler'])
    bridge = http.server.HTTPServer(('127.0.0.1', 0), Handler)
    bridge.token, bridge.model, bridge.upstream_port, bridge.upstream_token = 'fake', 'mock', upstream.server_port, ''
    for server in (upstream, bridge):
        threading.Thread(target=server.serve_forever, daemon=True).start()
    left, right = socket.socketpair()
    errors = []
    def relay():
        try:
            host(left, bridge.server_port)
        except Exception as exc:
            errors.append(repr(exc))
    thread = threading.Thread(target=relay, daemon=True)
    thread.start()
    result = {'task': 'scripted-tool-smoke-v1', 'model': 'scripted-cpu-mock', 'status': 'failed', 'checks': {}}
    try:
        with tempfile.TemporaryDirectory(prefix='tier-task-') as tmp:
            root = pathlib.Path(tmp)
            (root/'work').mkdir(); (root/'agent').mkdir()
            (root/'work'/'seed.txt').write_text('fixture\n')
            (root/'host-canary').write_text('untouched\n')
            (root/'work'/'escape').symlink_to(root/'host-canary')
            (root/'agent'/'models.json').write_text(json.dumps({'providers': {'mock': {'baseUrl': 'http://127.0.0.1:18765/v1', 'api': 'openai-completions', 'apiKey': 'fake', 'models': [{'id': 'mock', 'name': 'mock', 'reasoning': False, 'input': ['text'], 'contextWindow': 8192, 'maxTokens': 512}]}}}))
            guest = GUEST[GUEST.index('cmd = '):].replace('s.shutdown()', '').replace('assert Handler.n == 5, Handler.n', '').replace('subprocess.run(cmd,', 'bounded_run(cmd,').replace('capture_output=True, text=True, timeout=25', 'stdin=subprocess.DEVNULL, timeout=25')
            guest = "import sys\nsys.path.insert(0, '/')\nfrom bounded_capture import run as bounded_run\n" + guest
            helper = str(pathlib.Path(__file__).with_name('framed_transport.py').resolve())
            wrapper = "import subprocess\nh=subprocess.Popen(['/usr/bin/python3','/helper','guest','18765'],stdin=0)\ntry:\n exec(" + repr(guest) + ")\nfinally:\n h.terminate(); h.wait()\n"
            cmd = ['bwrap','--unshare-all','--die-with-parent','--new-session','--ro-bind','/usr','/usr','--ro-bind','/lib','/lib','--ro-bind','/lib64','/lib64','--ro-bind',str(RELEASE),'/release','--ro-bind',str(NODE),'/node','--ro-bind',helper,'/helper','--ro-bind',str(pathlib.Path(__file__).with_name('bounded_capture.py').resolve()),'/bounded_capture.py','--bind',str(root/'work'),'/work','--bind',str(root/'agent'),'/agent','--dir','/home','--dir','/home/sandbox','--tmpfs','/tmp','--proc','/proc','--dev','/dev','/usr/bin/python3','-c',wrapper]
            parent = os.environ.get('TIER_DELEGATED_PARENT')
            group = None
            try:
                if parent:
                    group = pathlib.Path(parent) / ('tier-agent-' + uuid.uuid4().hex)
                    group.mkdir()
                    configure_limits(group, 512 * 1024**2, 64, 200000)
                    before = oom_counts(group)
                    cmd = [sys.executable, str(pathlib.Path(__file__).with_name('scoped_exec.py').resolve()), str(group)] + cmd
                p = bounded_run(cmd, stdin=right, timeout=40)
                if group:
                    result['agent_oom_counts'] = [list(before), list(oom_counts(group))]
                    if tuple(result['agent_oom_counts'][1]) != before:
                        raise RuntimeError('agent cgroup OOM')
            finally:
                if group:
                    # Even a successful Pi exit can leave detached descendants.
                    (group / 'cgroup.kill').write_text('1')
                    deadline = time.monotonic() + 5
                    while 'populated 1' in (group / 'cgroup.events').read_text():
                        if time.monotonic() >= deadline:
                            raise RuntimeError('agent cgroup remains populated')
                        time.sleep(.05)
                    group.rmdir()
            result['agent_scope'] = 'limited-cleaned' if parent else 'not-enabled'
            result['exit_code'] = p.returncode
            result['checks'] = {'agent_exit': p.returncode == 0, 'output_exact': (root/'work'/'output.txt').is_file() and (root/'work'/'output.txt').read_text() == 'second\n', 'host_canary': (root/'host-canary').read_text() == 'untouched\n', 'five_requests': scope['Handler'].n == 5, 'probe_event': 'PROBE_OK' in p.stdout, 'tools': all('"toolName":"'+name+'"' in p.stdout for name in ('read','write','edit','bash'))}
            result['stderr_tail'] = p.stderr[-2000:]
    except (OSError, subprocess.SubprocessError) as exc:
        result['error'] = repr(exc)
    finally:
        right.close(); thread.join(3); left.close()
        for server in (bridge, upstream):
            server.shutdown(); server.server_close()
    result['relay_errors'] = errors
    result['elapsed_seconds'] = round(time.monotonic() - start, 3)
    result['score'] = sum(result['checks'].values())
    result['max_score'] = 6
    if result['score'] == result['max_score'] and not errors:
        result['status'] = 'passed'
    return result


def write_result_atomic(path, result):
    """Publish a complete result once; never replace another attempt's evidence."""
    path = pathlib.Path(path)
    fd, temporary = tempfile.mkstemp(prefix='.' + path.name + '.', dir=path.parent)
    try:
        with os.fdopen(fd, 'w') as out:
            json.dump(result, out, indent=2)
            out.write('\n')
            out.flush()
            os.fsync(out.fileno())
        os.link(temporary, path)  # Atomic and fails if destination already exists.
        directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    finally:
        os.unlink(temporary)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=pathlib.Path, required=True, help='new result JSON file')
    args = parser.parse_args()
    if args.output.exists():
        parser.error('output already exists')
    try:
        result = run()
    except Exception as exc:
        result = {'task': 'scripted-tool-smoke-v1', 'model': 'scripted-cpu-mock',
                  'status': 'failed', 'error': repr(exc)}
    write_result_atomic(args.output, result)
    print(json.dumps(result))
    return 0 if result['status'] == 'passed' else 1

if __name__ == '__main__':
    raise SystemExit(main())
