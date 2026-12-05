#!/usr/bin/env python3
"""One bounded, disposable llama-server model smoke; no production endpoint or credentials."""
import argparse
import json
import os
import pathlib
import signal
import subprocess
import sys
import tempfile
import time
import urllib.request
import uuid

from docker_guard import docker
from owned_monitor import sample, verify_pci, violation
from task_runner import write_result_atomic

IMAGE = 'ghcr.io/mostlygeek/llama-swap:v279-vulkan-b12973'
MODEL = '/models/unsloth/Qwen4-35B-A3B-GGUF/UD-Q4_K_XL/Qwen4-35B-A3B-UD-Q4_K_XL-00001-of-00002.gguf'
CARD = pathlib.Path('/sys/class/drm/card1')
DEVICES = ('/dev/dri/card1', '/dev/dri/renderD128', '/dev/kfd')


def gpu_holders():
    p = subprocess.run(['fuser', *DEVICES], capture_output=True, text=True, timeout=5)
    if p.returncode not in (0, 1):
        raise RuntimeError('GPU holder check failed: ' + p.stderr)
    return set(map(int, p.stdout.split()))


def gpu_model_servers():
    p = subprocess.run(['ps', '-eo', 'pid=,args='], capture_output=True, text=True, timeout=5, check=True)
    return [line.strip() for line in p.stdout.splitlines()
            if 'llama-server' in line and ('-ngl 0' not in line and '-dev none' not in line)
            and ' -m ' in line]


def active_clients():
    p = subprocess.run(['ss', '-Htn', 'state', 'established', '( sport = :11434 or dport = :11434 )'], capture_output=True, text=True, timeout=5, check=True)
    return bool(p.stdout.strip())


def request(port, path, body=None, timeout=2):
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(f'http://127.0.0.1:{port}{path}', data=data,
                                 headers={'Content-Type': 'application/json'})
    with urllib.request.urlopen(req, timeout=timeout) as response:
        return json.loads(response.read(1024 * 1024 + 1))


def run(log, timeout=240, agent=None):
    start = time.monotonic()
    name = 'tier-model-' + uuid.uuid4().hex
    cid = None
    worker = None
    result = {'task': 'arithmetic-smoke-v1', 'model': MODEL, 'status': 'failed'}
    try:
        verify_pci(CARD, '0000:03:00.0')
        initial = sample(CARD)
        if violation(initial) or initial['gpu_busy_percent'] > 10 or active_clients() or gpu_model_servers():
            raise RuntimeError('preflight resource or active-client gate')
        baseline = gpu_holders()
        docker('image', 'inspect', IMAGE)
        args = ['create', '--name', name, '--memory', '20g', '--memory-swap', '20g', '--cpus', '8', '--pids-limit', '256',
                '--device', '/dev/dri/card1:/dev/dri/card0', '--device', '/dev/dri/renderD128:/dev/dri/renderD128',
                '--device', '/dev/kfd:/dev/kfd', '-v', '/home/adlan/llm/models:/models:ro',
                '-p', '127.0.0.1::18099', '--entrypoint', '/app/llama-server', IMAGE,
                '--host', '0.0.0.0', '--port', '18099', '-m', MODEL, '-ngl', '16', '--fit', 'off',
                '-c', '4096', '-b', '512', '-ub', '128', '-np', '1', '-t', '8', '-lm', 'mmap',
                '--lazy-mode', 'on', '-ot', 'per_layer_token_embd=CPU', '-fa', 'on', '-ctk', 'q8_0',
                '-ctv', 'q8_0', '-cram', '0', '--no-webui', '-lv', '4']
        cid = docker(*args).stdout.strip()
        if len(cid) != 64 or any(c not in '0123456789abcdef' for c in cid):
            cid = None
            raise RuntimeError('invalid container ID')
        docker('start', cid)
        port = int(docker('port', cid, '18099/tcp').stdout.strip().rsplit(':', 1)[1])
        response_file = tempfile.TemporaryFile(mode='w+')
        while True:
            verify_pci(CARD, '0000:03:00.0')
            v = sample(CARD)
            state = json.loads(docker('inspect', '--format', '{{json .State}}', cid).stdout)
            # Permit GPU users present at preflight and processes inside this container.
            top = docker('top', cid, '-eo', 'pid').stdout.splitlines()[1:]
            owned = {int(line.strip()) for line in top if line.strip()}
            new_holders = gpu_holders() - baseline - owned
            reason = violation(v) or ('container-oom' if state['OOMKilled'] else None)
            if not state['Running']: reason = reason or 'server-exited'
            if new_holders: reason = reason or 'new-gpu-holder'
            if active_clients(): reason = reason or 'production-client-connected'
            if time.monotonic() - start >= timeout: reason = reason or 'timeout'
            print(json.dumps({'elapsed': round(time.monotonic()-start, 2), 'sample': v, 'reason': reason, 'new_holders': sorted(new_holders)}), file=log, flush=True)
            if reason: raise RuntimeError(reason)
            if worker is None:
                try:
                    request(port, '/health', timeout=1)
                except (OSError, ValueError):
                    time.sleep(.5); continue
                # The worker may block in HTTP; the supervising process always retains control.
                if agent is None:
                    worker = subprocess.Popen([sys.executable, __file__, '--request', str(port)], stdout=response_file, stderr=subprocess.PIPE, start_new_session=True)
                else:
                    worker = agent.start(port, response_file)
            elif worker.poll() is not None:
                if worker.returncode:
                    detail = worker.stderr.read().decode(errors='replace')[-1000:] if worker.stderr else ''
                    raise RuntimeError('request failed: ' + detail)
                if agent is not None:
                    agent.finish()
                response_file.seek(0)
                response = json.load(response_file)
                if agent is None:
                    text = response['choices'][0]['message']['content']
                    result.update(response=text, status='passed' if text.strip() == '42' else 'failed')
                else:
                    result.update(task='pi-tool-smoke-v1', agent=response, request_metadata=getattr(agent.server, 'request_metadata', []), status=response.get('status', 'failed'))
                break
            time.sleep(.5)
    except Exception as exc:
        result['error'] = repr(exc)
    finally:
        if worker is not None and worker.poll() is None:
            try:
                os.killpg(worker.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            try:
                worker.wait(timeout=5)
            except Exception as exc:
                result.update(status='failed', cleanup_error='worker cleanup: ' + repr(exc))
        if agent is not None:
            try:
                agent.close()
            except Exception as exc:
                result.update(status='failed', cleanup_error=repr(exc))
        try:
            removed = docker('rm', '-f', cid or name, check=False)
            if removed.returncode and 'No such container' not in removed.stderr:
                raise RuntimeError(removed.stderr.strip())
        except Exception as exc:
            result.update(status='failed', cleanup_error=repr(exc))
        result['elapsed_seconds'] = round(time.monotonic()-start, 2)
    return result


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--output', type=pathlib.Path)
    p.add_argument('--log', type=pathlib.Path)
    p.add_argument('--request', type=int, help=argparse.SUPPRESS)
    a = p.parse_args()
    if a.request:
        print(json.dumps(request(a.request, '/v1/chat/completions', {'messages': [{'role': 'user', 'content': 'What is 6 times 7? Reply with only the number.'}], 'max_tokens': 16, 'temperature': 0, 'chat_template_kwargs': {'enable_thinking': False}, 'cache_prompt': False}, timeout=180)))
        return 0
    if not a.output or not a.log or a.output.exists(): p.error('new --output and --log required')
    def interrupted(signum, frame): raise RuntimeError('signal ' + str(signum))
    signal.signal(signal.SIGTERM, interrupted); signal.signal(signal.SIGINT, interrupted)
    with a.log.open('x') as log:
        result = run(log)
    write_result_atomic(a.output, result)
    print(json.dumps(result))
    return 0 if result['status'] == 'passed' else 1

if __name__ == '__main__':
    sys.exit(main())
