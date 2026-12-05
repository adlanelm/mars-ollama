#!/usr/bin/env python3
"""CPU-only, disposable Docker guard; NOT approved for GPU/model workloads.

Uses a locally present image, no network/mounts/devices, and removes only the
container it creates. This guard does not establish GPU exclusivity or monitor
an external inference server. Never pass secrets as command arguments.
"""
import argparse
import json
import signal
import subprocess
import sys
import time
import uuid
from pathlib import Path

from owned_monitor import sample, verify_pci, violation


def docker(*args, timeout=10, check=True):
    return subprocess.run(['docker', *args], text=True, capture_output=True,
                          timeout=timeout, check=check)


def run(image, command, timeout, log, card, pci):
    if timeout <= 0 or not command:
        raise ValueError('positive timeout and command required')
    # No pull, no mounts, no GPU access. Fail before creation if telemetry fails.
    verify_pci(card, pci)
    baseline = sample(card)
    if violation(baseline):
        raise RuntimeError('preflight: ' + violation(baseline))
    docker('image', 'inspect', image)
    name = 'tier-owned-' + uuid.uuid4().hex
    cid = None
    try:
        result = docker('create', '--name', name, '--network', 'none', '--read-only',
                        '--memory', '256m', '--memory-swap', '256m', '--pids-limit', '64',
                        '--cpus', '1', '--cap-drop', 'ALL', '--security-opt', 'no-new-privileges',
                        '--tmpfs', '/tmp:rw,nosuid,nodev,noexec,size=32m',
                        '--entrypoint', command[0], image, *command[1:])
        cid = result.stdout.strip()
        if len(cid) != 64 or any(c not in '0123456789abcdef' for c in cid):
            raise RuntimeError('invalid Docker container ID')
        docker('start', cid)
        start = time.monotonic()
        while True:
            verify_pci(card, pci)
            v = sample(card)
            state = json.loads(docker('inspect', '--format', '{{json .State}}', cid).stdout)
            reason = violation(v)
            if state['OOMKilled']:
                reason = 'container-oom'
            if time.monotonic() - start >= timeout:
                reason = reason or 'timeout'
            print(json.dumps({'elapsed': time.monotonic()-start, 'sample': v,
                              'running': state['Running'], 'reason': reason}), file=log, flush=True)
            if reason:
                raise RuntimeError(reason)
            if not state['Running']:
                return state['ExitCode']
            time.sleep(.5)
    finally:
        # Unique name is also used when create succeeded but its output was lost.
        target = cid or name
        result = docker('rm', '-f', target, check=False)
        if result.returncode and 'No such container' not in result.stderr:
            raise RuntimeError('owned container cleanup failed: ' + result.stderr.strip())


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--image', required=True)
    p.add_argument('--timeout', type=float, required=True)
    p.add_argument('--log', required=True, type=Path)
    p.add_argument('--card', type=Path, default=Path('/sys/class/drm/card1'))
    p.add_argument('--pci', default='0000:03:00.0')
    p.add_argument('command', nargs=argparse.REMAINDER)
    a = p.parse_args()
    command = a.command[1:] if a.command[:1] == ['--'] else a.command
    def interrupted(signum, frame):
        raise RuntimeError('signal ' + str(signum))
    signal.signal(signal.SIGTERM, interrupted)
    signal.signal(signal.SIGINT, interrupted)
    try:
        with a.log.open('x') as log:
            return run(a.image, command, a.timeout, log, a.card, a.pci)
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as e:
        print('guard failed closed:', e, file=sys.stderr)
        return 1

if __name__ == '__main__':
    sys.exit(main())
