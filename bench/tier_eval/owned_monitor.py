#!/usr/bin/env python3
"""Experimental owned-cgroup watchdog. Not yet cleared for GPU runs.

Requires an empty, delegated cgroup v2 parent. Never points cgroup.kill at the
parent. GPU contention, OOM events and external client detection are NOT yet
implemented; this is deliberately not a benchmark launcher.
"""
import argparse
import json
import os
import signal
import subprocess
import sys
import time
import uuid
from pathlib import Path

GIB = 1024**3


def sample(card, proc=Path('/proc')):
    device = card / 'device'
    values = {}
    for key in ('vram_used', 'vram_total', 'gtt_used', 'gtt_total'):
        values[key] = int((device / ('mem_info_' + key)).read_text().strip())
    mem = dict(line.split(':', 1) for line in (proc / 'meminfo').read_text().splitlines() if ':' in line)
    values['available'] = int(mem['MemAvailable'].split()[0]) * 1024
    psi = (proc / 'pressure/memory').read_text().splitlines()[0].split()
    if psi[0] != 'some':
        raise ValueError('missing PSI some')
    values['psi'] = float(dict(x.split('=', 1) for x in psi[1:])['avg10'])
    values['gpu_busy_percent'] = int((device / 'gpu_busy_percent').read_text().strip())
    if not (0 <= values['psi'] <= 100 and 0 <= values['gpu_busy_percent'] <= 100
            and 0 <= values['vram_used'] <= values['vram_total']
            and 0 <= values['gtt_used'] <= values['gtt_total']
            and values['available'] > 0):
        raise ValueError('invalid telemetry')
    return values


def verify_pci(card, expected):
    """Reject a missing or unexpected DRM-to-PCI mapping."""
    actual = (card / 'device').resolve(strict=True).name
    if actual != expected:
        raise ValueError('unexpected PCI device: ' + actual)


def oom_counts(group):
    events = dict(line.split() for line in (group / 'memory.events').read_text().splitlines())
    return tuple(int(events[key]) for key in ('oom', 'oom_kill'))


def configure_limits(group, memory_bytes, pids, cpu_quota):
    if min(memory_bytes, pids, cpu_quota) <= 0:
        raise ValueError('limits must be positive')
    (group / 'memory.max').write_text(str(memory_bytes))
    (group / 'pids.max').write_text(str(pids))
    (group / 'cpu.max').write_text(f'{cpu_quota} 100000')
    if ((group / 'memory.max').read_text().strip() != str(memory_bytes)
            or (group / 'pids.max').read_text().strip() != str(pids)
            or (group / 'cpu.max').read_text().strip() != f'{cpu_quota} 100000'):
        raise RuntimeError('cgroup limits not applied')


def violation(v):
    if v['available'] < 5 * GIB: return 'low-memory'
    if v['gtt_used'] > 10 * GIB: return 'high-gtt'
    if v['psi'] > 10: return 'high-psi'
    if v['vram_total'] - v['vram_used'] < 2 * GIB: return 'low-vram'
    return None


def run(parent, card, log, timeout, interval, command):
    if timeout <= 0 or interval <= 0: raise ValueError('positive timeout and interval required')
    if not command: raise ValueError('command required')
    group = parent / ('tier-owned-' + uuid.uuid4().hex)
    group.mkdir()  # creation must succeed in delegated cgroup v2
    child = None
    try:
        def enter():
            (group / 'cgroup.procs').write_text(str(os.getpid()))
        start = time.monotonic()
        # Sample before starting any work: missing telemetry is a hard failure.
        first = sample(card)
        if violation(first): raise RuntimeError('preflight: ' + violation(first))
        child = subprocess.Popen(command, preexec_fn=enter, start_new_session=True)
        reason = None
        while True:
            try:
                v = sample(card)
                v['cgroup_memory_current'] = int((group / 'memory.current').read_text())
                reason = violation(v)
                record = {'time': time.time(), 'elapsed': time.monotonic()-start, 'sample': v, 'reason': reason}
            except (OSError, ValueError, KeyError) as e:
                reason = 'telemetry-error'
                record = {'time': time.time(), 'reason': reason, 'error': str(e)}
            print(json.dumps(record), file=log, flush=True)
            if reason: break
            if time.monotonic() - start >= timeout:
                reason = 'timeout'; break
            if child.poll() is not None:
                reason = 'exit'; break
            time.sleep(interval)
        returncode = child.poll()
        print(json.dumps({'time': time.time(), 'final': reason, 'returncode': returncode}), file=log, flush=True)
        return 0 if reason == 'exit' and returncode == 0 else 1
    finally:
        # Kill all descendants including those that changed session/process group.
        # cgroup.kill is available only in cgroup v2; never fall back to host-wide kill.
        if child is not None:
            (group / 'cgroup.kill').write_text('1')
            try: child.wait(timeout=5)
            except subprocess.TimeoutExpired: raise RuntimeError('owned child failed to exit')
        group.rmdir()  # failure is visible, including remaining descendants


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--delegated-parent', required=True, type=Path)
    p.add_argument('--card', type=Path, default=Path('/sys/class/drm/card1'))
    p.add_argument('--log', required=True, type=Path)
    p.add_argument('--timeout', type=float, required=True)
    p.add_argument('--interval', type=float, default=0.5)
    p.add_argument('command', nargs=argparse.REMAINDER)
    a = p.parse_args()
    command = a.command[1:] if a.command[:1] == ['--'] else a.command
    def interrupted(signum, frame):
        raise RuntimeError('interrupted by signal ' + str(signum))
    signal.signal(signal.SIGTERM, interrupted)
    signal.signal(signal.SIGINT, interrupted)
    try:
        with a.log.open('x') as log:
            return run(a.delegated_parent, a.card, log, a.timeout, a.interval, command)
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as e:
        print('monitor failed closed:', e, file=sys.stderr)
        return 1

if __name__ == '__main__':
    sys.exit(main())
