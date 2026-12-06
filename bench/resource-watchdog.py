#!/usr/bin/env python3
"""Run one benchmark command; on resource danger stop its process group and llama-swap.

Stopping the container is intentionally fail-closed: a disconnected HTTP client alone
would leave the GPU model running. Use only with exclusive permission to interrupt it.
"""
import argparse
import os
import signal
import subprocess
import sys
import time
from pathlib import Path


def sample(gtt):
    fields = dict(line.split(':', 1) for line in Path('/proc/meminfo').read_text().splitlines() if ':' in line)
    available = int(fields['MemAvailable'].split()[0]) * 1024
    used = int(Path(gtt).read_text().strip())
    psi = float(Path('/proc/pressure/memory').read_text().splitlines()[0].split('avg10=')[1].split()[0])
    return available, used, psi


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--gtt', default='/sys/class/drm/card1/device/mem_info_gtt_used')
    p.add_argument('--min-available-gib', type=float, default=5)
    p.add_argument('--max-gtt-gib', type=float, default=10)
    p.add_argument('--max-psi', type=float, default=10)
    p.add_argument('--interval', type=float, default=0.5)
    p.add_argument('--container', default='llama-swap')
    p.add_argument('--test-no-stop', action='store_true', help='test only: do not stop container')
    p.add_argument('command', nargs=argparse.REMAINDER)
    a = p.parse_args()
    if a.command and a.command[0] == '--': a.command.pop(0)
    if not a.command or a.interval <= 0: p.error('command and positive interval required')
    proc = subprocess.Popen(a.command, start_new_session=True)
    reason = None
    try:
        while proc.poll() is None:
            try:
                available, used, psi = sample(a.gtt)
                print(f'available={available/2**30:.2f}GiB gtt={used/2**30:.2f}GiB psi_some_avg10={psi:.2f}', flush=True)
                if available < a.min_available_gib * 2**30: reason = 'available memory below threshold'
                elif used > a.max_gtt_gib * 2**30: reason = 'GTT above threshold'
                elif psi > a.max_psi: reason = 'memory PSI above threshold'
            except (OSError, ValueError, KeyError, IndexError) as e:
                reason = f'monitor failure: {e}'
            if reason: break
            time.sleep(a.interval)
    except KeyboardInterrupt:
        reason = 'interrupted'
    if reason is None and proc.returncode != 0:
        reason = f'command exited {proc.returncode}; stopping model to avoid orphaned work'
    if reason:
        print('ABORT: ' + reason, file=sys.stderr, flush=True)
        try: os.killpg(proc.pid, signal.SIGKILL)
        except ProcessLookupError: pass
        if not a.test_no_stop:
            try:
                stopped = subprocess.run(['docker', 'kill', a.container], timeout=10, check=False)
                if stopped.returncode: print('ERROR: container kill failed; manual intervention required', file=sys.stderr)
            except (OSError, subprocess.TimeoutExpired) as e: print(f'ERROR: container kill failed: {e}', file=sys.stderr)
        proc.wait()
        return 125
    return proc.returncode


if __name__ == '__main__': sys.exit(main())
