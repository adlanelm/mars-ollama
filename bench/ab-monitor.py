#!/usr/bin/env python3
"""Resource monitor for the Qwen4 A/B run. Samples every 2 s to JSONL.
On a sustained threshold breach it kills the client's process group (PID = PGID) (the benchmark), never llama-swap.
Usage: setsid CLIENT & bench/ab-monitor.py OUT.jsonl $!   (CLIENT must lead its own process group)"""
import json, os, signal, sys, time

CARD = '/sys/class/drm/card1/device'
LIMITS = {'vram_gib': 15.0, 'gtt_gib': 10.0, 'avail_min_gib': 8.0, 'psi_full_avg10': 10.0}
SUSTAIN = 3  # consecutive breaching samples (~6 s) before stopping, for VRAM/GTT/available RAM
SUSTAIN_PSI = 15  # PSI must stay above its limit ~30 s: a cold load of the lazily mmap'd Q4 spikes it for seconds


def gib(n):
    return int(n) / 2**30


def read(path):
    with open(path) as f:
        return f.read()


def sample():
    mem = {l.split(':')[0]: int(l.split()[1]) * 1024 for l in read('/proc/meminfo').splitlines()}
    psi = read('/proc/pressure/memory').splitlines()
    full = float([p for p in psi if p.startswith('full')][0].split()[1].split('=')[1])
    some = float([p for p in psi if p.startswith('some')][0].split()[1].split('=')[1])
    vm = {l.split()[0]: int(l.split()[1]) for l in read('/proc/vmstat').splitlines() if l.startswith(('pswpin', 'pswpout'))}
    return {
        't': round(time.time(), 1),
        'vram_gib': round(gib(read(CARD + '/mem_info_vram_used')), 3),
        'gtt_gib': round(gib(read(CARD + '/mem_info_gtt_used')), 3),
        'avail_gib': round(gib(mem['MemAvailable']), 3),
        'swap_used_gib': round(gib(mem['SwapTotal'] - mem['SwapFree']), 3),
        'psi_some_avg10': some, 'psi_full_avg10': full,
        'pswpin': vm['pswpin'], 'pswpout': vm['pswpout'],
    }


def breaches(s):
    b = []
    if s['vram_gib'] > LIMITS['vram_gib']: b.append('vram')
    if s['gtt_gib'] > LIMITS['gtt_gib']: b.append('gtt')
    if s['avail_gib'] < LIMITS['avail_min_gib']: b.append('avail')
    if s['psi_full_avg10'] > LIMITS['psi_full_avg10']: b.append('psi')
    return b


def main():
    out, pid = sys.argv[1], int(sys.argv[2])
    streak = 0
    psi_streak = 0
    with open(out, 'a') as f:
        while True:
            try:
                os.kill(pid, 0)
            except ProcessLookupError:
                return
            try:
                s = sample()
            except Exception as e:  # monitoring failure stops the client
                f.write(json.dumps({'t': time.time(), 'error': str(e)}) + '\n'); f.flush()
                os.killpg(pid, signal.SIGTERM); return
            b = breaches(s)
            hard = [x for x in b if x != 'psi']
            streak = streak + 1 if hard else 0
            psi_streak = psi_streak + 1 if 'psi' in b else 0
            s['breach'] = b
            f.write(json.dumps(s) + '\n'); f.flush()
            if streak >= SUSTAIN or psi_streak >= SUSTAIN_PSI:
                f.write(json.dumps({'t': time.time(), 'stop': b}) + '\n'); f.flush()
                os.killpg(pid, signal.SIGTERM)
                return
            time.sleep(2)


if __name__ == '__main__':
    main()
