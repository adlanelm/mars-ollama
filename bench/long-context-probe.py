#!/usr/bin/env python3
"""Filled-context recall probe through llama-swap.
Builds varied synthetic log text (seeded) with three facts at ~10%, ~50% and ~90% depth,
asks for all three, and records prompt/decode speed from the server's timings.
Usage: bench/long-context-probe.py OUT.jsonl MODEL TOKENS [TOKENS...]"""
import json, random, sys, time, urllib.request

URL = 'http://localhost:11434'
out, model, sizes = sys.argv[1], sys.argv[2], [int(x) for x in sys.argv[3:]]
FACTS = [('the vault code for Station Kestrel', 'KESTREL-4471'),
         ('the name of the ferry that carried the blue crates', 'MARGIT HOLM'),
         ('the coolant reading on deck 19 at the final inspection', '88.25 kPa')]
W = 'valve pump relay sensor gasket filter bearing coupling manifold actuator regulator compressor'.split()
V = 'checked replaced cleaned calibrated logged flagged tightened inspected'.split()


def filler(rng, n):
    return ' '.join(f'Log {rng.randint(10000, 99999)}: {rng.choice(W)} on deck {rng.randint(1, 40)} {rng.choice(V)}, '
                    f'reading {rng.randint(1, 999)}.{rng.randint(0, 99):02d} units, crew {rng.choice("ABCDEFGH")}{rng.randint(1, 9)}.'
                    for _ in range(n))


def tokenize(text):
    r = urllib.request.urlopen(urllib.request.Request(f'{URL}/upstream/{model}/tokenize',
                               json.dumps({'content': text}).encode(), {'Content-Type': 'application/json'}), timeout=600)
    return len(json.load(r)['tokens'])


rng = random.Random(7)
per = tokenize(filler(random.Random(1), 200)) / 200  # tokens per filler sentence
for size in sizes:
    n = int((size - 300) / per)
    parts = [filler(rng, n // 10), f'Note: {FACTS[0][0]} is {FACTS[0][1]}.', filler(rng, 4 * n // 10),
             f'Note: {FACTS[1][0]} is {FACTS[1][1]}.', filler(rng, 4 * n // 10),
             f'Note: {FACTS[2][0]} is {FACTS[2][1]}.', filler(rng, n - n // 10 - 8 * n // 10)]
    q = ('\n\nAnswer from the log above, one line each: 1) What is ' + FACTS[0][0] + '? 2) What is ' + FACTS[1][0] +
         '? 3) What is ' + FACTS[2][0] + '?')
    body = {'model': model, 'messages': [{'role': 'user', 'content': '\n'.join(parts) + q}],
            'max_tokens': 4096, 'reasoning_effort': 'low'}
    t = time.time()
    try:
        r = json.load(urllib.request.urlopen(urllib.request.Request(f'{URL}/v1/chat/completions', json.dumps(body).encode(),
                                             {'Content-Type': 'application/json'}), timeout=7200))
        msg = r['choices'][0]['message'].get('content') or ''
        tm = r.get('timings', {})
        row = {'model': model, 'target': size, 'prompt_tokens': r['usage']['prompt_tokens'],
               'completion_tokens': r['usage']['completion_tokens'], 'finish': r['choices'][0]['finish_reason'],
               'prompt_tps': round(tm.get('prompt_per_second', 0), 2), 'decode_tps': round(tm.get('predicted_per_second', 0), 2),
               'wall_s': round(time.time() - t, 1), 'recall': [v.lower() in msg.lower() for _, v in FACTS], 'answer': msg[-400:]}
    except Exception as e:
        row = {'model': model, 'target': size, 'error': repr(e)[:300], 'wall_s': round(time.time() - t, 1)}
    print(json.dumps(row), flush=True)
    open(out, 'a').write(json.dumps(row) + '\n')
