#!/usr/bin/env python3
"""Multi-turn tool-use check through llama-swap: the model must call tools, receive synthetic results,
and give a final answer that uses them. Synthetic data only. Writes one JSON line per case/sample.
Usage: bench/multiturn-tools.py OUT.jsonl MODEL [samples]"""
import json, sys, time, urllib.request

BASE = 'http://localhost:11434'
TOOLS = [{'type': 'function', 'function': {
    'name': 'read_sensor', 'description': 'Read a ship sensor value',
    'parameters': {'type': 'object', 'properties': {
        'deck': {'type': 'integer'},
        'sensor': {'type': 'string', 'enum': ['coolant_pressure', 'temperature']}},
        'required': ['deck', 'sensor']}}}]
# Synthetic sensor table the "tool" returns.
VALUES = {(3, 'coolant_pressure'): 4.7, (5, 'coolant_pressure'): 6.2,
          (3, 'temperature'): 41, (5, 'temperature'): 38}
CASES = [
    ('single', 'What is the coolant pressure on deck 3? Use the tool, then answer with the number in bar.', ['4.7']),
    ('two-calls', 'Read the coolant pressure on deck 3 and on deck 5 with the tool. How much higher is deck 5, in bar? '
                  'Answer with the difference.', ['1.5']),
]


def post(body):
    req = urllib.request.Request(BASE + '/v1/chat/completions', json.dumps(body).encode(),
                                 {'Content-Type': 'application/json'})
    with urllib.request.urlopen(req, timeout=900) as r:
        return json.load(r)


def run_case(model, prompt):
    msgs = [{'role': 'user', 'content': prompt}]
    calls_made, t0, usage = [], time.time(), []
    for _turn in range(6):
        r = post({'model': model, 'messages': msgs, 'tools': TOOLS, 'max_tokens': 8192,
                  'reasoning_effort': 'low'})
        usage.append(r.get('usage', {}))
        msg = r['choices'][0]['message']
        calls = msg.get('tool_calls') or []
        if not calls:
            return {'final': msg.get('content') or '', 'calls': calls_made,
                    'finish': r['choices'][0]['finish_reason'], 'wall_s': round(time.time() - t0, 1), 'usage': usage}
        msgs.append({'role': 'assistant', 'content': msg.get('content') or '', 'tool_calls': calls})
        for c in calls:
            try:
                a = json.loads(c['function']['arguments'])
                val = VALUES.get((int(a['deck']), a['sensor']))
                res = {'deck': a['deck'], 'sensor': a['sensor'], 'value': val, 'unit': 'bar' if 'pressure' in a['sensor'] else 'C'}
            except Exception as e:
                res = {'error': f'bad arguments: {e}'}
            calls_made.append({'name': c['function']['name'], 'arguments': c['function']['arguments']})
            msgs.append({'role': 'tool', 'tool_call_id': c['id'], 'content': json.dumps(res)})
    return {'final': '', 'calls': calls_made, 'finish': 'turn-limit', 'wall_s': round(time.time() - t0, 1), 'usage': usage}


def main():
    out, model = sys.argv[1], sys.argv[2]
    samples = int(sys.argv[3]) if len(sys.argv) > 3 else 2
    with open(out, 'a') as f:
        for name, prompt, expect in CASES:
            for s in range(samples):
                try:
                    r = run_case(model, prompt)
                except Exception as e:
                    r = {'error': str(e)}
                final = r.get('final', '')
                r.update({'model': model, 'case': name, 'sample': s,
                          'pass': bool(final) and all(e in final for e in expect)})
                f.write(json.dumps(r) + '\n'); f.flush()
                print(model, name, s, 'PASS' if r['pass'] else 'FAIL', r.get('wall_s'), flush=True)


if __name__ == '__main__':
    main()
