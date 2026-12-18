// Replay the Pi output budget against the first assistant length stop in a saved session.
// This prints counts only; session contents are not printed or sent to a service.
import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';

const [session, piAi] = process.argv.slice(2);
if (!session || !piAi) {
  console.error('Usage: node bench/pi-context-budget-replay.mjs SESSION.jsonl PATH_TO_PI_AI');
  process.exit(2);
}
const load = (file) => import(pathToFileURL(resolve(piAi, 'dist', file)).href);
const { estimateContextTokens, calculateContextTokens } = await load('utils/estimate.js');
const { clampMaxTokensToContext } = await load('api/simple-options.js');
const messages = [];
let stopped;
for (const line of readFileSync(session, 'utf8').trim().split('\n')) {
  const entry = JSON.parse(line);
  if (entry.type !== 'message') continue;
  if (entry.message.role === 'assistant' && entry.message.stopReason === 'length') {
    stopped = entry.message;
    break;
  }
  messages.push(entry.message);
}
if (!stopped?.usage) throw new Error('No assistant length stop with usage found');
const model = { contextWindow: 393216, maxTokens: 4096 };
const context = { messages };
const budget = clampMaxTokensToContext(model, context, model.maxTokens);
console.log(JSON.stringify({
  contextWindow: model.contextWindow,
  estimatedContext: estimateContextTokens(context),
  backendContext: calculateContextTokens(stopped.usage),
  requestedOutput: model.maxTokens,
  clampedOutput: budget,
  observedOutput: stopped.usage.output,
}));
if (budget === 1 && stopped.usage.output === 1) process.exitCode = 1;
