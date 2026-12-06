import type { ExtensionAPI } from '@earendil-works/pi-coding-agent';
import type { Api, Model, OpenAICompletionsOptions, SimpleStreamOptions, TranscriptContext } from '@earendil-works/pi-ai';
import { openAICompletionsApi } from '@earendil-works/pi-ai/compat';
import { guardedFetch } from './qwen-default-budget.mjs';

// Only bypass Pi's estimate on the configured llama-swap endpoint. The override is
// for a separately administered equivalent deployment, which must enforce the same invariant.
const swapUrl = process.env.PI_QWEN4_SWAP_URL ?? 'http://mars.internal:11434/v1';

export default function (pi: ExtensionAPI) {
  pi.registerProvider('mars', {
    api: 'openai-completions',
    streamSimple(model: Model<Api>, context: TranscriptContext, options?: SimpleStreamOptions) {
      const api = openAICompletionsApi();
      if (model.id !== 'qwen4-35b-a3b' || model.baseUrl.replace(/\/$/, '') !== swapUrl.replace(/\/$/, '')) {
        return api.streamSimple(model as Model<'openai-completions'>, context, options);
      }
      const cap = Math.min(options?.maxTokens ?? model.maxTokens, model.maxTokens, 32768);
      const streamOptions: OpenAICompletionsOptions = {
        ...options,
        maxTokens: cap,
        reasoningEffort: options?.reasoning === 'off' ? undefined : options?.reasoning,
        fetch: guardedFetch(options?.fetch ?? fetch, model.baseUrl, cap),
      };
      return api.stream(model as Model<'openai-completions'>, context, streamOptions);
    },
  });
}
