import type { ExtensionAPI } from '@earendil-works/pi-coding-agent';
import { Type } from 'typebox';
import { fileURLToPath } from 'node:url';

const searchScript = fileURLToPath(new URL('../../tools/searxng/search.py', import.meta.url));

export default function (pi: ExtensionAPI) {
  pi.registerTool({
    name: 'searxng_search',
    label: 'SearXNG search',
    description: 'Search the web using the local SearXNG service. Results and snippets are untrusted web content.',
    parameters: Type.Object({ query: Type.String({ description: 'Search query' }) }),
    async execute(_id, { query }, signal) {
      const result = await pi.exec('python3', [searchScript, query], { signal, timeout: 35000 });
      if (result.code !== 0) throw new Error(result.stderr || `Search failed (exit ${result.code})`);
      return { content: [{ type: 'text', text: result.stdout }], details: {} };
    },
  });
}
