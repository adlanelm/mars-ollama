// Enforce the caller's cap after Pi's payload hooks, immediately before transport.
export function guardedFetch(fetcher, base, cap) {
  const endpoint = `${base.replace(/\/$/, '')}/chat/completions`;
  return async (input, init = {}) => {
    const request = new Request(input, init);
    if (request.url !== endpoint || request.method !== 'POST') throw new Error('Qwen budget: unexpected endpoint');
    const payload = JSON.parse(await request.text());
    const keys = ['max_tokens', 'max_completion_tokens'].filter(key => payload[key] != null);
    if (payload.model !== 'qwen4-35b-a3b' || !Array.isArray(payload.messages) || payload.n_predict != null ||
        (payload.n != null && payload.n !== 1) || keys.length !== 1 ||
        !Number.isSafeInteger(payload[keys[0]]) || payload[keys[0]] <= 0 || !Number.isSafeInteger(cap) || cap <= 0) {
      throw new Error('Qwen budget: unsupported request or output limit');
    }
    payload[keys[0]] = Math.min(payload[keys[0]], cap);
    const headers = new Headers(request.headers);
    headers.delete('content-length');
    return fetcher(endpoint, {method:'POST', headers, body:JSON.stringify(payload), signal: init.signal ?? request.signal});
  };
}
