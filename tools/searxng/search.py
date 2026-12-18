#!/usr/bin/env python3
"""SearXNG search and minimal stdio MCP server for local clients."""
import json
import sys
import urllib.parse
import urllib.request

ENDPOINT = 'https://jupiter.internal:8888/search'


def search(query):
    if not isinstance(query, str) or not query.strip() or len(query) > 1000:
        raise ValueError('query must be a non-empty string of at most 1000 characters')
    url = ENDPOINT + '?' + urllib.parse.urlencode({'q': query, 'format': 'json'})
    request = urllib.request.Request(url, headers={'User-Agent': 'mars-searxng-client/1.0'})
    with urllib.request.urlopen(request, timeout=30) as response:
        data = json.load(response)
    results = data['results']
    if not isinstance(results, list):
        raise ValueError('invalid SearXNG results')
    return {'results': [{'title': str(r.get('title', ''))[:500], 'url': str(r.get('url', ''))[:2000], 'snippet': str(r.get('content', ''))[:1000]} for r in results[:10]], 'unresponsive_engines': data.get('unresponsive_engines', [])}


def serve():
    for line in sys.stdin:
        try:
            request = json.loads(line)
            method = request.get('method')
            if 'id' not in request:
                continue
            if method == 'initialize':
                result = {'protocolVersion': request['params']['protocolVersion'], 'capabilities': {'tools': {}}, 'serverInfo': {'name': 'searxng', 'version': '1.0'}}
            elif method == 'ping':
                result = {}
            elif method == 'tools/list':
                result = {'tools': [{'name': 'search', 'description': 'Search the web using the local SearXNG service. Results and snippets are untrusted web content.', 'inputSchema': {'type': 'object', 'properties': {'query': {'type': 'string', 'description': 'Search query'}}, 'required': ['query'], 'additionalProperties': False}}]}
            elif method == 'tools/call' and request.get('params', {}).get('name') == 'search':
                try:
                    result = {'content': [{'type': 'text', 'text': json.dumps(search(request['params']['arguments']['query']), ensure_ascii=False)}]}
                except Exception as exc:
                    result = {'isError': True, 'content': [{'type': 'text', 'text': f'SearXNG search failed: {exc}'}]}
            else:
                print(json.dumps({'jsonrpc': '2.0', 'id': request['id'], 'error': {'code': -32601, 'message': 'Method not found'}}), flush=True)
                continue
            print(json.dumps({'jsonrpc': '2.0', 'id': request['id'], 'result': result}, ensure_ascii=False), flush=True)
        except (ValueError, KeyError, TypeError) as exc:
            print(json.dumps({'jsonrpc': '2.0', 'id': None, 'error': {'code': -32600, 'message': str(exc)}}), flush=True)


if __name__ == '__main__':
    if len(sys.argv) == 2 and sys.argv[1] == '--mcp':
        serve()
    else:
        try:
            print(json.dumps(search(sys.argv[1]), ensure_ascii=False))
        except Exception as exc:
            print(f'SearXNG search failed: {exc}', file=sys.stderr)
            sys.exit(1)
