import importlib.util
import io
import json
from pathlib import Path
import unittest
from unittest.mock import patch

PATH = Path(__file__).resolve().parents[1] / 'tools/searxng/search.py'
spec = importlib.util.spec_from_file_location('searxng_search', PATH)
search = importlib.util.module_from_spec(spec)
spec.loader.exec_module(search)


class Response(io.BytesIO):
    pass


class SearchTests(unittest.TestCase):
    def test_search_encodes_query_and_limits_output(self):
        data = {'results': [{'title': 'x', 'url': 'https://example.com', 'content': 'snippet'}] * 12, 'unresponsive_engines': [['test', 'offline']]}
        with patch.object(search.urllib.request, 'urlopen', return_value=Response(json.dumps(data).encode())) as open_url:
            result = search.search('a & b')
        self.assertIn('q=a+%26+b', open_url.call_args.args[0].full_url)
        self.assertEqual(open_url.call_args.kwargs['timeout'], 30)
        self.assertEqual(len(result['results']), 10)
        self.assertEqual(result['results'][0]['snippet'], 'snippet')
        self.assertEqual(result['unresponsive_engines'], [['test', 'offline']])

    def test_empty_query_rejected(self):
        with self.assertRaises(ValueError):
            search.search('  ')

    def test_mcp_search_and_errors(self):
        requests = [{'jsonrpc': '2.0', 'id': 1, 'method': 'tools/list'}, {'jsonrpc': '2.0', 'id': 2, 'method': 'tools/call', 'params': {'name': 'search', 'arguments': {'query': 'test'}}}, {'jsonrpc': '2.0', 'id': 3, 'method': 'tools/call', 'params': {'name': 'search', 'arguments': {'query': ''}}}]
        output = io.StringIO()
        with patch('sys.stdin', io.StringIO(''.join(json.dumps(r) + '\n' for r in requests))), patch('sys.stdout', output), patch.object(search, 'search', side_effect=[{'results': []}, ValueError('bad query')]):
            search.serve()
        responses = [json.loads(line) for line in output.getvalue().splitlines()]
        self.assertEqual(responses[0]['result']['tools'][0]['name'], 'search')
        self.assertEqual(json.loads(responses[1]['result']['content'][0]['text']), {'results': []})
        self.assertTrue(responses[2]['result']['isError'])


if __name__ == '__main__':
    unittest.main()
