import http.server, threading, json, subprocess, tempfile, pathlib, os
class H(http.server.BaseHTTPRequestHandler):
 def log_message(self,*a): pass
 def do_POST(self):
  d=json.loads(self.rfile.read(int(self.headers['Content-Length']))); print('MODEL REQUEST tools:',[t['function']['name'] for t in d.get('tools',[])], flush=True)
  if any(m.get('role')=='tool' for m in d['messages']): msg={'role':'assistant','content':'Search completed.'}
  else: msg={'role':'assistant','content':None,'tool_calls':[{'id':'call_1','type':'function','function':{'name':'searxng_search','arguments':'{"query":"SearXNG search engine"}'}}]}
  delta = {'role':'assistant','tool_calls':[{'index':0,'id':'call_1','type':'function','function':{'name':'searxng_search','arguments':'{"query":"SearXNG search engine"}'}}]} if msg.get('tool_calls') else {'role':'assistant','content':'Search completed.'}
  chunks=[{'id':'mock','object':'chat.completion.chunk','created':1,'model':'fake','choices':[{'index':0,'delta':delta,'finish_reason':None}]},{'id':'mock','object':'chat.completion.chunk','created':1,'model':'fake','choices':[{'index':0,'delta':{},'finish_reason':'tool_calls' if msg.get('tool_calls') else 'stop'}]}]
  out=(''.join('data: '+json.dumps(c)+'\n\n' for c in chunks)+'data: [DONE]\n\n').encode(); self.send_response(200); self.send_header('Content-Type','text/event-stream'); self.send_header('Content-Length',str(len(out))); self.end_headers(); self.wfile.write(out)
s=http.server.HTTPServer(('127.0.0.1',0),H); threading.Thread(target=s.serve_forever,daemon=True).start()
with tempfile.TemporaryDirectory() as tmp:
 p=pathlib.Path(tmp); (p/'models.json').write_text(json.dumps({'providers':{'mock':{'baseUrl':f'http://127.0.0.1:{s.server_port}/v1','apiKey':'dummy','api':'openai-completions','models':[{'id':'fake','name':'fake','contextWindow':32768,'maxTokens':1000}]}}}));
 cmd=['pi','--agent-dir',tmp,'--offline','--no-session','--no-extensions','-e',str(pathlib.Path.cwd()/'pi/extensions/searxng.ts'),'--provider','mock','--model','fake','--mode','json','-p','Search the web']; r=subprocess.run(cmd,capture_output=True,text=True,timeout=75); print('EXIT',r.returncode); print('STDERR',r.stderr); assert r.returncode==0; events=[json.loads(l) for l in r.stdout.splitlines() if l.startswith('{')]; ends=[e for e in events if e.get('type')=='tool_execution_end' and e.get('toolName')=='searxng_search']; assert ends and not ends[0]['isError']; content=json.loads(ends[0]['result']['content'][0]['text']); assert content['results']; print('PI REAL SEARCH RESULTS',len(content['results']))
s.shutdown()
