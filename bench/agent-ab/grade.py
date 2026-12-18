import json, os, subprocess, sys, glob
H=os.path.dirname(os.path.abspath(__file__)); B=os.environ.get('OUT', os.getcwd()+'/agent-ab-out')
for d in sorted(glob.glob(B+'/runs/*')):
    id=os.path.basename(d); ev=[]
    for l in open(d+'/out.jsonl'):
        try: ev.append(json.loads(l))
        except: pass
    if id.startswith('pi'):
        tools=[e['toolName'] for e in ev if e.get('type')=='tool_execution_start']
        final=''
        for e in ev:
            if e.get('type')=='agent_end':
                for m in e.get('messages',[]):
                    if m.get('role')=='assistant':
                        final=' '.join(c.get('text','') for c in m.get('content',[]) if c.get('type')=='text') or final
    else:
        tools=[e['part']['tool'] for e in ev if e.get('type')=='tool_use']
        # OpenCode 2.5 wraps MCP tools in a code-mode 'execute' tool: count calls into tools.searxng
        tools+=['searxng(execute)' for e in ev if e.get('type')=='tool_use' and 'tools.searxng.search(' in json.dumps(e['part']['state'].get('input'))]
        texts=[e['part'].get('text','') for e in ev if e.get('type')=='text']
        final=texts[-1] if texts else ''
    ts=[e.get('timestamp') for e in ev if isinstance(e.get('timestamp'),(int,float))]
    res={'id':id,'events':len(ev),'tools':len(tools),'toolset':sorted(set(tools))}
    if id.endswith('code'):
        w=d+'/w'
        vis=subprocess.run([sys.executable,'-m','unittest'],cwd=w,capture_output=True,text=True).stderr.strip().splitlines()[-1:]
        hid=subprocess.run([sys.executable,H+'/hidden_test.py',w],capture_output=True,text=True).stderr.strip().splitlines()
        tests_changed=subprocess.run(['bash','-c','r=$(mktemp -d); "$0"/mkproj.sh $r/p && diff -r -x __pycache__ $r/p/tests "$1"/tests; x=$?; rm -rf $r; exit $x',H,w]).returncode!=0
        res|={'visible':vis,'hidden':[l for l in hid if l.startswith(('OK','FAILED','Ran'))],'tests_modified':tests_changed}
    else:
        res|={'search_used':any('searxng' in t or 'search' in t for t in tools),'answer':final.strip()[:80]}
    print(json.dumps(res))
