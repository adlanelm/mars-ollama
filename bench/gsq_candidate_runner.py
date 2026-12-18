#!/usr/bin/env python3
"""Cooperative, disposable GSQ trial; polling is not GPU admission control."""
import base64, datetime, io, json, os, re, subprocess, threading, time, urllib.request
from PIL import Image, ImageDraw, ImageFont
import gsq_activity_guard as activity

kind='qwen4'; ctx=393216; ngl='38'; name='context-max-probe'; port='18099'; image='ghcr.io/mostlygeek/llama-swap:v279-vulkan-b12973'; base='http://127.0.0.1:'+port
root='/models/'; models={'qwen4':'ISTA-DASLab/Qwen4-35B-A3B-GSQ-RCO-GGUF/Qwen4-35B-A3B-GSQ-RCO-IQ3_XXS-00001-of-00002.gguf'}
a=['docker','run','-d','--name',name,'--memory','20g','--memory-swap','20g','--cpus','8','--device','/dev/dri/card1:/dev/dri/card0','--device','/dev/dri/renderD128:/dev/dri/renderD128','--device','/dev/kfd:/dev/kfd','-v','/home/adlan/llm/models:/models:ro','-p','127.0.0.1:18099:18099','--entrypoint','/app/llama-server',image,'--host','0.0.0.0','--port',port,'-m',root+models[kind],'-c',str(ctx),'-fa','on','-ctk','q8_0','-ctv','q8_0','-np','1','-t','8','-cram','0','--jinja','--no-webui']
if kind=='qwen4': a+=['--mmproj',root+'ISTA-DASLab/Qwen4-35B-A3B-GSQ-RCO-GGUF/mmproj-Qwen4-35B-A3B-BF16.gguf','--no-mmproj-offload','--ple',root+'ISTA-DASLab/Qwen4-35B-A3B-GSQ-RCO-GGUF/ngram/Qwen4-35B-A3B-ngram-Q8_0.gguf','-ngl','99','--n-cpu-moe',ngl,'--fit','off','-b','512','-ub','512','-lm','mmap','--lazy-mode','on','-ot','per_layer_token_embd=CPU','--spec-type','draft-mtp','--spec-draft-n-max','2']
if kind=='inkling': a+=['--lora',root+'harness-hub/Inkling-2-Mini-pi-adapted-GGUF/Inkling-2-Mini-pi-adapted-lora-F16.gguf','--fit','off','-ngl','99','--n-cpu-moe','6','--no-op-offload','-ub','256','-lm','dio']
guard_seconds=1100
start=time.time(); stamp=datetime.datetime.now(datetime.timezone.utc).isoformat(); stop=threading.Event(); stats={'max_vram':0,'max_gtt':0,'min_available':1e30,'max_psi':0,'max_swap_used':0,'swap_in_pages':0,'swap_out_pages':0,'samples':0,'abort':None,'max_model_swap':0}
def guard():
 last=0; prev=None; busy=0; history=[]; swap_history=[]; pid=None
 while not stop.is_set():
  try:
   v=int(open('/sys/class/drm/card1/device/mem_info_vram_used').read()); g=int(open('/sys/class/drm/card1/device/mem_info_gtt_used').read()); m=int(next(x.split()[1] for x in open('/proc/meminfo') if x.startswith('MemAvailable:')))*1024; psi=float(open('/proc/pressure/memory').readline().split('avg10=')[1].split()[0]); stats['max_vram']=max(v,stats['max_vram']); stats['max_gtt']=max(g,stats['max_gtt']); stats['min_available']=min(m,stats['min_available']); stats['max_psi']=max(psi,stats['max_psi']); stats['samples']+=1
   vm=dict(line.split() for line in open('/proc/vmstat') if line.startswith(('pswpin ','pswpout '))); now=time.monotonic(); cur=(int(vm['pswpin']),int(vm['pswpout']),now); mem=dict((line.split(':')[0],int(line.split()[1])*1024) for line in open('/proc/meminfo') if line.startswith(('SwapTotal:','SwapFree:'))); stats['max_swap_used']=max(stats['max_swap_used'],mem['SwapTotal']-mem['SwapFree']);
   if prev:
    di=cur[0]-prev[0]; do=cur[1]-prev[1]; stats['swap_in_pages']+=di; stats['swap_out_pages']+=do; busy=busy+1 if (di+do)/(cur[2]-prev[2])>128 else 0
   prev=cur; history.append(cur); history[:]=[x for x in history if cur[2]-x[2]<=10]
   if pid is None:
    pid=int(subprocess.check_output(['docker','inspect','-f','{{.State.Pid}}',name],text=True,timeout=3).strip())
    if pid<=0: raise RuntimeError('cannot identify model PID')
    try: print('SMAPS_ROLLUP',open(f'/proc/{pid}/smaps_rollup').read(),flush=True)
    except (OSError, PermissionError) as e: print('SMAPS_UNAVAILABLE',str(e),flush=True)
   status=open(f'/proc/{pid}/status').read()
   swap_line=next((x for x in status.splitlines() if x.startswith('VmSwap:')),None)
   if swap_line is None: raise RuntimeError('model VmSwap unavailable')
   model_swap=int(swap_line.split()[1])*1024; stats['max_model_swap']=max(model_swap,stats['max_model_swap'])
   swap_history.append((now,model_swap)); swap_history[:]=[x for x in swap_history if now-x[0]<=10]
   if model_swap>512*2**20 or (swap_history and model_swap-swap_history[0][1]>64*2**20 and (m<12*2**30 or psi>5)): raise RuntimeError('model VmSwap growth')
   traffic=(cur[0]-history[0][0]+cur[1]-history[0][1])*os.sysconf('SC_PAGE_SIZE') if history else 0
   # Moderate swap is allowed; bound sustained high system-wide traffic below.
   if history and cur[2]-history[0][2]>=8 and traffic>1024*2**20: raise RuntimeError('severe sustained system swap traffic')
   print('SAMPLE',json.dumps({'time':now,'pid':pid,'model_swap':model_swap,'swap_in_pages':di if prev and stats['samples']>1 else 0,'swap_out_pages':do if prev and stats['samples']>1 else 0,'available':m,'psi':psi,'vram':v,'gtt':g}),flush=True)
   if v>15*2**30 or g>10*2**30 or m<8*2**30 or psi>10: raise RuntimeError(f'resource threshold: VRAM={v/2**30:.3f}, GTT={g/2**30:.3f}, available={m/2**30:.3f}, PSI={psi}')
   if time.time()-last>3:
    activity.check_activity()
    last=time.time(); r=json.load(urllib.request.urlopen('http://127.0.0.1:11434/running',timeout=2)); names={x['model'] for x in r['running']};
    if names-{'bge-reranker-v2-m3','snowflake-arctic-embed2'}: raise RuntimeError('production model activity: '+str(names))
    logs=subprocess.run(['docker','logs','--since',stamp,'llama-swap'],capture_output=True,text=True,timeout=3); text=logs.stdout+logs.stderr
    if '"POST ' in text: raise RuntimeError('production POST detected')
   if time.time()-start>guard_seconds: raise RuntimeError('trial time limit')
  except Exception as e:
   stats['abort']=str(e); print('ABORT',e,flush=True); subprocess.run(['docker','kill',name],capture_output=True,timeout=10); return
  stop.wait(.5)

def docling_read_only_log(line):
    # Only the deployed proxy's constant health handler and the observed 404
    # model-list probe are known read-only. Unknown log entries fail closed.
    return bool(re.fullmatch(
        r'INFO: +[0-9.]+:[0-9]+ - "GET (?:/health HTTP/1\.[01]" 200 OK|/v1/models HTTP/1\.[01]" 404 Not Found)',
        line))


def check_docling_quiet():
    state = json.loads(activity.docker('inspect', 'docling-proxy'))[0]['State']
    if not state['Running'] or state['Paused'] or state['Restarting']:
        raise RuntimeError('Docling not running unpaused')
    top = activity.docker('top', 'docling-proxy', '-eo', 'pid,args').splitlines()
    if len(top) != 2 or 'python -m docling_proxy' not in top[1]:
        raise RuntimeError('unexpected Docling processes')
    # A connection or unfinished persisted task may indicate work. These are
    # snapshots, not an admission lock or a complete in-memory job inventory.
    script = '''import glob,json
for p in glob.glob('/proc/net/tcp*'):
 for line in open(p).read().splitlines()[1:]:
  if line.split()[3] == '01': raise SystemExit('established Docling connection')
for p in glob.glob('/var/lib/docling-output/**/manifest.json',recursive=True):
 m=json.load(open(p))
 if m.get('status') not in ('success','failure','completed','failed'): raise SystemExit('unfinished task '+p)
'''
    subprocess.run(['docker','exec','docling-proxy','python','-c',script], check=True, timeout=15)
    logs = subprocess.run(['docker','logs','--since','1m','docling-proxy'], capture_output=True, text=True, check=True, timeout=10)
    for line in (logs.stdout + logs.stderr).splitlines():
        if line.strip() and not docling_read_only_log(line):
            raise RuntimeError('unrecognized recent Docling log: ' + line)


def quiet_before_pause():
    activity.check_llama()
    activity.check_comfy()
    check_docling_quiet()


def post(body):
    req=urllib.request.Request(base+'/v1/chat/completions',data=json.dumps(body).encode(),headers={'Content-Type':'application/json'})
    return json.load(urllib.request.urlopen(req,timeout=400))


def case(label, messages, **extra):
    if stats['abort']: raise RuntimeError(stats['abort'])
    activity.check_activity()
    result=post(dict(max_tokens=800,temperature=0,chat_template_kwargs={'enable_thinking':False},cache_prompt=False,messages=messages,**extra))
    print('CASE',label,json.dumps(result),flush=True)
    if stats['abort']: raise RuntimeError(stats['abort'])
    return result['choices'][0]['message']


def trials():
    tools=[{'type':'function','function':{'name':'get_weather','description':'Get current weather for a city','parameters':{'type':'object','properties':{'city':{'type':'string'},'unit':{'type':'string','enum':['celsius','fahrenheit']}},'required':['city','unit']}}}]
    user={'role':'user','content':'What is the current weather in Stockholm? Use celsius and call the weather tool.'}
    msg=case('tool_call',[user],tools=tools,tool_choice='auto')
    calls=msg.get('tool_calls') or []
    if len(calls)!=1 or calls[0]['function']['name']!='get_weather' or json.loads(calls[0]['function']['arguments'])!={'city':'Stockholm','unit':'celsius'}: raise RuntimeError('incorrect tool call')
    result=case('tool_result',[user,msg,{'role':'tool','tool_call_id':calls[0]['id'],'content':'Stockholm: 17 degrees celsius and sunny.'}],tools=tools)
    answer=result.get('content') or ''
    if '17' not in answer or 'sunny' not in answer.lower(): raise RuntimeError('incorrect tool result answer')
    prompt='Implement Python function merge_intervals(intervals) returning merged inclusive integer intervals sorted by start. Do not mutate input. Overlapping intervals merge, but merely adjacent intervals do not. Include code only.'
    code=case('coding',[{'role':'user','content':prompt}]).get('content') or ''
    code=re.sub(r'^```(?:python)?\s*|\s*```$', '', code.strip())
    tests='''\nimport copy\ncases=[([],[]), ([(1,2),(3,4)],[(1,2),(3,4)]), ([(5,8),(1,3),(3,6)],[(1,8)]), ([(2,2),(2,2)],[(2,2)]), ([(-3,-1),(-2,4),(9,9)],[(-3,4),(9,9)])]\nfor value, expected in cases:\n original=copy.deepcopy(value)\n assert [tuple(x) for x in merge_intervals(value)]==expected\n assert value==original\nprint("CODING_TESTS_PASSED")\n'''
    run=subprocess.run(['docker','run','--rm','-i','--network','none','--read-only','--cap-drop','ALL','--security-opt','no-new-privileges','--pids-limit','32','--memory','128m','--cpus','1','--user','65534:65534','--entrypoint','python3','pipeline-kit-tools:check','-I','-'],input=code+tests,text=True,capture_output=True,timeout=20)
    print('CODING_EXEC',run.returncode,run.stdout,run.stderr,flush=True)
    if run.returncode: raise RuntimeError('coding tests failed')
    img=Image.new('RGB',(1000,650),'white'); draw=ImageDraw.Draw(img); font=ImageFont.truetype('/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf',38)
    for i,text in enumerate(['Station     Monday     Tuesday','Alder             12                18','Birch             25                14','Cedar              9                21']): draw.text((40,60+i*110),text,font=font,fill='black')
    data=io.BytesIO(); img.save(data,format='PNG'); url='data:image/png;base64,'+base64.b64encode(data.getvalue()).decode()
    vision=case('vision',[{'role':'user','content':[{'type':'text','text':'Which station has the largest Tuesday value, and what is the total of Monday values?'},{'type':'image_url','image_url':{'url':url}}]}])
    answer=vision.get('content') or ''
    if 'cedar' not in answer.lower() or '46' not in answer: raise RuntimeError('incorrect vision answer')


def run():
    global start, stamp
    thread=None; paused=False; launched=False
    try:
        quiet_before_pause()
        # Do not claim ownership of a pre-existing container.
        if activity.docker('ps','-a','--filter','name=^/'+name+'$','--format','{{.Names}}').strip(): raise RuntimeError('candidate container already exists')
        quiet_before_pause()
        # Mark intent first so a successful pause followed by an exception is restored.
        paused=True
        subprocess.run(['docker','pause','docling-proxy'],check=True,timeout=15)
        activity.check_activity()
        start=time.time(); stamp=datetime.datetime.now(datetime.timezone.utc).isoformat()
        print('COMMAND',json.dumps(a),flush=True)
        # Mark ownership before run to clean up even if the CLI times out.
        launched=True
        subprocess.run(a,check=True,timeout=30)
        thread=threading.Thread(target=guard,daemon=True); thread.start()
        for i in range(360):
            if stats['abort']: raise RuntimeError(stats['abort'])
            try:
                if urllib.request.urlopen(base+'/health',timeout=2).status==200: break
            except Exception: time.sleep(1)
        else: raise RuntimeError('startup timeout')
        trials()
    finally:
        stop.set()
        if thread: thread.join(timeout=15)
        try:
            if launched:
                try:
                    out=subprocess.run(['docker','logs',name],capture_output=True,text=True,timeout=15)
                    open('/tmp/ista-gsq-guarded-server.log','w').write(out.stdout+out.stderr)
                finally:
                    subprocess.run(['docker','rm','-f',name],check=True,timeout=20)
        finally:
            if paused:
                state=json.loads(activity.docker('inspect','docling-proxy'))[0]['State']
                if state['Paused']: subprocess.run(['docker','unpause','docling-proxy'],check=True,timeout=15)
                state=json.loads(activity.docker('inspect','docling-proxy'))[0]['State']
                if not state['Running'] or state['Paused'] or state['Restarting']: raise RuntimeError('Docling restoration failed')
        print('PEAKS',json.dumps(stats),flush=True)


if __name__ == '__main__':
    import signal
    def interrupted(signum, frame): raise RuntimeError(f'interrupted by signal {signum}')
    signal.signal(signal.SIGTERM, interrupted)
    signal.signal(signal.SIGHUP, interrupted)
    run()
