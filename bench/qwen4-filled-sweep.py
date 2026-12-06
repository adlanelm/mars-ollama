import json,sys,time,urllib.request,subprocess,threading,os,datetime
kind=sys.argv[1]; ctx=int(sys.argv[2]); ngl=sys.argv[3]; name='context-max-probe'; port='18099'; image='ghcr.io/mostlygeek/llama-swap:v279-vulkan-b12973'; base='http://127.0.0.1:'+port
root='/models/'; models={'qwen4':'unsloth/Qwen4-35B-A3B-GGUF/UD-Q4_K_XL/Qwen4-35B-A3B-UD-Q4_K_XL-00001-of-00002.gguf','gsq':'ISTA-DASLab/Qwen3.8-27B-GSQ-RCO-GGUF/Qwen3.8-27B-GSQ-RCO-IQ3_S.gguf','inkling':'bartowski/thinkingmachines_Inkling-2-Mini-GGUF/thinkingmachines_Inkling-2-Mini-IQ4_XS.gguf'}
a=['docker','run','-d','--name',name,'--memory','20g','--memory-swap','20g','--cpus','8','--device','/dev/dri/card1:/dev/dri/card0','--device','/dev/dri/renderD128:/dev/dri/renderD128','--device','/dev/kfd:/dev/kfd','-v','/home/adlan/llm/models:/models:ro','-p','127.0.0.1:18099:18099','--entrypoint','/app/llama-server',image,'--host','0.0.0.0','--port',port,'-m',root+models[kind],'-c',str(ctx),'-fa','on','-ctk','q8_0','-ctv','q8_0','-np','1','-t','8','-cram','0','--jinja','--no-webui']
if kind=='qwen4': a+=['--mmproj',root+'unsloth/Qwen4-35B-A3B-GGUF/mmproj-F16.gguf','--no-mmproj-offload','-ngl',ngl,'--fit','off','-b','512','-ub','512','-lm','mmap','--lazy-mode','on','-ot','per_layer_token_embd=CPU','--spec-type','draft-mtp','--spec-draft-n-max','2']
if kind=='gsq': a+=['-ngl','99','--fit','on','-ub','256','-lm','dio']
if kind=='inkling': a+=['--lora',root+'harness-hub/Inkling-2-Mini-pi-adapted-GGUF/Inkling-2-Mini-pi-adapted-lora-F16.gguf','--fit','off','-ngl','99','--n-cpu-moe','6','--no-op-offload','-ub','256','-lm','dio']
print('COMMAND',json.dumps(a),flush=True)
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
    last=time.time(); r=json.load(urllib.request.urlopen('http://127.0.0.1:11434/running',timeout=2)); names={x['model'] for x in r['running']};
    if names-{'bge-reranker-v2-m3','snowflake-arctic-embed2'}: raise RuntimeError('production model activity: '+str(names))
    logs=subprocess.run(['docker','logs','--since',stamp,'llama-swap'],capture_output=True,text=True,timeout=3); text=logs.stdout+logs.stderr
    if '"POST ' in text: raise RuntimeError('production POST detected')
   if time.time()-start>1100: raise RuntimeError('20 minute limit')
  except Exception as e:
   stats['abort']=str(e); print('ABORT',e,flush=True); subprocess.run(['docker','kill',name],capture_output=True,timeout=10); return
  stop.wait(.5)
def post(path,data,timeout=120):
 req=urllib.request.Request(base+path,data=json.dumps(data).encode(),headers={'Content-Type':'application/json'}); return json.load(urllib.request.urlopen(req,timeout=timeout))
thread=None
try:
 subprocess.run(a,check=True); thread=threading.Thread(target=guard,daemon=True); thread.start()
 for i in range(360):
  if stats['abort']: raise RuntimeError(stats['abort'])
  try:
   if urllib.request.urlopen(base+'/health',timeout=2).status==200: break
  except Exception: time.sleep(1)
 else: raise RuntimeError('startup timeout')
 unit='The archive describes a quiet coastal station, its maintenance schedules, weather records, and ordinary daily operations. '
 tokens=len(post('/tokenize',{'content':unit})['tokens']); n=int(ctx*(.96 if ctx==65536 else .84)/tokens); needle='The archive inventory marker is COBALT-ORCHID-7429. '
 prompt='Read the archive and answer the final question.\n'+unit*(n//2)+needle+unit*(n-n//2)+'\nWhat is the archive inventory marker? Give the marker first, then explain in about 150 words how you found it, and identify what the archive does and does not establish.'
 print('FILL',json.dumps({'unit_tokens':tokens,'repeats':n,'target_context':ctx,'characters':len(prompt),'raw_prompt_tokens':len(post('/tokenize',{'content':prompt},timeout=120)['tokens'])}),flush=True)
 body={'messages':[{'role':'user','content':prompt}],'max_tokens':256,'temperature':0,'chat_template_kwargs':{'enable_thinking':False},'cache_prompt':False}
 res=post('/v1/chat/completions',body,timeout=1000); print('RESPONSE',json.dumps(res),flush=True)
finally:
 stop.set();
 if thread: thread.join(timeout=12)
 print('PEAKS',json.dumps(stats),flush=True)
 out=subprocess.run(['docker','logs',name],capture_output=True,text=True); open('bench/qwen4-sweep-logs/ngl-'+ngl+'-server.log','w').write(out.stdout+out.stderr)
 subprocess.run(['docker','rm','-f',name],capture_output=True)
