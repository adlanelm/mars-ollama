import json,sys,time,urllib.request,subprocess,os
name='qwen4-opt-probe'; ngl,ctx,b,ub,mtp=sys.argv[1:]; image='ghcr.io/mostlygeek/llama-swap:v279-vulkan-b12973'; model='/models/unsloth/Qwen4-35B-A3B-GGUF/UD-Q4_K_XL/Qwen4-35B-A3B-UD-Q4_K_XL-00001-of-00002.gguf'
a=['docker','run','-d','--name',name,'--memory','20g','--memory-swap','20g','--cpus','8','--device','/dev/dri/card1:/dev/dri/card0','--device','/dev/dri/renderD128:/dev/dri/renderD128','--device','/dev/kfd:/dev/kfd','-v','/home/adlan/llm/models:/models:ro','-p','127.0.0.1:18099:18099','--entrypoint','/app/llama-server',image,'--host','0.0.0.0','--port','18099','-m',model,'-ngl',ngl,'--fit','off','-c',ctx,'-b',b,'-ub',ub,'-np','1','-t','8','-lm','mmap','--lazy-mode','on','-ot','per_layer_token_embd=CPU','-fa','on','-ctk','q8_0','-ctv','q8_0','-cram','0','--no-webui','-lv','4']
if mtp=='yes': a+=['--spec-type','draft-mtp','--spec-draft-n-max','2']
print('COMMAND',json.dumps(a),flush=True)
try:
 subprocess.run(a,check=True)
 for i in range(360):
  try:
   with urllib.request.urlopen('http://127.0.0.1:18099/health',timeout=2) as r:
    if r.status==200: break
  except Exception: pass
  p=subprocess.run(['docker','inspect','-f','{{.State.Running}}',name],capture_output=True,text=True)
  if p.stdout.strip()!='true': raise RuntimeError('container exited during startup')
  time.sleep(1)
 else: raise TimeoutError('startup')
 paragraph='A database transaction updates an account balance and records an audit event. The system uses optimistic concurrency control, retries failed transactions with bounded exponential backoff, and publishes notifications only after the transaction commits. Engineers must consider duplicate requests, process crashes, and concurrent writers. '
 prompt=('Review this engineering design and explain its failure modes, tradeoffs, and concrete mitigations. Give a numbered list with examples.\n\n'+paragraph*24)
 body=json.dumps({'messages':[{'role':'user','content':prompt}], 'max_tokens':160,'temperature':0,'chat_template_kwargs':{'enable_thinking':False},'cache_prompt':False}).encode()
 req=urllib.request.Request('http://127.0.0.1:18099/v1/chat/completions',data=body,headers={'Content-Type':'application/json'})
 with urllib.request.urlopen(req,timeout=300) as r: print('RESPONSE',r.read().decode(),flush=True)
 print('VRAM_GIB',int(open('/sys/class/drm/card1/device/mem_info_vram_used').read())/2**30,flush=True)
 print('STATS',subprocess.run(['docker','stats','--no-stream',name],capture_output=True,text=True).stdout,flush=True)
finally:
 r=subprocess.run(['docker','logs',name],capture_output=True,text=True); print('LOGS',r.stdout+r.stderr,flush=True)
 subprocess.run(['docker','rm','-f',name],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
