import os,subprocess,sys,time,pathlib
root=pathlib.Path('/tmp/mars-practical'); repo=root/'retrieval'; repo.mkdir(exist_ok=True)
for i in range(8):
 lines=[f'Operations entry {i:02d}-{j:04d}: routine telemetry batch, no escalation; owner team-{(i+j)%17:02d}.\n' for j in range(350)]
 if i==5: lines[173]='Operations entry 05-0173: for incident HELIX-482, the recovery passphrase is violet-river-731 and the responsible team is Atlas.\n'
 (repo/f'ops-{i:02d}.txt').write_text(''.join(lines))
env=os.environ.copy(); env.update(HOME=str(root/'home'), PI_CODING_AGENT_DIR=str(root/'agent')); cmd=['pi','--offline','--no-session','--no-extensions','--no-mcp','--no-skills','--no-prompt-templates','--no-context-files','--tools','read,grep,find,ls','--provider','mars','--model',sys.argv[1],'--thinking','low','-p','Find incident HELIX-482 in the repository. Report its recovery passphrase, responsible team, and filename. Do not edit files.']; start=time.monotonic(); p=subprocess.run(cmd,cwd=repo,env=env,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True,timeout=210); print('MODEL',sys.argv[1],'PI_EXIT',p.returncode,'SECONDS',round(time.monotonic()-start,2),'TOTAL_BYTES',sum(x.stat().st_size for x in repo.glob('*.txt')),'\nPI_OUTPUT\n'+p.stdout,flush=True)
