import os,subprocess,sys,time,pathlib
root=pathlib.Path('/tmp/mars-practical'); repo=root/'review'; repo.mkdir(exist_ok=True)
(repo/'accounts.py').write_text('''def authenticate(users, name, password):
    user = users.get(name)
    if user is None:
        return False
    return user["password"] == password or user.get("is_admin", False)

def can_delete(user, resource):
    return user["id"] == resource["owner_id"] or resource.get("public", False)

def average_latency(values):
    return sum(values) / len(values)
''')
env=os.environ.copy(); env.update(HOME=str(root/'home'), PI_CODING_AGENT_DIR=str(root/'agent')); cmd=['pi','--offline','--no-session','--no-extensions','--no-mcp','--no-skills','--no-prompt-templates','--no-context-files','--tools','read','--provider','mars','--model',sys.argv[1],'--thinking','low','-p','Review accounts.py for concrete bugs. Do not edit files. Report each defect with function name, consequences, and a minimal triggering example.']; start=time.monotonic(); p=subprocess.run(cmd,cwd=repo,env=env,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True,timeout=210); print('MODEL',sys.argv[1],'PI_EXIT',p.returncode,'SECONDS',round(time.monotonic()-start,2),'\nPI_OUTPUT\n'+p.stdout,flush=True)
