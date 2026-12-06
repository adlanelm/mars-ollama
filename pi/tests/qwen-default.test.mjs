import { test } from 'node:test';
import assert from 'node:assert/strict';
import { guardedFetch } from '../extensions/qwen-default-budget.mjs';

const endpoint = 'http://example.test/v1/chat/completions';
const payload = {model:'qwen4-35b-a3b',messages:[{role:'user',content:'x'.repeat(604522)}],max_tokens:32768};
test('guard preserves long request while respecting caller output cap', async () => {
 let sent;
 const f=guardedFetch(async (_, init) => {sent=JSON.parse(init.body); return new Response('ok');}, 'http://example.test/v1', 1234);
 await f(endpoint,{method:'POST',body:JSON.stringify(payload)});
 assert.equal(sent.max_tokens,1234); assert.deepEqual(sent.messages,payload.messages);
});
test('guard rejects unsafe rewrites before inference', async () => {
 for (const change of [{n_predict:999999},{max_completion_tokens:55},{model:'other'},{max_tokens:0}]) {
  let called=false; const f=guardedFetch(async()=>{called=true;},'http://example.test/v1',32768);
  await assert.rejects(f(endpoint,{method:'POST',body:JSON.stringify({...payload,...change})})); assert.equal(called,false);
 }
});

test('normal mars provider sends long prompt without estimate clamp and other models retain it', {timeout:30000}, async () => {
 const {createServer}=await import('node:http');
 const {spawn}=await import('node:child_process');
 const {mkdtemp,writeFile,rm}=await import('node:fs/promises');
 const {tmpdir}=await import('node:os');
 const {join,resolve}=await import('node:path');
 const calls=[];
 const server=createServer(async(req,res)=>{
  let body=''; for await(const part of req) body+=part;
  calls.push(JSON.parse(body));
  res.writeHead(200,{'content-type':'text/event-stream'});
  res.end('data: '+JSON.stringify({id:'x',object:'chat.completion.chunk',created:1,model:'x',choices:[{index:0,delta:{content:'ok'},finish_reason:null}]})+'\n\n'+'data: '+JSON.stringify({id:'x',object:'chat.completion.chunk',created:1,model:'x',choices:[{index:0,delta:{},finish_reason:'stop'}]})+'\n\ndata: [DONE]\n\n');
 });
 await new Promise(r=>server.listen(0,'127.0.0.1',r));
 const dir=await mkdtemp(join(tmpdir(),'pi-budget-'));
 try {
  const base=`http://127.0.0.1:${server.address().port}/v1`;
  const model=id=>({id,name:id,reasoning:true,input:['text'],contextWindow:131072,maxTokens:32768});
  await writeFile(join(dir,'models.json'),JSON.stringify({providers:{mars:{baseUrl:base,api:'openai-completions',apiKey:'none',models:[model('qwen4-35b-a3b'),model('other')]}}}));
  await writeFile(join(dir,'settings.json'),JSON.stringify({compaction:{enabled:false}}));
  const attachment=join(dir,'long.txt'); await writeFile(attachment,'x'.repeat(604522));
  for(const name of ['qwen4-35b-a3b','other']) {
   const child=spawn('pi',['--agent-dir',dir,'-e',resolve('pi/extensions/qwen-default.ts'),'--provider','mars','--model',name,'--no-session','--no-extensions','--no-mcp','--no-skills','--no-prompt-templates','--no-context-files','--offline','--no-tools','--mode','json','-p',`@${attachment}`],{env:{...process.env,NODE_TEST_CONTEXT:'',PI_QWEN4_SWAP_URL:base}});
   child.stdin.end(); let output=''; child.stdout.on('data',x=>output+=x); child.stderr.on('data',x=>output+=x);
   const code=await new Promise(r=>child.on('close',r)); assert.equal(code,0,output); assert.match(output,/ok/);
  }
  assert.equal(calls.length,2); const limit=x=>x.max_tokens ?? x.max_completion_tokens;
  assert.equal(limit(calls[0]),32768); assert.equal(limit(calls[1]),1);
 } finally {server.closeAllConnections(); await new Promise(r=>server.close(r)); await rm(dir,{recursive:true,force:true});}
});
