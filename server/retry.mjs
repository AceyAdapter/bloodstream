// From the root after make build: node server/retry.mjs. Loopback only.
import assert from 'node:assert/strict'
import {spawn,spawnSync} from 'node:child_process'
import {once} from 'node:events'
import {mkdtempSync,readFileSync,readdirSync,rmSync} from 'node:fs'
import {createServer} from 'node:http'
import {join} from 'node:path'
import {decodeAll,encode} from '@atproto/lex-cbor'
import {CarBufferWriter,CarReader} from '@ipld/car'
import WebSocket,{WebSocketServer} from 'ws'
import {readJournal} from './archive-check.mjs'
import {ordered,synthetic} from './signed-fixture.mjs'

const bin=process.env.BLOODSTREAM_BIN || 'target/bloodstream'
const docs=new Map(),changed=new Map()
const {frames}=await synthetic(docs)
const rotated=await synthetic(changed)
const [a,b]=frames
const body=f=>[...decodeAll(f)][1]
const did=body(a).repo
const ok={did}
let trials=0

// Count every request, including requests for queued frames. A failure must
// leave exactly the verified prefix in the journal, subscriber and key cache.
async function trial(name,batch,steps,{retries=1,accepted=batch.length,single=false}={}) {
  const dir=mkdtempSync(join('target','retry-'))
  const file=join(dir,'journal')
  const calls=[],received=[]
  const server=createServer((req,res)=>{
    const step=steps[calls.length] ?? {status:400}
    calls.push({did:req.url.slice(1),at:performance.now()})
    assert.equal(req.method,'GET')
    if(step.reset) return req.socket.destroy()
    if(step.status===301) res.setHeader('Location','/redirect')
    if(step.after!==undefined) res.setHeader('Retry-After',step.after)
    if(step.short) res.setHeader('Content-Length','20')
    res.statusCode=step.status ?? 200
    res.end(step.short?'x':step.text ?? (res.statusCode===200?JSON.stringify(docs.get(req.url.slice(1))):''))
  })
  const relay=new WebSocketServer({server,perMessageDeflate:false})
  const connection=once(relay,'connection')
  let connections=0
  relay.on('connection',()=>connections++)
  server.listen(0,'127.0.0.1')
  await once(server,'listening')
  const port=String(server.address().port)
  const child=spawn(bin,['serve','--local',port,'--port','0','--verify','--reconnect',
    '--lookup-workers','32','--archive',file,'--init-resume','--key-cache',dir,'--count',String(batch.length),
    ...(retries===null?[]:['--lookup-retries',String(retries)])],
    {timeout:12000,env:single?{...process.env,BLOOD_THREADS:'1'}:process.env})
  const done=once(child,'close')
  const ready=Promise.withResolvers()
  let log='',subscriber
  child.stderr.setEncoding('utf8').on('data',s=>{
    log+=s
    const url=log.match(/^ws:\/\/127\.0\.0\.1:\d+\/[^\n]+\n/m)
    if(url) ready.resolve(url[0].trimEnd())
  })
  try {
    const [url,[socket]]=await Promise.race([Promise.all([ready.promise,connection]),
      done.then(()=>{throw Error(`${name}: early shutdown: ${log}`)})])
    subscriber=new WebSocket(url)
    subscriber.on('message',row=>received.push(row))
    const closed=once(subscriber,'close')
    await once(subscriber,'open')
    for(const f of batch) socket.send(f)
    const [code]=await done
    const detail=`${name}: ${log}`
    assert.equal(code,accepted===batch.length?0:1,detail)
    assert.equal((await closed)[0],1000,detail)
    assert.equal(connections,1,detail)
    assert.deepEqual(calls.map(c=>c.did),steps.map(s=>s.did ?? did),detail)
    for(const [i,{wait}] of steps.entries()) {
      if(wait) assert(calls[i+1].at-calls[i].at>=wait,`${name}: retry before ${wait}ms`)
    }
    if(code) assert(log.includes(`rejected frame ${accepted+1},`),detail)
    const journal=readJournal(file,`ws://127.0.0.1:${port}/xrpc/com.atproto.sync.subscribeRepos`)
    const prefix=batch.slice(0,accepted).map(body)
    assert.deepEqual(journal.map(tx=>[tx.position,tx.did]),prefix.map(b=>[b.seq,b.repo??b.did]),detail)
    assert.equal(received.length,accepted,detail)
    for(const [i,tx] of journal.entries()) {
      assert.equal(tx.events.length,1,detail)
      assert(received[i].equals(tx.events[0].row),detail)
    }
    const saved=new Set(prefix.filter(b=>b.repo).map(b=>`local-${port}-${b.repo}`))
    assert.deepEqual(readdirSync(dir).sort(),['journal',...saved].sort(),detail)
    trials++
    if(saved.has(`local-${port}-${did}`)) {
      return JSON.parse(readFileSync(join(dir,`local-${port}-${did}`)).subarray(64,-32))
    }
  } finally {
    subscriber?.terminate()
    for(const socket of relay.clients) socket.terminate()
    if(child.exitCode===null && child.signalCode===null) child.kill()
    await done
    relay.close()
    server.closeAllConnections()
    server.close()
    rmSync(dir,{recursive:true,force:true})
  }
}

for(const args of [
  ['--lookup-retries','0'],['--lookup-retries','1'],['--verify','--lookup-retries'],
  ['--verify','--lookup-retries','0','--lookup-retries','1'],
  ...['-1','+1','4','1.0','x',''].map(n=>['--verify','--lookup-retries',n])
]) {
  const p=spawnSync(bin,['serve','--local','1','--port','0',...args],{timeout:2000})
  assert.equal(p.status,2,args.join(' '))
}
for(const retries of [null,0]) {
  await trial(`disabled ${retries}`,[a],[{status:429,after:'0'}],{retries,accepted:0})
}

// Ten cold identities would ordinarily span both forked and bulk lookups.
// Hold later frames behind a throttle, even on one runtime thread.
const burst=[a,b]
for(let offset=2;offset<=8;offset+=2) burst.push(...(await synthetic(docs,{offset})).frames.slice(0,2))
const cold=burst.map(f=>({did:body(f).repo}))
await trial('throttle then success',ordered(...burst,frames[2]),
  [{status:429,after:'2',wait:2000},...cold],{single:true})
await trial('seventh identity throttled',ordered(...burst),[...cold.slice(0,6),
  {...cold[6],status:429,wait:1000},{...cold[6],status:429}],{accepted:6})
await trial('budget exhausted',ordered(...burst),[ok,
  {...cold[1],status:502,wait:250},{...cold[1],status:504,wait:500},{...cold[1],status:503}],
  {accepted:1,retries:2})
await trial('three retries',[a],[{reset:true,wait:250},{status:502,wait:500},{status:504,wait:1000},
  {text:JSON.stringify(docs.get(did)).padEnd(65536)}],{retries:3})

// A cached key mismatch allows one fresh lookup, with its own transport
// retries. A fresh signature mismatch must terminate that lookup.
const rotation=ordered(a,rotated.frames[2],rotated.frames[4])
const newKey={text:JSON.stringify(changed.get(did))}
assert.deepEqual(await trial('rotation',rotation,[ok,{status:503,after:'1',wait:1000},newKey]),changed.get(did))
assert.deepEqual(await trial('wrong refresh',rotation,[ok,{status:502,wait:250},ok],
  {retries:3,accepted:1}),docs.get(did))

// A #sync bypasses the commit hint. The identity notice forces it to
// resolve the key again before confirming the unchanged signed commit.
const {time,rev,blocks,commit}=body(a)
const car=await CarReader.fromBytes(blocks)
const writer=CarBufferWriter.createWriter(new ArrayBuffer(2048),{roots:[commit]})
writer.write(await car.get(commit))
const control=(t,extra={})=>Buffer.concat([encode({op:1,t}),encode({did,time,seq:1,...extra})])
await trial('direct sync',ordered(a,control('#identity'),control('#sync',{rev,blocks:writer.close()}),frames[2]),
  [ok,{status:503,after:'0',wait:250},ok])

for(const after of ['6','18446744073709551616','+1','bad','', ['0','60'],'Thu, 01 Jan 2099 00:00:00 GMT']) {
  await trial(`invalid or long delay ${after}`,ordered(a,b),[{status:429,after}],{retries:3,accepted:0})
}
const invalidKey=structuredClone(docs.get(did))
invalidKey.verificationMethod[0].publicKeyMultibase='z0'
for(const step of [
  ...[301,401,403,404,500].map(status=>({status})),
  {status:503,after:'60'},{status:503,after:'-1'},{status:429,after:'60',short:true},
  {text:'{'},{text:JSON.stringify(invalidKey)},newKey,{short:true},
  {text:JSON.stringify(docs.get(did)).padEnd(65537)}
]) await trial('terminal failure',ordered(a,b),[step],{retries:3,accepted:0})
await trial('malformed frame',[Buffer.of(0xff),a],[],{accepted:0})
console.log(`Identity retries: ${trials} loopback trials passed, including backoff, rotation, sync and ordered rejection.`)
