// From the root after make build: node server/adaptive.mjs. Loopback only.
import assert from 'node:assert/strict'
import {spawn,spawnSync} from 'node:child_process'
import {once} from 'node:events'
import {mkdtempSync,readdirSync,rmSync} from 'node:fs'
import {createServer} from 'node:http'
import {join} from 'node:path'
import {decodeAll,encode} from '@atproto/lex-cbor'
import {CarBufferWriter,CarReader} from '@ipld/car'
import WebSocket,{WebSocketServer} from 'ws'
import {readJournal} from './archive-check.mjs'
import {ordered,synthetic} from './signed-fixture.mjs'

const bin=process.env.BLOODSTREAM_BIN || 'target/bloodstream'
const docs=new Map(),rotated=new Map()
const {frames}=await synthetic(docs)
const rotation=await synthetic(rotated)
const cold=frames.slice(0,2)
for(let offset=2;offset<16;offset+=2) cold.push(...(await synthetic(docs,{offset})).frames.slice(0,2))
const body=f=>[...decodeAll(f)][1]
const ids=cold.map(f=>body(f).repo)
const [a,b]=ids
let trials=0

// Resolve by DID, never by arrival order. Capture the *head* send time so
// an early retry cannot hide behind a slow response body.
async function trial(name,input,reply,{workers=3,retries,accepted=input.length,single=false,drops=0}={}) {
  const batch=ordered(...input)
  const dir=mkdtempSync(join('target','adaptive-'))
  const journal=join(dir,'journal')
  const calls=[],rows=[],prefix=Promise.withResolvers()
  let active=0,peak=0
  const server=createServer((req,res)=>{
    const did=req.url.slice(1)
    assert.equal(req.method,'GET')
    assert(docs.has(did))
    const n=calls.filter(c=>c.did===did).length+1
    const call={did,n,start:performance.now()}
    calls.push(call)
    peak=Math.max(peak,++active)
    res.once('close',()=>active--)
    const step=reply(did,n) ?? {}
    const send=()=>{
      call.head=performance.now()
      if(step.reset) return req.socket.destroy()
      if(step.after!==undefined) res.setHeader('Retry-After',step.after)
      if(step.short) res.setHeader('Content-Length','20')
      res.statusCode=step.status ?? 200
      res.flushHeaders()
      const finish=()=>{
        call.end=performance.now()
        res.end(step.short?'x':step.text ?? (res.statusCode===200?JSON.stringify(docs.get(did)):''))
      }
      if(step.bodyDelay) setTimeout(finish,step.bodyDelay)
      else finish()
    }
    if(step.prefix) prefix.promise.then(send)
    else setTimeout(send,step.delay ?? 12)
  })
  const relay=new WebSocketServer({noServer:true,perMessageDeflate:false})
  const dials=[]
  server.on('upgrade',(req,socket,head)=>{
    dials.push(performance.now())
    if(dials.length<=drops) return socket.destroy()
    relay.handleUpgrade(req,socket,head,ws=>relay.emit('connection',ws,req))
  })
  const connected=once(relay,'connection')
  let connections=0
  relay.on('connection',()=>connections++)
  server.listen(0,'127.0.0.1')
  await once(server,'listening')
  const port=String(server.address().port)
  const child=spawn(bin,['serve','--local',port,'--port','0','--verify','--reconnect',
    '--adaptive-lookups','--lookup-workers',String(workers),'--count',String(batch.length),
    '--archive',journal,'--init-resume','--key-cache',dir,
    ...(retries===undefined?[]:['--lookup-retries',String(retries)])],
    {timeout:12000,env:single?{...process.env,BLOOD_THREADS:'1'}:process.env})
  const done=once(child,'close'),listening=Promise.withResolvers()
  let log='',reader
  child.stderr.setEncoding('utf8').on('data',part=>{
    log+=part
    const url=log.match(/^ws:\/\/127\.0\.0\.1:\d+\/[^\n]+\n/m)
    if(url) listening.resolve(url[0].trimEnd())
  })
  try {
    const [url,[socket]]=await Promise.race([Promise.all([listening.promise,connected]),
      done.then(()=>{throw Error(`${name}: early shutdown: ${log}`)})])
    reader=new WebSocket(url)
    const closed=once(reader,'close')
    reader.on('message',row=>{rows.push(row);prefix.resolve()})
    await once(reader,'open')
    for(const f of batch) socket.send(f)
    const [code]=await done
    const detail=`${name}: ${log}\n${JSON.stringify(calls)}`
    assert.equal(code,accepted===batch.length?0:1,detail)
    assert.equal((await closed)[0],1000,detail)
    assert.equal(connections,1,detail)
    assert.equal(dials.length,1+drops,detail)
    for(let i=0;i<drops;i++) assert(dials[i+1]-dials[i]>=250*2**i,detail)
    assert(peak<=workers,detail)
    if(code) assert(log.includes(`rejected frame ${accepted+1},`),detail)
    const tx=readJournal(journal,`ws://127.0.0.1:${port}/xrpc/com.atproto.sync.subscribeRepos`)
    const verified=batch.slice(0,accepted).map(body)
    assert.deepEqual(tx.map(t=>[t.position,t.did]),verified.map(v=>[v.seq,v.repo??v.did]),detail)
    assert.deepEqual(rows,tx.flatMap(t=>t.events.map(e=>e.row)),detail)
    const saved=new Set(verified.filter(v=>v.repo).map(v=>`local-${port}-${v.repo}`))
    assert.deepEqual(readdirSync(dir).sort(),['journal',...saved].sort(),detail)
    trials++
    return {calls,peak,forDid:did=>calls.filter(c=>c.did===did)}
  } finally {
    reader?.terminate()
    for(const s of relay.clients) s.terminate()
    if(child.exitCode===null && child.signalCode===null) child.kill()
    await done
    relay.close()
    server.closeAllConnections()
    server.close()
    rmSync(dir,{recursive:true,force:true})
  }
}

for(const args of [['--adaptive-lookups'],['--verify','--adaptive-lookups','--adaptive-lookups'],
  ['--verify','--adaptive-lookups','--lookup-retries','4'],['--verify','--adaptive-lookups','--lookup-workers','65']]) {
  const p=spawnSync(bin,['serve','--local','1','--port','0',...args],{timeout:2000})
  assert.equal(p.status,2,args.join(' '))
}

// The second request is deliberately held until the first event is visible.
// Adjacent changes for the same repository share one validated document.
const burst=await trial('prefix and dedup',[cold[0],cold[1],frames[2],...cold.slice(2)],
  did=>did===b?{prefix:true}:{delay:35})
assert(burst.peak>=2)
assert.deepEqual(burst.calls.map(c=>c.did).sort(),[...ids].sort())

// A 503 would wake the first job after 250ms. A different DID's 429 must
// postpone it (including while that 429's body is still arriving), then
// admit just one probe before allowing parallel lookups again.
const limited=await trial('shared cooldown',cold,(did,n)=>{
  if(n===1 && did===a) return {status:503,delay:25}
  if(n===1 && did===b) return {status:429,after:'2',delay:65,bodyDelay:400}
  return {delay:45}
},{workers:2,retries:1})
assert.equal(limited.peak,2)
assert.equal(limited.calls.length,ids.length+2)
const after=limited.forDid(b)[0].head
const resumed=limited.calls.slice(2)
assert(resumed.every(c=>c.start-after>=2000),'cooldown bypassed by sibling retry or fresh lookup')
assert(resumed[1].start>=resumed[0].end,'multiple simultaneous probes after throttle')
assert(resumed.some((c,i)=>i>1 && c.start<resumed[i-1].end),'window failed to recover')

const overlap=await trial('overlapping throttles',cold.slice(0,5),(did,n)=>{
  if(n===1 && did===a) return {status:429,delay:25}
  if(n===1 && did===b) return {status:429,after:'1',delay:100}
  if(n===1 && did===ids[2]) return {status:502,delay:150}
  if(n===2) return {delay:80}
})
assert.equal(overlap.calls.length,8)
const floor=Math.max(overlap.forDid(a)[0].head,overlap.forDid(b)[0].head)+1000
assert(overlap.calls.slice(3).every(c=>c.start>=floor),'a newer failure shortened the cooldown')
const again=overlap.calls.filter(c=>c.n===2)
assert.equal(again.length,3)
assert(again[1].start>=again[0].end && again[2].start<again[1].end,'expected one probe then two concurrent retries')

const startup=await trial('initial outage',[cold[0],frames[2],...cold.slice(1,4)],(did,n)=>{
  if(did===a && n===1) return {reset:true}
  if(did===a && n===2) return {status:504}
},{single:true,drops:2})
const attempts=startup.forDid(a)
assert.equal(attempts.length,3)
assert(attempts[1].start-attempts[0].head>=250 && attempts[2].start-attempts[1].head>=500)
assert.equal(startup.calls.length,6)

const failed=await trial('later failure preserves earlier retry',cold,(did,n)=>{
  if(did===a && n===1) return {status:502,delay:20}
  if(did===b) return {status:404,delay:50}
},{accepted:1})
assert.equal(failed.forDid(a).length,2)
assert.equal(failed.forDid(b).length,1)
assert(failed.calls.every(c=>ids.indexOf(c.did)<3))

// An unbounded hint on a later request also prevents resending a pending
// earlier lookup. Neither frame can be authenticated in this case.
const unsafe=await trial('unsafe cooldown',cold,(did,n)=>{
  if(did===a && n===1) return {status:502,delay:25}
  if(did===b) return {status:429,after:'60',delay:80}
},{workers:2,accepted:0})
assert.equal(unsafe.calls.length,2)

const exhausted=await trial('exhaustion',cold,did=>did===b?{status:503}:{delay:35},{accepted:1,retries:1})
assert.equal(exhausted.forDid(b).length,2)
assert(exhausted.calls.every(c=>ids.indexOf(c.did)<3))
const disabled=await trial('explicit zero',cold,()=>({status:429}),{accepted:0,retries:0,workers:1})
assert.equal(disabled.calls.length,1)

for(const step of [{status:429,after:'6'},{status:429,after:['0','3']},{status:503,after:'bad'},
  {status:429,after:'60',short:true},{short:true},{status:500},{status:301},{text:'{'},
  {text:JSON.stringify(rotated.get(b))},{text:' '.repeat(65537)}]) {
  const rejected=await trial('terminal response',cold,did=>did===b?step:{delay:45},{accepted:1,retries:3})
  assert.equal(rejected.forDid(b).length,1)
  assert(rejected.calls.every(c=>ids.indexOf(c.did)<3))
}

// Signature mismatch can cause a synchronous refresh. It must be isolated
// from any suffix speculation, and the fresh document must verify.
const refreshed=await trial('rotation',[cold[0],rotation.frames[2],cold[1]],(did,n)=>{
  if(did===a && n===2) return {status:429,after:'0'}
  if(did===a && n===3) return {text:JSON.stringify(rotated.get(a))}
})
assert.deepEqual(refreshed.calls.map(c=>c.did),[a,a,a,b])
assert(refreshed.calls[2].start-refreshed.calls[1].head>=1000)
const notice=Buffer.concat([encode({op:1,t:'#identity'}),encode({did:a,seq:2,time:body(cold[0]).time})])
const invalidated=await trial('control barrier',[cold[0],notice,frames[2]],()=>({}),{workers:1})
assert.equal(invalidated.calls.length,2)
const {commit,blocks,rev,time}=body(cold[0])
const car=await CarReader.fromBytes(blocks)
const writer=CarBufferWriter.createWriter(new ArrayBuffer(2048),{roots:[commit]})
writer.write(await car.get(commit))
const sync=Buffer.concat([encode({op:1,t:'#sync'}),encode({did:a,time,seq:3,rev,blocks:writer.close()})])
const confirmed=await trial('direct sync',[cold[0],notice,sync,cold[1]],
  (did,n)=>did===a && n===2?{status:503}:undefined)
assert.deepEqual(confirmed.calls.map(c=>c.did),[a,a,a,b])
assert(confirmed.calls[2].start-confirmed.calls[1].head>=250)
console.log(`Adaptive lookups: ${trials} loopback trials passed, including concurrent retries, cooldown, ordered rejection and refresh.`)
