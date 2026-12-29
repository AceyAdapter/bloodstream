// All identity, PDS, relay and subscriber sockets are on loopback. Keep a
// repository download open until the unrelated subscriber actually receives
// its data. A serial repair implementation would deadlock this test.
import assert from 'node:assert/strict'
import {once} from 'node:events'
import {spawn,spawnSync} from 'node:child_process'
import {createServer} from 'node:http'
import {mkdtempSync,readFileSync,rmSync,writeFileSync} from 'node:fs'
import {tmpdir} from 'node:os'
import {join} from 'node:path'
import {createHash} from 'node:crypto'
import WebSocket,{WebSocketServer} from 'ws'
import {decodeAll,encode} from '@atproto/lex-cbor'
import {CarBufferReader,CarBufferWriter} from '@ipld/car'
import {ordered,synthetic} from './signed-fixture.mjs'
import {readJournal} from './archive-check.mjs'
import {expectedEvents,expectedMessage} from '../oracle.mjs'

const bin=process.env.BLOODSTREAM_BIN||'target/bloodstream'
const root=mkdtempSync(join(tmpdir(),'isolation-'))
const docs=new Map(),{frames}=await synthetic(docs)
const body=f=>[...decodeAll(f)][1]
const wire=(t,b)=>Buffer.concat([encode({op:1,t}),encode(b)])
const edit=(f,changes)=>wire('#commit',{...body(f),...changes})
const [a,b]=[...docs.keys()],time=body(frames[0]).time
const bad=f=>edit(f,{ops:[]})
const a0=body(frames[0]),a1=body(frames[2])
const car=CarBufferWriter.createWriter(new ArrayBuffer(8192),{roots:[a1.commit]})
const blocks=new Map()
for(const item of [a0,a1])for(const block of CarBufferReader.fromBytes(item.blocks).blocks())blocks.set(String(block.cid),block)
for(const block of blocks.values())car.write(block)
const second=car.close()
const clients=Number(process.env.ISOLATION_CLIENTS||2)
assert(Number.isInteger(clients)&&clients>0&&clients<=1000)
let downloads=[],deny='',onDownload,launches=0
const http=createServer((req,res)=>{
  if(req.url.startsWith('/xrpc/')){
    assert.equal(req.url,`/xrpc/com.atproto.sync.getRepo?did=${a}`)
    downloads.push(res)
    onDownload?.resolve(res)
    return
  }
  const did=req.url.slice(1)
  assert(docs.has(did))
  if(deny===did)return res.writeHead(503).end()
  res.writeHead(200,{'Content-Type':'application/json'}).end(JSON.stringify(docs.get(did)))
})
const relay=new WebSocketServer({server:http})
relay.on('connection',()=>launches++)
http.listen(0,'127.0.0.1')
await once(http,'listening')
const port=http.address().port,local=['--local',String(port)]
const path='/xrpc/com.atproto.sync.subscribeRepos',source=`ws://127.0.0.1:${port}${path}`
const args=(file,init)=>['serve',...local,'--port','0','--verify','--archive',file,init?'--init-resume':'--resume']
const audit=file=>{
  const r=spawnSync(bin,['audit-archive',file,...local],{encoding:'utf8',timeout:3000})
  assert.equal(r.status,0,r.stderr)
  return JSON.parse(r.stdout)
}
function compact(file,keep){
  const out=`${file}.${keep}`
  const r=spawnSync(bin,['compact-archive',file,out,'--keep-frames',String(keep),...local],{encoding:'utf8',timeout:3000})
  assert.equal(r.status,0,r.stderr)
  return out
}
function refuse(argv,code){
  const r=spawnSync(bin,argv,{encoding:'utf8',timeout:3000})
  assert.equal(r.status,code,r.stderr)
  assert(!r.stderr.includes('ws://'))
}
async function trial(file,previous,count,opts,fn,{readers=1,cursor='',exit=0}={}){
  const start=once(relay,'connection'),ready=Promise.withResolvers(),seen=[],sockets=[]
  const p=spawn(bin,[...args(file,!previous),'--count',String(count),...opts],{detached:true,timeout:count>1000?90000:15000,killSignal:'SIGKILL'})
  const done=once(p,'close')
  let log='',received=0,waiter
  p.stderr.setEncoding('utf8').on('data',s=>{
    log+=s
    const url=log.match(/^ws:\/\/127\.0\.0\.1:\d+\/[^\n]+/m)
    if(url)ready.resolve(url[0])
  })
  const running=promise=>Promise.race([promise,done.then(()=>{throw Error(`early exit: ${log}`)})])
  try{
    const [[ws,req],url]=await running(Promise.all([start,ready.promise]))
    assert.equal(req.url,path+(previous?`?cursor=${previous}`:''))
    const closed=[]
    for(let i=0;i<readers;i++){
      const c=new WebSocket(url+cursor)
      sockets.push(c)
      let n=0
      c.on('message',row=>{
        if(!seen[n])seen.push(row)
        assert(seen[n++].equals(row))
        if(++received===waiter?.size)waiter.resolve()
      })
      closed.push(once(c,'close'))
      if(i%64===63||i===readers-1)await running(once(c,'open'))
    }
    await running(Promise.all(sockets.filter(c=>c.readyState!==1).map(c=>once(c,'open'))))
    const wait=async n=>{
      if(received<n*readers){
        waiter={...Promise.withResolvers(),size:n*readers}
        await running(waiter.promise)
      }
    }
    await fn({send:f=>ws.send(f),wait,kill:()=>process.kill(-p.pid,'SIGKILL'),
      download:()=>{onDownload=Promise.withResolvers();return running(onDownload.promise)}})
    const [code,signal]=await done
    if(exit==='kill')assert.equal(signal,'SIGKILL',log)
    else assert.equal(code,exit,log)
    await Promise.all(closed)
    assert.equal(received,readers*seen.length)
    return seen.map(x=>JSON.parse(x).payload)
  }finally{
    if(p.exitCode===null&&p.signalCode===null)process.kill(-p.pid,'SIGKILL')
    for(const c of sockets)c.terminate()
    for(const c of relay.clients)c.terminate()
    await done
  }
}
async function captured(dir){
  const data=readFileSync(join(dir,'captured.frames')),input=[],rows=[],known=new Set()
  let damaged=0,offline='',corrupt='',blocked=0
  for(let i=0;i<data.length;){
    const end=i+4+data.readUInt32BE(i)
    assert(end<=data.length)
    const raw=data.subarray(i+4,end),b=body(raw)
    let frame=raw
    if(!known.has(b.repo)){
      docs.set(b.repo,JSON.parse(readFileSync(join(dir,b.repo))))
      if(known.size===2)offline=b.repo
      known.add(b.repo)
    }else if(!corrupt&&b.repo!==offline&&b.ops.length){
      const blocks=Buffer.from(b.blocks)
      blocks[blocks.length-1]^=1
      frame=edit(raw,{blocks})
      damaged=input.length+1
      corrupt=b.repo
    }
    if(b.repo!==offline&&b.repo!==corrupt){
      for(const event of expectedEvents(data.subarray(i,end)))rows.push(expectedMessage(event,rows.length+1).payload)
    }else blocked++
    input.push(frame)
    i=end
  }
  assert(offline&&corrupt&&blocked>=2&&rows.length)
  deny=offline
  const out=join(root,'captured'),result=await trial(out,0,input.length,['--isolate-repos'],async({send})=>{
    for(const raw of input)send(raw)
  },{readers:clients})
  deny=''
  assert.deepEqual(result,rows)
  const journal=readJournal(out,source)
  assert.equal(journal.length,input.length)
  assert.equal(journal.filter(t=>t.kind===7).length,blocked)
  assert.deepEqual(journal.flatMap(t=>t.events.map(e=>e.payload)),rows)
  const info=audit(out)
  assert.equal(info.quarantined,2)
  assert.equal(info.last_relay_seq,body(input.at(-1)).seq)
  console.log(`Captured isolation: ${input.length} commits from ${known.size} repositories, first corruption at ${damaged}, ${blocked} withheld frames across 2 repositories, ${rows.length} healthy events, ${clients*rows.length} checked deliveries.`)
}
try{
  const file=join(root,'main'),auto=['--auto-repair','--adaptive-lookups'],hold=['--isolate-repos']
  for(const extra of [[...auto,...hold],[...auto,'--max-quarantined','0'],['--max-quarantined','1'],[...auto,'--repair-sync',a]])
    refuse([...args(file,true),...extra],2)
  refuse(['serve',...local,'--verify',...auto],2)
  // The unresolved DID survives a process-group crash while its PDS hangs.
  const prefix=await trial(file,0,4,auto,async({send,wait,download,kill})=>{
    const fetching=download()
    send(bad(frames[0]))
    await fetching
    send(frames[1])
    await wait(1)
    kill()
  },{exit:'kill',readers:clients})
  assert.deepEqual(prefix.map(p=>p.did),[b])
  assert.equal(audit(file).quarantined,1)
  assert.deepEqual(readJournal(file,source).map(t=>t.kind),[7,1])
  refuse(args(file,false),1)
  // After restart, a newer commit arrives before the first download ends.
  // The stale result must be discarded; then a complete snapshot can unlock
  // the chain. Both the target and current relay cursor survive replay.
  const replay=await trial(file,2,3,auto,async({send,wait,download})=>{
    const first=downloads.at(-1)
    const res=downloads.length>1?first:await download()
    send(frames[2])
    send(frames[3])
    await wait(2)
    const next=download()
    res.end(a0.blocks)
    ;(await next).end(second)
    await wait(5)
    send(frames[4])
  },{readers:clients,cursor:'?cursor=0'})
  assert.deepEqual(replay.map(p=>p.did),[b,b,a,a,a,a])
  assert.deepEqual(replay.map(p=>p.seq),[1,2,3,4,5,6])
  assert.equal(replay[2].sync.rev,a1.rev)
  assert.equal(replay[2].sync.seq,3)
  assert.equal(replay[2].bloodstreamRecovery,true)
  assert.equal(String(CarBufferReader.fromBytes(Buffer.from(replay[2].sync.blocks.$bytes,'base64')).getRoots()[0]),String(a1.commit))
  for(let i=0;i<3;i++)assert.deepEqual(replay[i+2].bloodstreamBackfill,{index:i,records:2})
  assert.deepEqual(replay.slice(3).map(p=>p.record.text),['version 0','version 1','version 2'])
  const tx=readJournal(file,source)
  assert.deepEqual(tx.map(t=>[t.kind,t.position]),[[7,1],[1,2],[7,3],[1,4],[8,4],[1,5]])
  assert.deepEqual(tx.flatMap(t=>t.events.map(e=>e.payload)),replay)
  assert.equal(audit(file).quarantined,undefined)
  // Expire the target, keep its replacement and continuation intact. The
  // restored pending CID must still match that later replacement transaction.
  const compacted=compact(file,2)
  assert.equal(audit(compacted).first_seq,3)
  const suffix=await trial(compacted,5,1,[],async({send})=>send(frames[5]),{cursor:'?cursor=0'})
  assert.deepEqual(suffix.slice(0,4),replay.slice(2))
  assert.equal(suffix.at(-1).seq,7)
  assert.equal(audit(compact(compacted,0)).quarantined,undefined)
  // Break the target CID and recompute the entire chain. Byte checksums
  // alone cannot authorize a replacement for a different commit.
  const altered=readFileSync(file),tampered=join(root,'tampered')
  altered[tx[2].end-33]^=1
  let digest=createHash('sha256').update(altered.subarray(0,40)).digest()
  for(const {start,end} of tx){
    digest=createHash('sha256').update(digest).update(altered.subarray(start,end-32)).digest()
    digest.copy(altered,end-32)
  }
  writeFileSync(tampered,altered,{mode:0o600})
  refuse(['audit-archive',tampered,...local],1)
  refuse([...args(tampered,false),...auto],1)
  // A torn replacement is absent as a unit. Without the original pin,
  // restart would wrongly accept the next diff as an unseen repository.
  const torn=join(root,'torn')
  writeFileSync(torn,readFileSync(file).subarray(0,tx[4].end-1),{mode:0o600})
  refuse(['audit-archive',torn,...local],1)
  const interrupted=await trial(torn,4,1,hold,async({send})=>send(frames[4]),{cursor:'?cursor=0'})
  assert.deepEqual(interrupted,replay.slice(0,2))
  assert.equal(audit(torn).quarantined,1)
  const final=await trial(file,5,1,[],async({send})=>send(frames[5]),{cursor:'?cursor=0'})
  assert.deepEqual(final.slice(0,6),replay)
  assert.equal(final.at(-1).seq,7)
  const outage=join(root,'outage')
  deny=a
  const healthy=await trial(outage,0,4,hold,async({send})=>frames.slice(0,4).forEach(send))
  deny=''
  assert.deepEqual(healthy.map(p=>p.did),[b,b])
  assert.deepEqual(readJournal(outage,source).map(t=>t.kind),[7,1,7,1])
  // A permanent failure must not close admission for every subsequent DID.
  deny=a
  const continued=await trial(join(root,'adaptive-outage'),0,4,
    [...hold,'--adaptive-lookups','--lookup-retries','0','--lookup-workers','1'],
    async({send})=>frames.slice(0,4).forEach(send))
  deny=''
  assert.deepEqual(continued.map(p=>p.did),[b,b])
  const before=readFileSync(outage)
  for(const f of [edit(frames[4],{seq:6}),Buffer.of(0xff),wire('#account',{seq:5,did:a,active:1,time})]){
    await trial(outage,4,1,hold,async({send})=>send(f),{exit:1})
    assert(readFileSync(outage).equals(before))
  }
  const capped=join(root,'capped')
  await trial(capped,0,2,[...hold,'--max-quarantined','1'],async({send})=>{
    send(bad(frames[0]));send(bad(frames[1]))
  },{exit:1})
  assert.equal(audit(capped).last_relay_seq,1)
  const onlyPending=compact(capped,0)
  assert.equal(audit(onlyPending).quarantined,1)
  refuse(args(onlyPending,false),1)
  const pendingReplay=await trial(onlyPending,1,2,hold,async({send})=>{send(frames[1]);send(frames[2])})
  assert.deepEqual(pendingReplay.map(p=>p.did),[b])
  assert.equal(audit(onlyPending).quarantined,1)
  const conflict=join(root,'conflict')
  await trial(conflict,0,2,hold,async({send})=>{
    send(bad(frames[0]));send(edit(frames[0],{seq:2,commit:a1.commit}))
  })
  const pin=compact(conflict,0)
  const prior=downloads.length
  await trial(pin,2,2,auto,async({send,wait})=>{
    send(edit(frames[1],{seq:3}))
    await wait(1)
    send(frames[3])
  })
  assert.equal(downloads.length,prior)
  assert.equal(audit(pin).quarantined,1)
  const inactive=join(root,'inactive')
  const controls=ordered(bad(frames[0]),wire('#account',{did:a,active:false,time}),frames[1],frames[3])
  const dropped=await trial(inactive,0,4,auto,async({send,wait,download})=>{
    const req=download()
    send(controls[0])
    const res=await req
    send(controls[1]);send(controls[2])
    await wait(2)
    res.end(a0.blocks)
    send(controls[3])
  })
  assert.deepEqual(dropped.map(p=>p.did),[a,b,b])
  assert.equal(audit(inactive).quarantined,1)
  // Revocation while the old key is in flight: even a valid result that
  // matches the same signed CID must be discarded and fetched again.
  const rotation=join(root,'rotation')
  const [start,change,other,following]=ordered(bad(frames[0]),wire('#identity',{did:a,time}),frames[1],frames[2])
  const rotated=await trial(rotation,0,4,auto,async({send,wait,download})=>{
    const req=download()
    send(start)
    const initial=await req
    send(change);send(other)
    await wait(2)
    const refresh=download()
    initial.end(a0.blocks)
    const latest=await refresh
    latest.end(a0.blocks)
    await wait(4)
    send(following)
  })
  assert.deepEqual(rotated.map(p=>p.$type.split('#')[1]),['identity','commit','sync','commit','commit'])
  assert.equal(audit(rotation).quarantined,undefined)
  console.log(`Isolation: ${clients} readers, ${clients*(prefix.length+replay.length)} checked crash/replay deliveries, ${launches} relay connections; blocked PDS, superseded repair, continuation, offline key service, controls, cursor and queue bounds passed.`)
  if(process.argv[2])await captured(process.argv[2])
}finally{
  relay.close()
  http.closeAllConnections()
  http.close()
  rmSync(root,{recursive:true,force:true})
}
