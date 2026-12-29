// Offline checkpoint and live archive limit tests. Loopback relay, synthetic
// signed repositories, independent digest checks and real process restarts.
import assert from 'node:assert/strict'
import {spawn,spawnSync} from 'node:child_process'
import {createHash} from 'node:crypto'
import {once} from 'node:events'
import {existsSync,mkdtempSync,readdirSync,readFileSync,rmSync,statSync,symlinkSync,writeFileSync} from 'node:fs'
import {createServer} from 'node:http'
import {tmpdir} from 'node:os'
import {join} from 'node:path'
import {decodeAll,encode} from '@atproto/lex-cbor'
import WebSocket,{WebSocketServer} from 'ws'
import {readJournal} from './archive-check.mjs'
import {synthetic} from './signed-fixture.mjs'

const bin=process.env.BLOODSTREAM_BIN || 'target/bloodstream'
const root=mkdtempSync(join(tmpdir(),'bloodstream-retention-'))
const file=name=>join(root,name)
const docs=new Map(),requests=[],lookups=[]
const http=createServer((req,res)=>{
  const did=req.url.slice(1)
  assert(docs.has(did))
  lookups.push(did)
  res.setHeader('Content-Type','application/json')
  res.end(JSON.stringify(docs.get(did)))
})
const relay=new WebSocketServer({server:http})
relay.on('connection',(_,req)=>requests.push(req.url))
http.listen(0,'127.0.0.1')
await once(http,'listening')
const port=String(http.address().port)
const path='/xrpc/com.atproto.sync.subscribeRepos'
const source=`ws://127.0.0.1:${port}${path}`
const local=['--local',port]
const hash=(...pieces)=>pieces.reduce((h,piece)=>h.update(piece),createHash('sha256')).digest()
const body=frame=>[...decodeAll(frame)][1]
const wire=(t,b)=>Buffer.concat([encode({op:1,t}),encode(b)])
const withSeq=(f,seq,fields={})=>wire([...decodeAll(f)][0].t,{...body(f),seq,...fields})
const cap=n=>['--archive-max-bytes',String(n)]

function invoke(args,status=0,input='') {
  const p=spawnSync(bin,args,{input,encoding:'utf8',timeout:8000})
  assert.equal(p.status,status,`${args.join(' ')}: ${p.stderr} ${p.error??''}`)
  if(status) assert.equal(p.stdout,'')
  return p
}
const audit=(name,status=0)=>invoke(['audit-archive',name,...local],status)
function compact(src,dest,n,status=0,where=local) {
  const original=readFileSync(src)
  const before=existsSync(dest)?readFileSync(dest):null
  const result=invoke(['compact-archive',src,dest,'--keep-frames',String(n),...where],status)
  assert(readFileSync(src).equals(original))
  if(status) {
    if(before) assert(readFileSync(dest).equals(before))
    else assert(!existsSync(dest))
    return
  }
  assert.equal(statSync(dest).mode&0o777,0o600)
  assert.equal(statSync(dest).nlink,1)
  return JSON.parse(result.stdout)
}

// Verify the independent checkpoint chain, then compare *all* bytes of each
// retained transaction except the re-bound digest with the original file.
function inspectCheckpoint(name,original,retained) {
  const bytes=readFileSync(name)
  assert.equal(bytes.subarray(0,8).toString(),'BLDSTRM4')
  assert(hash(source).equals(bytes.subarray(8,40)))
  let chain=hash(bytes.subarray(0,40)),at=40
  const record=()=>{
    const n=bytes.readUInt32BE(at)
    const data=bytes.subarray(at,at+n)
    chain=hash(chain,data)
    assert(chain.equals(bytes.subarray(at+n,at+n+32)))
    at+=n+32
    return data
  }
  const marker=record()
  assert.equal(marker.length,49)
  assert.equal(marker[16],20)
  assert.equal(marker.readBigUInt64BE(41),BigInt(retained.length))
  const heads=new Map()
  for(let i=0;i<marker.readUInt32BE(12);i++) {
    const entry=record()
    assert.equal(entry.readBigUInt64BE(4),marker.readBigUInt64BE(4))
    assert([21,22].includes(entry[16]))
    const did=entry.subarray(17,entry[16]===22?entry.length-85:entry.length).toString()
    assert(!heads.has(did))
    heads.set(did,entry)
  }
  const start=at
  for(const tx of retained) {
    const data=bytes.subarray(at,at+bytes.readUInt32BE(at)-32)
    assert(data.equals(original.subarray(tx.start,tx.end-32)))
    chain=hash(chain,data)
    at+=data.length
    assert(chain.equals(bytes.subarray(at,at+32)))
    at+=32
  }
  assert.equal(at,bytes.length)
  return {marker,heads,start,bytes}
}

function rechain(bytes) {
  let chain=hash(bytes.subarray(0,40)),at=40
  const prefix=1+bytes.readUInt32BE(52)
  for(let i=0;at<bytes.length;i++) {
    const n=bytes.readUInt32BE(at)+(i<prefix?32:0)
    chain=hash(chain,bytes.subarray(at,at+n-32))
    chain.copy(bytes,at+n-32)
    at+=n
  }
  assert.equal(at,bytes.length)
  return bytes
}

async function serve(name,frames,{cursor=0,replay=[],stale=0,status=0,limit,locked=false}={}) {
  const ready=Promise.withResolvers(),connected=once(relay,'connection')
  const child=spawn(bin,['serve','--verify',cursor?'--resume':'--init-resume','--archive',name,
    ...local,'--port','0','--count',String(frames.length),...(limit?cap(limit):[])],{timeout:10000})
  let log=''
  child.stderr.setEncoding('utf8').on('data',chunk=>{
    log+=chunk
    const url=log.match(/^ws:\/\/127\.0\.0\.1:\d+\/[^\n]+\n/m)
    if(url) ready.resolve(url[0].trim())
  })
  const done=once(child,'close'),clients=[]
  try {
    const [url,[upstream]]=await Promise.race([Promise.all([ready.promise,connected]),
      done.then(()=>{throw Error(`startup failed: ${log}`)})])
    assert.equal(requests.at(-1),path+(cursor?`?cursor=${cursor}`:''))
    if(locked) compact(name,file('locked'),0,1)
    if(stale) {
      const ws=new WebSocket(`${url}?cursor=${stale}`)
      const [error]=await once(ws,'error')
      assert.match(error.message,/400/)
    }
    for(const pos of replay) {
      const ws=new WebSocket(`${url}?cursor=${pos}`),rows=[]
      ws.on('message',data=>rows.push(data))
      clients.push({ws,rows,closed:once(ws,'close')})
      await once(ws,'open')
    }
    for(const frame of frames) upstream.send(frame)
    assert.equal((await done)[0],status,log)
    for(const c of clients) {
      const [code]=await c.closed
      if(!status) assert.equal(code,1000)
    }
    if(limit && status) assert.match(log,/size limit/)
    return clients.map(c=>c.rows)
  } finally {
    if(child.exitCode===null && child.signalCode===null) child.kill()
    for(const c of clients) c.ws.terminate()
    for(const ws of relay.clients) ws.terminate()
    await done
  }
}

function refuse(name) {
  const before=readFileSync(name)
  audit(name,1)
  const res=invoke(['serve','--verify','--resume','--archive',name,...local,'--port','0','--count','1'],1)
  assert(!res.stderr.includes('ws://'))
  compact(name,file('bad-output'),0,1)
  assert(readFileSync(name).equals(before))
}

function ordinaryLimit() {
  const name=file('ordinary')
  const row=JSON.stringify({$type:'message',payload:{$type:'network.bsky.jetstream.subscribeEvents#identity',
    did:'did:plc:example',seq:1,identity:{}}})
  const args=['fanout','--port','0','--v2','--archive',name]
  const bytes=8+Buffer.byteLength(row)+48
  invoke([...args,...cap(7)],2)
  invoke([...args,...cap(0)],2)
  invoke(['serve',...local,...cap(50)],2)
  assert(!existsSync(name))
  assert.match(invoke([...args,...cap(bytes)],1,`${row}\n${row}\n`).stderr,/size limit/)
  const saved=readFileSync(name)
  assert.equal(saved.length,bytes)
  invoke([...args,...cap(bytes-1)],1)
  assert(readFileSync(name).equals(saved))
  invoke([...args,...cap(bytes*2-8)],0,row)
  assert.equal(readFileSync(name).readBigUInt64BE(bytes+8),2n)
}

// Optional Linux fault injection. A directory fsync failure is ambiguous:
// the final name already exists, but crash durability was not acknowledged.
function publicationFaults(full) {
  const saved=readFileSync(full)
  const trace=file('trace')
  for(const [call,when] of [['fsync',1],['linkat',1],['fsync',2]]) {
    const dest=file(`failed-${call}-${when}`)
    const p=spawnSync('strace',['-o',trace,'-e',`trace=${call}`,'-e',`inject=${call}:error=EIO:when=${when}`,
      '--',bin,'compact-archive',full,dest,'--keep-frames','1',...local],{encoding:'utf8',timeout:10000})
    assert.equal(p.status,1,p.stderr)
    assert.equal(p.stdout,'')
    assert.match(readFileSync(trace,'utf8'),/EIO.*INJECTED/)
    assert(readFileSync(full).equals(saved))
    assert(!readdirSync(root).some(f=>f.startsWith('.bloodstream-compact-')))
    assert.equal(existsSync(dest),when===2)
    if(when===2) assert.equal(JSON.parse(audit(dest).stdout).frames,1)
  }
}

async function test() {
  ordinaryLimit()
  const {frames}=await synthetic(docs,{multi:true,empty:true})
  const a=body(frames[1]).repo,b=body(frames[2]).repo,c='did:plc:'+'c'.repeat(24)
  const time='2026-01-01T00:00:00Z'
  const control=(did,seq,active,at=time)=>wire(active===undefined?'#identity':'#account',
    {did,seq,time:at,...(active===undefined?{}:{active})})
  const seed=[withSeq(frames[0],101),withSeq(frames[1],102),control(a,103,false),
    control(a,104),control(c,105),withSeq(frames[2],106)]
  const full=file('full'),trim=file('trim'),empty=file('empty')
  const later=Array.from({length:70},(_,i)=>control(c,107+i,undefined,i===64?'2026-01-02T00:00:00Z':time))
  await serve(full,[...seed,...later])
  const original=readFileSync(full),tx=readJournal(full,source)
  assert.equal(tx[0].events.length,0)
  assert.equal(tx[5].events.length,2)
  if(process.env.JOURNAL_FAULTS==='1') publicationFaults(full)
  compact(full,full,0,1)
  compact(full,trim,tx.length,1)
  compact(full,trim,0,1,[])
  symlinkSync(full,file('link'))
  compact(full,file('link'),0,1)
  const partial=file('torn-source')
  writeFileSync(partial,original.subarray(0,-1),{mode:0o600})
  compact(partial,trim,1,1)
  const result=compact(full,trim,71)
  assert.deepEqual(result,{frames:71,first_seq:5,last_seq:76,tracked_dids:3,last_relay_seq:176})
  assert.deepEqual(JSON.parse(audit(trim).stdout),{signatures_checked:false,frames:71,commits:1,events:72,
    tracked_dids:3,last_relay_seq:176,checkpoint_relay_seq:105,first_seq:5,last_seq:76})
  const {marker,heads,start,bytes}=inspectCheckpoint(trim,original,tx.slice(5))
  assert.equal(marker.readBigUInt64BE(17),4n)
  assert.equal(heads.get(a).readUInt32BE(12),1)
  assert.equal(heads.get(c)[16],21)
  assert(!heads.has(b))
  assert(heads.get(a).subarray(-72,-36).equals(tx[1].root))
  assert(heads.get(a).subarray(-36).equals(tx[1].commit))
  assert(bytes.length<original.length)
  const bad=file('bad')
  for(const cut of [40,41,121,start-1,start,start+tx[5].end-tx[5].start,bytes.length-1]) {
    writeFileSync(bad,bytes.subarray(0,cut),{mode:0o600})
    refuse(bad)
  }
  for(const at of [8,57,114,start-1,start+40,bytes.length-1]) {
    const broken=Buffer.from(bytes)
    broken[at]^=1
    writeFileSync(bad,broken)
    refuse(bad)
  }
  // A plausible chain cannot override the checkpoint's required local
  // and relay endpoints or allow a missing retained transaction.
  for(const [offset,value] of [[17,3n],[25,177n],[33,77n],[41,70n],[41,72n]]) {
    const broken=Buffer.from(bytes)
    broken.writeBigUInt64BE(value,40+offset)
    writeFileSync(bad,rechain(broken))
    refuse(bad)
  }
  const duplicate=Buffer.from(bytes)
  Buffer.from(a).copy(duplicate,heads.get(c).byteOffset-bytes.byteOffset+17)
  writeFileSync(bad,rechain(duplicate))
  refuse(bad)
  // Inactivity survives identity updates and prevents a valid signed commit.
  await serve(trim,[withSeq(frames[3],177)],{cursor:176,status:1,locked:true})
  assert(readFileSync(trim).equals(bytes))
  const active=control(a,177,true)
  const [all,mid,byTime,live]=await serve(trim,[active],{cursor:176,stale:4,
    replay:[0,6,Date.parse('2026-01-02T00:00:00Z')*1000,77]})
  const retained=tx.slice(5).flatMap(t=>t.events.map(e=>e.row))
  assert.deepEqual(all.slice(0,-1),retained)
  assert.equal(JSON.parse(all.at(-1)).payload.seq,77)
  assert.deepEqual(mid,all.slice(1))
  assert.deepEqual(byTime,all.slice(66))
  assert.deepEqual(live,all.slice(-1))
  assert.deepEqual(compact(trim,empty,0),{frames:0,first_seq:78,last_seq:77,tracked_dids:3,last_relay_seq:177})
  const cp=inspectCheckpoint(empty,null,[])
  assert.equal(cp.heads.get(a).readUInt32BE(12),0)
  assert(cp.heads.get(b).subarray(-36).equals(tx[5].commit))
  assert.equal(JSON.parse(audit(empty).stdout).events,0)
  // Recompute the last digest to exercise *semantic* validation of a
  // checkpoint record even when all hashes and lengths agree.
  const malformed=Buffer.from(cp.bytes)
  const last=[...cp.heads.values()].at(-1)
  const recordAt=malformed.length-32-last.length
  malformed[recordAt+17]=0
  writeFileSync(bad,rechain(malformed))
  refuse(bad)
  await serve(empty,[withSeq(frames[3],178,{since:'2222222222222'})],{cursor:177,status:1})
  assert(readFileSync(empty).equals(cp.bytes))
  const more=[withSeq(frames[3],178),withSeq(frames[4],179)]
  const before=lookups.length
  const [continued]=await serve(empty,more,{cursor:177,replay:[0],stale:77})
  assert.deepEqual(continued.map(r=>JSON.parse(r).payload.seq),[78,79])
  assert.deepEqual(lookups.slice(before).sort(),[a,b].sort())
  const complete=readFileSync(empty)
  const retry=file('retry')
  writeFileSync(retry,complete.subarray(0,-10),{mode:0o600})
  audit(retry,1)
  await serve(retry,more.slice(1),{cursor:178})
  assert(readFileSync(retry).equals(complete))
  const limited=file('limited')
  writeFileSync(limited,cp.bytes,{mode:0o600})
  await serve(limited,more,{cursor:177,limit:complete.length-1,status:1})
  const prefix=readFileSync(limited)
  assert(prefix.equals(complete.subarray(0,prefix.length)))
  assert.equal(JSON.parse(audit(limited).stdout).last_relay_seq,178)
  await serve(limited,more.slice(1),{cursor:178,limit:complete.length})
  assert(readFileSync(limited).equals(complete))
  const capped=file('capped')
  writeFileSync(capped,original.subarray(0,tx[5].start),{mode:0o600})
  const [nothing]=await serve(capped,seed.slice(5),{cursor:105,status:1,limit:tx[5].end-1,replay:[5]})
  assert.deepEqual(nothing,[])
  assert(readFileSync(capped).equals(original.subarray(0,tx[5].start)))
  await serve(capped,seed.slice(5),{cursor:105,limit:tx[5].end})
  assert(readFileSync(capped).equals(original.subarray(0,tx[5].end)))
  // Zero operations advances only the relay. Even an otherwise empty
  // checkpoint must retain that signed head and demand its continuation.
  const zero=file('zero'),zeroOut=file('zero-out')
  writeFileSync(zero,original.subarray(0,tx[0].end),{mode:0o600})
  assert.deepEqual(compact(zero,zeroOut,0),{frames:0,first_seq:1,last_seq:0,tracked_dids:1,last_relay_seq:101})
  const [first]=await serve(zeroOut,[seed[1]],{cursor:101,replay:[0]})
  assert.deepEqual(first,[tx[1].events[0].row])
  // Exceed both the writer's batch and the verifier's pipe read size.
  const bulk=file('bulk'),bulkOut=file('bulk-out')
  const many=Array.from({length:1500},(_,i)=>{
    const suffix=String.fromCharCode(97+Math.floor(i/676),97+Math.floor(i/26)%26,97+i%26)
    return control(`did:plc:${'e'.repeat(21)}${suffix}`,i+1,false)
  })
  await serve(bulk,many)
  assert.equal(compact(bulk,bulkOut,0).tracked_dids,many.length)
  const [newRows]=await serve(bulkOut,[control(c,many.length+1)],{cursor:many.length,replay:[0]})
  assert.equal(JSON.parse(newRows[0]).payload.seq,many.length+1)
  assert.equal(JSON.parse(audit(bulkOut).stdout).tracked_dids,many.length+1)
  console.log('BLDSTRM2/3/4 byte limits, signed checkpoint/recompaction, replay floor, timestamp blocks, inactive heads, torn writes and corruption checks passed.')
}

try {
  await test()
} finally {
  relay.close()
  http.closeAllConnections()
  http.close()
  rmSync(root,{recursive:true,force:true})
}
