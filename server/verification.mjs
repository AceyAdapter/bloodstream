// Signed, local-only integration tests. Pass a directory created by .cache/fixture
// for the Go simulator corpus, or run without arguments for short Node fixtures.
import assert from 'node:assert/strict'
import {spawn} from 'node:child_process'
import {once} from 'node:events'
import {readFileSync,readdirSync,mkdtempSync,rmSync} from 'node:fs'
import {tmpdir} from 'node:os'
import {createServer} from 'node:http'
import {resolve} from 'node:path'
import WebSocket,{WebSocketServer} from 'ws'
import {cidForLex,decode,decodeAll,encode} from '@atproto/lex-cbor'
import {CarReader,CarBufferWriter} from '@ipld/car'
import {verify} from 'node:crypto'
import {base58btc} from 'multiformats/bases/base58'
import {CID} from 'multiformats/cid'
import {sha256} from 'multiformats/hashes/sha2'
import {issue,keyPair,ordered,synthetic} from './signed-fixture.mjs'
import {archiveRows} from './archive-check.mjs'

const dir = process.argv[2] && resolve(process.argv[2])
const keys = new Map()
function read(name) {
  const input = readFileSync(resolve(dir,name))
  const frames = []
  for (let i=0;i<input.length;) {
    const end = i+4+input.readUInt32BE(i)
    assert(end<=input.length)
    frames.push(input.subarray(i+4,end))
    i = end
  }
  return frames
}
if (dir) for (const p of readdirSync(dir).filter(p=>p.startsWith('did:'))) {
  keys.set(p,JSON.parse(readFileSync(resolve(dir,p))))
}
async function run(batch, expected, wrongKeyFrom=Infinity, delayed=false, workers=8, waitForPrefix=1, limited=false) {
  let lookups = 0, active = 0, peak = 0
  const firstRepo = delayed && [...decodeAll(batch[0])][1].repo
  const invalid = delayed && expected<batch.length && [...decodeAll(batch[expected])][1].repo
  // Withhold one bulk response until a reader observes the verified prefix.
  // A verifier waiting for the entire window would deadlock this trial.
  const blocked = delayed && workers>1 && batch.length>8 && expected===batch.length &&
    [...decodeAll(batch[Math.max(6,waitForPrefix)])][1].repo
  const prefix = Promise.withResolvers()
  const finished = []
  const temp = delayed && mkdtempSync(resolve(tmpdir(),'bloodstream-ordered-'))
  const history = delayed && resolve(temp,'history')
  const http = createServer((req,res)=>{
    const doc = structuredClone(keys.get(req.url.slice(1)))
    if (!doc) return res.writeHead(404).end()
    lookups++
    peak=Math.max(peak,++active)
    res.once('close',()=>active--)
    if (delayed ? doc.id===invalid : lookups>=wrongKeyFrom) doc.verificationMethod[0].publicKeyMultibase =
      [...keys.values()].find(k=>k.id!==doc.id).verificationMethod[0].publicKeyMultibase
    res.setHeader('Content-Type','application/json')
    const answer=()=>{
      finished.push(doc.id)
      if(limited && doc.id===invalid) return res.writeHead(429,{'retry-after':'60'}).end()
      res.end(JSON.stringify(doc))
    }
    if (doc.id===blocked) prefix.promise.then(answer)
    else if (delayed) setTimeout(answer,doc.id===firstRepo?100:10)
    else answer()
  })
  const ws = new WebSocketServer({server:http})
  const subscribed=Promise.withResolvers()
  if (!delayed) subscribed.resolve()
  ws.on('connection', socket=>subscribed.promise.then(()=>batch.forEach(b=>socket.send(b))))
  http.listen(0,'127.0.0.1')
  await once(http,'listening')
  const p = spawn(process.env.BLOODSTREAM_BIN || './target/bloodstream',['serve','--local',String(http.address().port),'--port','0',
    '--count',String(batch.length),'--verify',...(delayed?['--archive',history,'--lookup-workers',String(workers),
      '--key-cache',temp]:[])],{timeout:12000})
  const received=[]
  let log = '', reader, closed
  p.stderr.on('data',d=>{
    log+=d
    if (delayed && !reader && log.includes('\n') && log.startsWith('ws://127.0.0.1:')) {
      reader=new WebSocket(log.split('\n')[0])
      closed=once(reader,'close')
      reader.once('open',subscribed.resolve)
      reader.on('message',data=>{
        const payload=JSON.parse(data).payload
        assert(received.length<expected,'delivered a rejected or later frame')
        assert.equal(payload.did,[...decodeAll(batch[received.length])][1].repo)
        received.push(data)
        assert.equal(payload.seq,received.length)
        if(received.length===waitForPrefix) prefix.resolve()
      })
    }
  })
  try {
    const [code] = await once(p,'close')
    assert.equal(code,expected===batch.length?0:1,log)
    assert(log.includes(`events=${expected} skipped=0 slow=0`),log)
    if (expected!==batch.length) assert.match(log,/rejected frame/,log)
    if (delayed) {
      assert.equal((await closed)[0],1000,log)
      assert.equal(received.length,expected)
      if (workers>1) {
        assert(finished.length>=2 && finished[0]!==firstRepo,'expected out-of-order directory responses')
        assert(peak>=2 && peak<=workers,`unexpected lookup concurrency: ${peak}`)
      } else assert.equal(peak,1)
      const ids=Array.from(archiveRows(history),({row,payload},i)=>{
        assert(received[i]?.equals(row),`wrong subscriber bytes at ${i+1}`)
        return payload.did
      })
      assert.deepEqual(ids,batch.slice(0,expected).map(frame=>[...decodeAll(frame)][1].repo))
      // A speculative lookup may complete before an invalid earlier frame.
      // Only identities from the verified prefix can survive a restart.
      const saved=ids.map(id=>`local-${http.address().port}-${id}`)
      assert.deepEqual(readdirSync(temp).sort(),['history',...new Set(saved)].sort())
    }
    return lookups
  } finally {
    reader?.terminate()
    ws.clients.forEach(s=>s.terminate())
    ws.close()
    http.closeAllConnections()
    http.close()
    if(temp) rmSync(temp,{recursive:true,force:true})
  }
}
if (!dir) {
  // An otherwise valid signature over the previous tree root in place of
  // the previous commit CID must not advance the observed repository.
  const broken=await synthetic(keys,{brokenPrev:true})
  await run([broken.frames[1],broken.frames[3]],1)
  if (process.env.ORDER_CHECK==='1') {
    const burst=[]
    for(let offset=0;offset<12;offset+=2) burst.push(...(await synthetic(keys,{offset})).frames.slice(0,2))
    assert.equal(await run(ordered(...burst),12,Infinity,true),12)
    // Hold the next window's first request until the complete preceding
    // batch reaches the socket. Do not delay the last coalesced pipe write.
    assert.equal(await run(ordered(...burst),12,Infinity,true,8,8),12)
    assert.equal(await run(ordered(...burst),12,Infinity,true,1),12)
    // Response seven fails verification. An eighth lookup may finish first.
    await run(ordered(...burst),6,Infinity,true)
    // A failure within the already-resolved bulk replies must still
    // deliver the verified prefix, even if its last pipe write is pending.
    await run(ordered(...burst),9,Infinity,true,12)
    // A failed last reply from the first window must leave the second
    // window out of the key cache and the archive, even after read-ahead.
    await run(ordered(...burst),7,Infinity,true,8)
    // Once the bulk response includes a rate limit, drain only the valid
    // prefix. The reader must not start another batch of directory calls.
    const calls=await run(ordered(...burst),7,Infinity,true,8,1,true)
    assert.equal(calls,8,'started another lookup window after a rate limit')
    keys.clear()
  }
}
const {frames,mutations} = dir ? {frames:read('signed.frames'),mutations:read('mutations.frames')} : await synthetic(keys)
assert.deepEqual(mutations.map(f=>[...decodeAll(f)][1].ops[0].action),['update','delete'])
assert.equal(await run([...frames,...mutations],frames.length+2),keys.size)
if (process.env.ORDER_CHECK==='1') {
  const pair=[frames[0],frames[1]]
  assert.equal(await run(pair,2,Infinity,true),2)
  assert.equal(await run(pair,0,Infinity,true),2)
}
await run([frames[0]],0,1)
await run(ordered(frames[0],frames[0]),1)
await run([frames[1],frames[0]],1)
await run([frames[0],frames[2*keys.size]],1)
const [header,body] = decodeAll(frames[0])
const wire = b => Buffer.concat([encode(header),encode(b)])
// A valid cached key needs no second lookup until a control event.
// The test directory returns a different key on that lookup.
const next = frames[keys.size]
assert.equal([...decodeAll(next)][1].repo,body.repo)
assert.equal(await run([frames[0],next],2,2),1)
for (const t of ['#identity','#account']) {
  const control = Buffer.concat([encode({op:1,t}),encode({did:body.repo,time:body.time,seq:body.seq,active:true})])
  assert.equal(await run(ordered(frames[0],control,next),3),2)
  assert.equal(await run(ordered(frames[0],control,next),2,2),2)
}
const signal=(t,fields)=>Buffer.concat([encode({op:1,t}),encode({did:body.repo,time:body.time,seq:body.seq,...fields})])
const off=signal('#account',{active:false,status:'deactivated'})
const on=signal('#account',{active:true})
const hint=signal('#identity',{})
assert.equal(await run(ordered(off,hint,frames[0]),2),0)
assert.equal(await run(ordered(frames[0],off,next),2),1)
assert.equal(await run(ordered(frames[0],off,hint,on,next),5),2)
await run(ordered(frames[0],off,on,frames[2*keys.size]),3)
await run([signal('#account',{})],0)
await run([signal('#account',{active:'true'})],0)
await run([signal('#account',{active:false,status:true})],0)
await run([signal('#identity',{handle:5})],0)
for(const handle of ['A.ISI.EDU','handle.invalid','9user.t','xn--ls8h.test']) {
  assert.equal(await run([signal('#identity',{handle})],1),0)
}
for(const handle of ['', 'a.0aa','@a.org','a..org','a-.org','a.org-','a.org.',`${'a'.repeat(64)}.org`]) {
  await run([signal('#identity',{handle})],0)
}
for(const time of ['1985-04-12t23:20:50Z','1985-04-12T23:20:50z','1985-04-12T23:20:50-00:00',
  '0000-01-01T00:00:00+01:00','2026-12-29T00:00:00.'+'1'.repeat(44)+'Z']) {
  await run([signal('#account',{time,active:true})],0)
  await run([wire({...body,time})],0)
}
for (const change of [{rebase:true},{tooBig:true},{blobs:null},{blobs:[42]},{seq:0}]) {
  await run([wire({...body,...change})],0)
}
for (const field of ['seq','rebase','tooBig','blobs']) {
  const partial={...body}
  delete partial[field]
  await run([wire(partial)],0)
}
// Exercise extensibility without changing any signed bytes. A generic
// deterministic CBOR decoder alone also accepts values outside DAG-CBOR.
const extension={xTestData:['future',42,null,{ref:body.commit,data:Buffer.of(0,1)}]}
const extend=extra=>[
  Buffer.concat([encode({...header,...extra}),encode(body)]),
  wire({...body,...extra}),
  wire({...body,ops:body.ops.map(op=>({...op,...extra}))}),
  signal('#identity',extra)
]
for(const f of extend(extension)) await run([f],1)
const marker=Buffer.from('xTestData')
for(const f of extend({xTestData:true})) {
  const start=f.indexOf(marker)+marker.length
  assert(start>marker.length && f[start]===0xf5)
  // Float, undefined, malformed link, non-text key, integer overflow.
  for(const hex of ['f93c00','f7','d82a40','a10101','1bffffffffffffffff']) {
    const altered=Buffer.concat([f.subarray(0,start),Buffer.from(hex,'hex'),f.subarray(start+1)])
    await run([altered],0)
  }
}
for(const extra of [{$link:'wrong'},{$bytes:'AA'},{$type:''},{$type:3}]) {
  await run([wire({...body,future:[extra]})],0)
}
// Header order is independent of body order. Overlong encodings and
// duplicate fields are invalid even when one decoded value looks correct.
for(const [hex,valid] of [
  ['a2626f700161746723636f6d6d6974',1],
  ['a2626f70180161746723636f6d6d6974',0],
  ['a3626f7001626f700161746723636f6d6d6974',0]
]) await run([Buffer.concat([Buffer.from(hex,'hex'),encode(body)])],valid)
await run([frames[0],wire({...body,seq:body.seq})],1)
await run([wire({...body,ops:[{...body.ops[0],path:'app.bsky.feed.post/different'}]})],0)
await run([wire({...body,ops:[{...body.ops[0],action:'delete',cid:null}]})],0)
await run([wire({...body,commit:body.ops[0].cid})],0)
await run([wire({...body,ops:[...body.ops,...body.ops]})],0)

// A sync can confirm an unchanged, verified head, including a head with
// a non-null signed prev link. It cannot introduce a new revision or DID.
async function sync(frame,changes={}) {
  const [,b]=decodeAll(frame)
  const c=await CarReader.fromBytes(b.blocks)
  const w=CarBufferWriter.createWriter(new ArrayBuffer(b.blocks.length+512),{roots:[b.commit]})
  w.write(await c.get(b.commit))
  return Buffer.concat([encode({op:1,t:'#sync'}),encode({
    did:b.repo,rev:b.rev,time:b.time,seq:b.seq,blocks:w.close(),...changes
  })])
}
const confirmation=await sync(frames[0])
assert.equal(await run(ordered(frames[0],confirmation,next),3),1)
assert.equal(await run(ordered(frames[0],hint,confirmation,next),4),2)
assert.equal(await run(ordered(frames[0],hint,confirmation,next),2,2),2)
await run([confirmation],0)
await run(ordered(frames[0],await sync(next)),1)
await run(ordered(frames[0],await sync(next,{rev:body.rev})),1)
await run(ordered(frames[0],await sync(frames[0],{did:[...keys.keys()].find(k=>k!==body.repo)})),1)
await run(ordered(frames[0],await sync(frames[0],{blocks:Buffer.of(0)})),1)
await run(ordered(frames[0],await sync(frames[0],{time:'1985-04-12T23:20:50-00:00'})),1)
await run(ordered(frames[0],off,confirmation),2)
if(!dir) await run(ordered(frames[1],frames[3],await sync(frames[3]),frames[5]),4)

// Rebuild the CAR and root CID so only the signature check can reject the
// changed signature. Use independently generated Node/OpenSSL fixtures.
const car = await CarReader.fromBytes(body.blocks)
// The first root must bind the commit. Ignore unrelated roots and raw
// blocks after checking each supplied digest, including an empty blob.
const raw={cid:CID.createV1(0x55,await sha256.digest(Buffer.of())),bytes:Buffer.of()}
// Keep blob validation consistent in records and open message fields.
const blob={$type:'blob',ref:raw.cid,size:0,mimeType:'image/jpeg'}
for(const f of extend({future:[blob]})) await run([f],1)
for(const bad of [{...blob,size:'0'},{$type:'blob',size:0,mimeType:blob.mimeType}]) {
  for(const f of extend({future:[bad]})) await run([f],0)
}
for(const change of [{size:-1},{ref:body.commit},{mimeType:''},{mimeType:42}]) {
  await run([wire({...body,future:[{...blob,...change}]})],0)
}
async function extraRoots(roots,bytes=raw.bytes) {
  const w=CarBufferWriter.createWriter(new ArrayBuffer(body.blocks.length+512),{roots})
  w.write({...raw,bytes})
  for await(const block of car.blocks()) w.write(block)
  return wire({...body,blobs:[raw.cid],blocks:w.close()})
}
await run([await extraRoots([body.commit,raw.cid,body.ops[0].cid])],1)
await run([await extraRoots([body.ops[0].cid,body.commit])],0)
await run([await extraRoots([body.commit,raw.cid],Buffer.of(1))],0)
await run([await extraRoots([])],0)
assert(body.blocks[0]>0 && body.blocks[0]<128)
const nonminimal=Buffer.concat([Buffer.of(body.blocks[0]|128,0),body.blocks.subarray(1)])
await run([wire({...body,blocks:nonminimal})],0)
const padded=CarBufferWriter.createWriter(new ArrayBuffer(12000),{roots:[body.commit]})
const padding=Buffer.alloc(10000)
padded.write(await car.get(body.commit))
padded.write({cid:CID.createV1(0x55,await sha256.digest(padding)),bytes:padding})
await run(ordered(frames[0],await sync(frames[0],{blocks:padded.close()})),1)
const unsigned = decode((await car.get(body.commit)).bytes)
delete unsigned.sig
async function resign(sig,fields=unsigned) {
  const value = {...fields,sig}
  const commit = await cidForLex(value)
  const writer = CarBufferWriter.createWriter(new ArrayBuffer(body.blocks.length+512),{roots:[commit]})
  writer.write({cid:commit,bytes:encode(value)})
  for await (const block of car.blocks()) if (!block.cid.equals(body.commit)) writer.write(block)
  return wire({...body,rev:fields.rev,blocks:writer.close(),commit})
}
const method = keys.get(body.repo).verificationMethod[0]
for (const curve of ['secp256k1','prime256v1']) {
  const {publicKey,privateKey,prefix,multikey} = keyPair(curve)
  method.publicKeyMultibase = multikey
  const bytes = encode(unsigned)
  const low = issue(bytes,privateKey), high = issue(bytes,privateKey,true)
  assert(verify('sha256',bytes,{key:publicKey,dsaEncoding:'ieee-p1363'},high))
  await run([await resign(low)],1)
  const future={...unsigned,rev:'jzzzzzzzzzzzz'}
  await run([await resign(issue(encode(future),privateKey),future)],0)
  await run([await resign(high)],0)
  await run([await resign(low.subarray(1))],0)
  const damaged = Buffer.from(low)
  damaged[0] ^= 1
  await run([await resign(damaged)],0)
  method.publicKeyMultibase = base58btc.encode(Buffer.concat([Buffer.from(prefix),Buffer.of(2),Buffer.alloc(32,255)]))
  await run([await resign(low)],0)
}
console.log(`Verified ${frames.length} creates, update, delete, key reuse, identity/account invalidation and both curves; rejected invalid keys, high-S, truncated and bad signatures, duplicate revision, chain gap, wrong path, false delete, wrong root and duplicate operation.`)
