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
import {issue,keyPair,synthetic} from './signed-fixture.mjs'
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
async function run(batch, expected, wrongKeyFrom=Infinity, delayed=false, workers=8) {
  let lookups = 0, active = 0, peak = 0
  const firstRepo = [...decodeAll(batch[0])][1].repo
  const invalid = delayed && expected<batch.length && [...decodeAll(batch[expected])][1].repo
  // Withhold one bulk response until a reader observes the verified prefix.
  // A verifier waiting for the entire window would deadlock this trial.
  const blocked = delayed && workers>1 && batch.length>8 && expected===batch.length && [...decodeAll(batch[6])][1].repo
  const firstMessage = Promise.withResolvers()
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
    const answer=()=>{ finished.push(doc.id); res.end(JSON.stringify(doc)) }
    if (doc.id===blocked) firstMessage.promise.then(answer)
    else if (delayed) setTimeout(answer,doc.id===firstRepo?100:10)
    else answer()
  })
  const ws = new WebSocketServer({server:http})
  const subscribed=Promise.withResolvers()
  if (!blocked) subscribed.resolve()
  ws.on('connection', socket=>subscribed.promise.then(()=>batch.forEach(b=>socket.send(b))))
  http.listen(0,'127.0.0.1')
  await once(http,'listening')
  const p = spawn(process.env.BLOODSTREAM_BIN || './target/bloodstream',['serve','--local',String(http.address().port),'--port','0',
    '--count',String(batch.length),'--verify',...(delayed?['--archive',history,'--lookup-workers',String(workers),
      '--key-cache',temp]:[])],{timeout:12000})
  let log = '', reader
  p.stderr.on('data',d=>{
    log+=d
    if (blocked && !reader && log.includes('\n') && log.startsWith('ws://127.0.0.1:')) {
      reader=new WebSocket(log.split('\n')[0])
      reader.once('open',subscribed.resolve)
      reader.once('message',data=>{
        assert.equal(JSON.parse(data).payload.did,firstRepo)
        firstMessage.resolve()
      })
    }
  })
  try {
    const [code] = await once(p,'close')
    assert.equal(code,expected===batch.length?0:1,log)
    assert(log.includes(`events=${expected} skipped=0 slow=0`),log)
    if (expected!==batch.length) assert.match(log,/rejected frame/,log)
    if (delayed) {
      if (workers>1) {
        assert(finished.length>=2 && finished[0]!==firstRepo,'expected out-of-order directory responses')
        assert(peak>=2 && peak<=workers,`unexpected lookup concurrency: ${peak}`)
      } else assert.equal(peak,1)
      const ids=Array.from(archiveRows(history),({payload})=>payload.did)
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
    assert.equal(await run(burst,12,Infinity,true),12)
    assert.equal(await run(burst,12,Infinity,true,1),12)
    // Response seven fails verification. An eighth lookup may finish first.
    await run(burst,6,Infinity,true)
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
await run([frames[0],frames[0]],1)
await run([frames[0],frames[2*keys.size]],1)
const [header,body] = decodeAll(frames[0])
const wire = b => Buffer.concat([encode(header),encode(b)])
// Same repository, next revision. A second lookup must only happen after a
// control event. The test directory returns a different key on that lookup.
const next = frames[keys.size]
assert.equal([...decodeAll(next)][1].repo,body.repo)
assert.equal(await run([frames[0],next],2,2),1)
for (const t of ['#identity','#account']) {
  const control = Buffer.concat([encode({op:1,t}),encode({did:body.repo,time:body.time,seq:body.seq,active:true})])
  assert.equal(await run([frames[0],control,next],3),2)
  assert.equal(await run([frames[0],control,next],2,2),2)
}
await run([wire({...body,ops:[{...body.ops[0],path:'app.bsky.feed.post/different'}]})],0)
await run([wire({...body,ops:[{...body.ops[0],action:'delete',cid:null}]})],0)
await run([wire({...body,commit:body.ops[0].cid})],0)
await run([wire({...body,ops:[...body.ops,...body.ops]})],0)

// Rebuild the CAR and root CID so only the signature check can reject the
// changed signature. Use independently generated Node/OpenSSL fixtures.
const car = await CarReader.fromBytes(body.blocks)
const unsigned = decode((await car.get(body.commit)).bytes)
delete unsigned.sig
async function resign(sig) {
  const value = {...unsigned,sig}
  const commit = await cidForLex(value)
  const writer = CarBufferWriter.createWriter(new ArrayBuffer(body.blocks.length+512),{roots:[commit]})
  writer.write({cid:commit,bytes:encode(value)})
  for await (const block of car.blocks()) if (!block.cid.equals(body.commit)) writer.write(block)
  return wire({...body,blocks:writer.close(),commit})
}
const method = keys.get(body.repo).verificationMethod[0]
for (const curve of ['secp256k1','prime256v1']) {
  const {publicKey,privateKey,prefix,multikey} = keyPair(curve)
  method.publicKeyMultibase = multikey
  const bytes = encode(unsigned)
  const low = issue(bytes,privateKey), high = issue(bytes,privateKey,true)
  assert(verify('sha256',bytes,{key:publicKey,dsaEncoding:'ieee-p1363'},high))
  await run([await resign(low)],1)
  await run([await resign(high)],0)
  await run([await resign(low.subarray(1))],0)
  const damaged = Buffer.from(low)
  damaged[0] ^= 1
  await run([await resign(damaged)],0)
  method.publicKeyMultibase = base58btc.encode(Buffer.concat([Buffer.from(prefix),Buffer.of(2),Buffer.alloc(32,255)]))
  await run([await resign(low)],0)
}
console.log(`Verified ${frames.length} creates, update, delete, key reuse, identity/account invalidation and both curves; rejected invalid keys, high-S, truncated and bad signatures, duplicate revision, chain gap, wrong path, false delete, wrong root and duplicate operation.`)
