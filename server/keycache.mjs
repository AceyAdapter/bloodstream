// From the repository root: node server/keycache.mjs. All traffic is loopback.
import assert from 'node:assert/strict'
import {spawn,execFileSync} from 'node:child_process'
import {createHash} from 'node:crypto'
import {once} from 'node:events'
import {chmodSync,closeSync,existsSync,linkSync,lstatSync,mkdirSync,mkdtempSync,openSync,
  readFileSync,readdirSync,rmSync,statSync,symlinkSync,unlinkSync,utimesSync,writeFileSync} from 'node:fs'
import {createServer} from 'node:http'
import {tmpdir} from 'node:os'
import {join} from 'node:path'
import {cidForLex,encode} from '@atproto/lex-cbor'
import {CarBufferWriter} from '@ipld/car'
import {WebSocketServer} from 'ws'
import {commitFields,ordered,synthetic,service} from './signed-fixture.mjs'

// First synthetic commit from verification.mjs, with a fixed public key and
// low-S signature. Reconstruct the CAR independently of the Blood verifier.
const did = 'did:plc:'+'a'.repeat(24)
const publicKeyMultibase = 'zQ3shWu4AoRLpm2y16CmAQUUin4rPKp6yspcS9i9RJ3egj3GV'
const doc = {id:did,service,verificationMethod:[{id:'#atproto',controller:did,type:'Multikey',publicKeyMultibase}]}
const sig = Buffer.from('3z/+GOTtaMtyZd3oPuoH0AG7FUjII9a+/h6mQvBe6OQ2LJCYwUPgMuyAji1wdYSAR71HkHAbKdK7nGepQxskTw==','base64')
const path = 'app.bsky.feed.post/0', rev = '3lzzzzzzzzzza', time = '2026-01-01T00:00:00Z'
const record = {$type:'app.bsky.feed.post',text:'version 0'}
const cid = await cidForLex(record)
const node = {e:[{k:Buffer.from(path),p:0,t:null,v:cid}],l:null}
const data = await cidForLex(node)
const signed = {did,rev,data,prev:null,version:3,sig}
const commit = await cidForLex(signed)
const writer = CarBufferWriter.createWriter(new ArrayBuffer(4096),{roots:[commit]})
for (const [key,value] of [[commit,signed],[data,node],[cid,record]]) {
  writer.write({cid:key,bytes:encode(value)})
}
const wire = (t,body)=>Buffer.concat([encode({op:1,t}),encode(body)])
const frame = wire('#commit',{...commitFields,seq:1,repo:did,rev,since:null,prevData:null,commit,blocks:writer.close(),
  ops:[{path,action:'create',cid}],time})
const control = t=>wire(t,{did,time,seq:2,active:true})

const root = mkdtempSync(join(tmpdir(),'bloodstream-keycache-'))
const cache = join(root,'private')
let batch, lookups, available, resolveDocument
const http = createServer((req,res)=>{
  assert.equal(req.url,`/${did}`)
  lookups++
  if (!available) return res.writeHead(503).end()
  res.setHeader('Content-Type','application/json')
  res.end(JSON.stringify(resolveDocument(lookups)))
})
const ws = new WebSocketServer({server:http})
ws.on('connection', socket=>batch.forEach(b=>socket.send(b)))
http.listen(0,'127.0.0.1')
await once(http,'listening')
const port = http.address().port
const name = `local-${port}-${did}`
const file = join(cache,name)
async function run(expected, {dir=cache, frames=[frame], offline=false, rejected=false, directory=()=>doc}={}) {
  batch = frames
  available = !offline
  resolveDocument = directory
  lookups = 0
  const args = ['serve','--local',String(port),'--port','0','--count',String(batch.length),'--verify']
  if (dir) args.push('--key-cache',dir)
  const p = spawn(process.env.BLOODSTREAM_BIN || './target/bloodstream',args,{timeout:12000})
  let log = ''
  p.stderr.on('data',d=>{ log += d })
  const [code] = await once(p,'close')
  assert.equal(code,rejected ? 1 : 0,log)
  assert.equal(lookups,expected,log)
  if (rejected) assert.match(log,/rejected frame/,log)
  else assert(log.includes(`events=${frames.length} skipped=0 slow=0`),log)
}

try {
  await run(1)
  assert(!existsSync(cache))
  mkdirSync(cache,{mode:0o700})
  chmodSync(cache,0o755)
  await run(1)
  assert.deepEqual(readdirSync(cache),[])
  chmodSync(cache,0o700)
  await run(1)
  assert.deepEqual(readdirSync(cache),[name])
  assert.equal(statSync(file).mode & 0o777,0o600)
  const original = readFileSync(file)
  assert.deepEqual(JSON.parse(original.subarray(64,-32)),doc)
  await run(0,{offline:true})
  await run(1,{dir:null})
  assert.deepEqual(readFileSync(file),original,'a hit must not renew the TTL')

  // A copied entry is still bound to its original resolver and DID.
  const checksum = bytes=>createHash('sha256').update(bytes.subarray(0,-32)).digest().copy(bytes,bytes.length-32)
  for (const edit of [
    b=>b.writeBigUInt64BE(0n,8),
    b=>b.writeBigUInt64BE(BigInt(port+1),8),
    b=>b.fill(98,24,48),
    b=>b.writeBigUInt64BE(BigInt.asUintN(64,b.readBigUInt64BE(48)-300000000000n),48),
    b=>b.writeBigUInt64BE(b.readBigUInt64BE(56)-300000000000n,56),
    b=>b.writeBigUInt64BE(2n**64n-1n,56)
  ]) {
    const changed = Buffer.from(original)
    edit(changed)
    checksum(changed)
    writeFileSync(file,changed)
    await run(1)
  }
  const broken = Buffer.from(original)
  broken[broken.length-1] ^= 1
  for (const bytes of [broken,original.subarray(0,80),Buffer.concat([original,Buffer.alloc(65536)])]) {
    writeFileSync(file,bytes)
    await run(1)
  }
  // Readers holding the previous descriptor must never see an in-place rewrite.
  const old = openSync(file,'r')
  const before = readFileSync(file)
  try {
    utimesSync(file,1,1)
    await run(1,{offline:true,rejected:true})
    await run(1)
    assert.deepEqual(readFileSync(old),before)
    assert.notDeepEqual(readFileSync(file),before)
  } finally { closeSync(old) }

  const alias = join(root,'alias')
  symlinkSync(root,alias)
  await run(1,{dir:join(alias,'private')})
  const link = join(root,'link')
  symlinkSync(cache,link)
  await run(1,{dir:link+'/'})
  const other = join(root,'other')
  linkSync(file,other)
  await run(1)
  assert.equal(statSync(file).nlink,2)
  unlinkSync(file)
  symlinkSync(other,file)
  await run(1)
  assert(lstatSync(file).isSymbolicLink())
  unlinkSync(file)
  execFileSync('mkfifo',[file])
  await run(1)
  assert(lstatSync(file).isFIFO())
  unlinkSync(file)
  for(const other of [Buffer.of(),Buffer.from('BLDSTRM2'),Buffer.from('BLDSTRM3'),Buffer.from('unrelated private file')]) {
    writeFileSync(file,other,{mode:0o600})
    await run(1)
    assert.deepEqual(readFileSync(file),other)
    await run(0,{frames:[control('#identity')]})
    assert.deepEqual(readFileSync(file),other)
    unlinkSync(file)
  }
  await run(1)
  chmodSync(file,0o644)
  await run(1)
  assert.equal(statSync(file).mode & 0o777,0o644)
  chmodSync(file,0o600)

  for (const kind of ['#account','#identity']) {
    // A control by itself must invalidate even before any in-memory hit.
    await run(0,{frames:[control(kind)]})
    assert(!existsSync(file))
    await run(1)
    await run(1,{frames:ordered(control(kind),frame)})
    await run(0,{offline:true})
  }
  assert.deepEqual(readdirSync(cache),[name])

  // The first record and data root are the same as the static fixture.
  // The next two commits have a new signing key and nullable signed prev.
  const rotated=new Map()
  const {frames}=await synthetic(rotated)
  const newer=rotated.get(did)
  assert.notEqual(newer.verificationMethod[0].publicKeyMultibase,publicKeyMultibase)
  const oldCache=readFileSync(file)
  // Stale disk hit, but the directory still supplies the old key or is
  // unavailable. One attempt only, no publication of an unverified key.
  await run(1,{frames:[frames[2]],rejected:true})
  await run(1,{frames:[frames[2]],offline:true,rejected:true})
  assert.deepEqual(readFileSync(file),oldCache)
  await run(1,{frames:[frames[2]],directory:()=>newer})
  assert.deepEqual(JSON.parse(readFileSync(file).subarray(64,-32)),newer)
  await run(0,{frames:[frames[2],frames[4]],offline:true})
  // A warm memory hit can also go stale without an identity event.
  unlinkSync(file)
  await run(2,{frames:[frame,frames[2],frames[4]],directory:n=>n===1?doc:newer})
  await run(0,{frames:[frames[2]],offline:true})
  // A first, uncached failure is conclusive: no second attempt.
  await run(1,{frames:[frame],dir:null,directory:()=>newer,rejected:true})
  console.log('Signing key rotation: refreshed a stale memory or disk key once, preserved the cache after mismatch or outage.')
  console.log('PLC cache: verified restart reuse, invalidation, TTL, checksum, namespace, atomic replacement and safe path handling.')
} finally {
  ws.clients.forEach(s=>s.terminate())
  ws.close()
  http.closeAllConnections()
  http.close()
  rmSync(root,{recursive:true,force:true})
}
