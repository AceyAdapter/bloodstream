// Signed, local-only integration tests. Pass a directory created by .cache/fixture.
import assert from 'node:assert/strict'
import {spawn} from 'node:child_process'
import {once} from 'node:events'
import {readFileSync,readdirSync} from 'node:fs'
import {createServer} from 'node:http'
import {resolve} from 'node:path'
import {WebSocketServer} from 'ws'
import {cidForLex,decode,decodeAll,encode} from '@atproto/lex-cbor'
import {CarReader,CarBufferWriter} from '@ipld/car'
import {generateKeyPairSync,sign,ECDH} from 'node:crypto'
import {base58btc} from 'multiformats/bases/base58'

const dir = resolve(process.argv[2])
const keys = new Map(readdirSync(dir).filter(p=>p.startsWith('did:')).map(p=>[p,JSON.parse(readFileSync(resolve(dir,p)))]))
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
const frames = read('signed.frames')
async function run(batch, expected, wrongKey=false) {
  const http = createServer((req,res)=>{
    const doc = structuredClone(keys.get(req.url.slice(1)))
    if (!doc) return res.writeHead(404).end()
    if (wrongKey) doc.verificationMethod[0].publicKeyMultibase =
      [...keys.values()].find(k=>k.id!==doc.id).verificationMethod[0].publicKeyMultibase
    res.setHeader('Content-Type','application/json')
    res.end(JSON.stringify(doc))
  })
  const ws = new WebSocketServer({server:http})
  ws.on('connection', socket=>batch.forEach(b=>socket.send(b)))
  http.listen(0,'127.0.0.1')
  await once(http,'listening')
  const p = spawn('./target/bloodstream',['serve','--local',String(http.address().port),'--port','0',
    '--count',String(batch.length),'--verify'],{timeout:12000})
  let log = ''
  p.stderr.on('data',d=>{ log += d })
  try {
    const [code] = await once(p,'close')
    assert.equal(code,expected===batch.length?0:1,log)
    assert(log.includes(`events=${expected} skipped=0 slow=0`),log)
    if (expected!==batch.length) assert.match(log,/rejected frame/,log)
  } finally {
    ws.clients.forEach(s=>s.terminate())
    ws.close()
    http.closeAllConnections()
    http.close()
  }
}
const mutations = read('mutations.frames')
assert.deepEqual(mutations.map(f=>[...decodeAll(f)][1].ops[0].action),['update','delete'])
await run([...frames,...mutations],frames.length+2)
await run([frames[0]],0,true)
await run([frames[0],frames[0]],1)
await run([frames[0],frames[2*keys.size]],1)
const [header,body] = decodeAll(frames[0])
const wire = b => Buffer.concat([encode(header),encode(b)])
await run([wire({...body,ops:[{...body.ops[0],path:'app.bsky.feed.post/different'}]})],0)
await run([wire({...body,ops:[{...body.ops[0],action:'delete',cid:null}]})],0)
await run([wire({...body,commit:body.ops[0].cid})],0)
await run([wire({...body,ops:[...body.ops,...body.ops]})],0)

// Exercise the other supported curve and a bad signature independently of
// CAR integrity: rebuild the CAR and root CID for each signed test record.
const {publicKey,privateKey} = generateKeyPairSync('ec',{namedCurve:'prime256v1'})
const jwk = publicKey.export({format:'jwk'})
const point = ECDH.convertKey(Buffer.concat([Buffer.of(4),Buffer.from(jwk.x,'base64url'),Buffer.from(jwk.y,'base64url')]),
  'prime256v1',undefined,undefined,'compressed')
keys.get(body.repo).verificationMethod[0].publicKeyMultibase = base58btc.encode(Buffer.concat([Buffer.of(0x80,0x24),point]))
const car = await CarReader.fromBytes(body.blocks)
const unsigned = decode((await car.get(body.commit)).bytes)
delete unsigned.sig
let sig
do {
  sig = sign('sha256',encode(unsigned),{key:privateKey,dsaEncoding:'ieee-p1363'})
} while (sig[32]>=0x7f)
async function resign(sig) {
  const value = {...unsigned,sig}
  const commit = await cidForLex(value)
  const writer = CarBufferWriter.createWriter(new ArrayBuffer(body.blocks.length+512),{roots:[commit]})
  writer.write({cid:commit,bytes:encode(value)})
  for await (const block of car.blocks()) if (!block.cid.equals(body.commit)) writer.write(block)
  return wire({...body,blocks:writer.close(),commit})
}
await run([await resign(sig)],1)
sig[0] ^= 1
await run([await resign(sig)],0)
console.log(`Verified ${frames.length} creates, update, delete and P-256; rejected bad signature, wrong key, duplicate revision, chain gap, wrong path, false delete, wrong root and duplicate operation.`)
