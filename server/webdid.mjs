// Loopback-only signed commits. Every rejection must publish zero events;
// malformed DIDs must also make zero HTTP requests.
import assert from 'node:assert/strict'
import {spawn} from 'node:child_process'
import {once} from 'node:events'
import {createServer} from 'node:http'
import {cidForLex,encode} from '@atproto/lex-cbor'
import {CarBufferWriter} from '@ipld/car'
import {base58btc} from 'multiformats/bases/base58'
import {WebSocketServer} from 'ws'
import {commitFields,issue,keyPair,service} from './signed-fixture.mjs'

const path = 'app.bsky.feed.post/one'
const record = {$type:'app.bsky.feed.post',text:'signed did:web fixture'}
const cid = await cidForLex(record)
const tree = {e:[{k:Buffer.from(path),p:0,t:null,v:cid}],l:null}
const data = await cidForLex(tree)
async function frame(did,key) {
  const rev = '3lzzzzzzzzzza'
  const unsigned = {did,rev,data,prev:null,version:3}
  const signed = {...unsigned,sig:issue(encode(unsigned),key.privateKey)}
  const commit = await cidForLex(signed)
  const writer = CarBufferWriter.createWriter(new ArrayBuffer(4096),{roots:[commit]})
  writer.write({cid:commit,bytes:encode(signed)})
  writer.write({cid:data,bytes:encode(tree)})
  writer.write({cid,bytes:encode(record)})
  const body = {...commitFields,seq:1,repo:did,rev,since:null,prevData:null,commit,blocks:writer.close(),
    ops:[{path,action:'create',cid}],time:'2026-01-01T00:00:00Z'}
  return Buffer.concat([encode({op:1,t:'#commit'}),encode(body)])
}

const did = 'did:web:alice-2.example.org'
const k256 = keyPair('secp256k1')
const p256 = keyPair('prime256v1')
const method = {id:`${did}#atproto`,controller:did,type:'Multikey',publicKeyMultibase:k256.multikey}
const doc = {id:did,service,verificationMethod:[method]}
let checks = 0
async function run(label,{repo=did,key=k256,body=doc,status=200,accept=false,lookup=true}={}) {
  const event = await frame(repo,key)
  const seen = []
  const http = createServer((req,res)=>{
    seen.push([req.method,req.headers.host,req.url])
    res.setHeader('Content-Type','application/did+ld+json')
    if (status===302 && seen.length===1) {
      return res.writeHead(302,{location:`http://127.0.0.1:${http.address().port}/redirect`}).end()
    }
    res.statusCode = status===302 ? 200 : status
    res.end(typeof body==='string' ? body : JSON.stringify(body))
  })
  const ws = new WebSocketServer({server:http})
  ws.on('connection',socket=>socket.send(event))
  http.listen(0,'127.0.0.1')
  await once(http,'listening')
  const port = String(http.address().port)
  const p = spawn(process.env.BLOODSTREAM_BIN || './target/bloodstream',
    ['serve','--local',port,'--port','0','--count','1','--verify'],{timeout:12000})
  let log = ''
  p.stderr.on('data',d=>{ log += d })
  try {
    const [code] = await once(p,'close')
    const detail = `${label}: ${log}`
    assert.equal(code,accept ? 0 : 1,detail)
    assert(log.includes(`events=${accept ? 1 : 0} skipped=0 slow=0`),detail)
    if (!accept) assert.match(log,/rejected frame/,detail)
    assert.deepEqual(seen,lookup ? [['GET',`127.0.0.1:${port}`,`/${repo}`]] : [],detail)
    checks++
  } finally {
    ws.clients.forEach(s=>s.terminate())
    ws.close()
    http.closeAllConnections()
    http.close()
  }
}

await run('absolute method',{accept:true})
await run('relative method',{accept:true,key:p256,body:{...doc,verificationMethod:[
  {...method,id:'#other'},{...method,id:'#atproto',publicKeyMultibase:p256.multikey}
]}})
const maxHost = [63,63,63,61].map(n=>'x'.repeat(n)).join('.')
for (const repo of ['did:web:xn--bcher-kva.test',`did:web:${maxHost}`]) {
  const body = {id:repo,service,verificationMethod:[{...method,id:`${repo}#atproto`,controller:repo}]}
  await run(repo,{repo,body,accept:true})
}
await run('wrong signing key',{key:keyPair('secp256k1')})
await run('redirect',{status:302})
await run('non-200',{status:404})
await run('multi-read document at the limit',{body:JSON.stringify(doc).padEnd(65536),accept:true})
await run('oversized valid JSON',{body:JSON.stringify(doc).padEnd(65537)})
await run('malformed JSON',{body:'{'})
await run('duplicate escaped id',{body:JSON.stringify(doc).replace('{','{"\\u0069d":"did:web:other.org",')})
await run('duplicate controller',{body:JSON.stringify(doc).replace('"controller":','"controller":"other","controller":')})
await run('wrong subject',{body:{...doc,id:'did:web:other.org'}})
await run('wrong methods type',{body:{...doc,verificationMethod:method}})
await run('duplicate atproto',{body:{...doc,verificationMethod:[method,{...method,id:'#atproto'}]}})
const pds = service[0]
await run('absolute service id',{accept:true,body:{...doc,service:[
  {id:'#other',type:'Other'}, {...pds,id:`${did}#atproto_pds`,serviceEndpoint:'https://PDS.example.org:9443/'}
]}})
for (const entries of [undefined,null,pds,[],[null],[{...pds,type:'Other'}],
  [{...pds,id:'did:web:other.org#atproto_pds'}],[{...pds,serviceEndpoint:'http://pds.example.org'},pds],
  ...[undefined,42,'https://user@a.org','https://a.org/path','https://a.org:65536','https://x.org#','https://x.org?x',
    'http://127.0.0.1:2','https://127.0.0.1','https://a.org:443/..'].map(serviceEndpoint=>[{...pds,serviceEndpoint}])
]) await run('invalid PDS service',{body:{...doc,service:entries}})
await run('duplicate PDS endpoint',{body:JSON.stringify(doc).replace('"serviceEndpoint":','"serviceEndpoint":"other","serviceEndpoint":')})
for (const change of [
  {id:'did:web:other.org#atproto'},{id:'#other'},{controller:'did:web:other.org'},{controller:undefined},
  {type:'JsonWebKey2020'},{publicKeyJwk:{}},{publicKeyMultibase:undefined},{publicKeyMultibase:'z0'},
  {publicKeyMultibase:'z1'+k256.multikey.slice(1)}
]) await run(`bad method ${Object.keys(change)}`,{body:{...doc,verificationMethod:[{...method,...change}]}})
for (const key of [k256,p256]) {
  const publicKeyMultibase = base58btc.encode(Buffer.concat([key.prefix,Buffer.of(2),Buffer.alloc(32,255)]))
  await run('invalid point',{key,body:{...doc,verificationMethod:[{...method,publicKeyMultibase}]}})
}

for (const repo of [
  'did:key:example.org','did:plc:abc','did:plc:'+'0'.repeat(24),
  ...['','localhost','a.localhost','metadata.google.internal','host.local','example','example.123','127.0.0.1',
    '127.1','0x7f000001','[::1]','example.org:443','example.org%3A443','example.org:user','example.org/path',
    'example.org?foo','example.org#foo','user@example.org','example.org\\evil.com','example.org\r\nHost: evil.com',
    '.example.org','example..org','example.org.','-bad.org','bad-.org','a_b.org','Example.org','é.org',
    'x'.repeat(64)+'.org',maxHost+'x'].map(host=>'did:web:'+host)
]) await run(JSON.stringify(repo),{repo,lookup:false})
console.log(`Passed ${checks} loopback did:web checks: signed commits on both curves, document binding, redirects, size limits and malformed identities.`)
