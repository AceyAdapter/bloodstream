// Offline diff diagnostics and signed, loopback-only subscriber checks.
// Optional arguments: directories containing captured.frames and PLC documents.
import assert from 'node:assert/strict'
import {spawn,spawnSync} from 'node:child_process'
import {createHash} from 'node:crypto'
import {once} from 'node:events'
import {appendFileSync,mkdtempSync,readFileSync,rmSync} from 'node:fs'
import {createServer} from 'node:http'
import {tmpdir} from 'node:os'
import {join} from 'node:path'
import {isDeepStrictEqual} from 'node:util'
import {decodeAll,encode} from '@atproto/lex-cbor'
import {CarBufferWriter} from '@ipld/car'
import {CID} from 'multiformats/cid'
import {sha256} from 'multiformats/hashes/sha2'
import WebSocket,{WebSocketServer} from 'ws'
import {block,tree,commitFields,issue,keyPair,service} from './signed-fixture.mjs'
import {archiveRows,readJournal} from './archive-check.mjs'
import {expectedEvents,expectedMessage} from '../oracle.mjs'

const bin=process.env.BLOODSTREAM_BIN || 'target/bloodstream'
const did='did:plc:'+'d'.repeat(24)
const {privateKey,multikey}=keyPair('secp256k1')
const doc={id:did,service,verificationMethod:[{id:'#atproto',controller:did,type:'Multikey',publicKeyMultibase:multikey}]}
const collection='app.bsky.feed.post'
const path=k=>`${collection}/${k}`
const wire=b=>Buffer.concat([encode({op:1,t:'#commit'}),encode(b)])
const body=f=>[...decodeAll(f)][1]
const framed=frames=>Buffer.concat(frames.flatMap(f=>{
  const n=Buffer.alloc(4)
  n.writeUInt32BE(f.length)
  return [n,f]
}))

async function commit(seq,ops,data,blocks,prior) {
  const rev=`3lzzzzzzzzz${'234567abcdefghijklmnopqrstuvwxyz'[seq>>5]}${'234567abcdefghijklmnopqrstuvwxyz'[seq%32]}`
  const fields={did,rev,version:3,data,prev:prior?.commit??null}
  const signed=await block({...fields,sig:issue(encode(fields),privateKey)})
  const bytes=blocks.reduce((n,b)=>n+40+b.bytes.length,1024)
  const car=CarBufferWriter.createWriter(new ArrayBuffer(bytes),{roots:[signed.cid]})
  // Extra and repeated blocks are legal; the commit can appear last.
  for(const b of blocks) car.write(b)
  car.write(signed)
  return {...commitFields,seq,repo:did,rev,commit:signed.cid,since:prior?.rev??null,
    ...(prior?{prevData:prior.data}:{}),ops,blocks:car.close(),time:'2026-01-01T00:00:00Z'}
}

async function chain() {
  const frames=[],records=new Map()
  let prior
  async function step(writes,deletes=[],partial=false) {
    const seq=frames.length+1
    const ops=[],values=[]
    for(const k of writes) {
      const name=path(k),prev=records.get(name)
      const value=await block({$type:collection,text:`${seq}:${k}`})
      values.push(value)
      records.set(name,value.cid)
      ops.push({path:name,action:prev?'update':'create',cid:value.cid,...(prev?{prev}:{})})
    }
    for(const k of deletes) {
      const name=path(k),prev=records.get(name)
      assert(records.delete(name))
      ops.push({path:name,action:'delete',cid:null,prev})
    }
    const nodes=await tree(records)
    const data=nodes.at(-1).cid
    const included=partial?nodes.filter(b=>!prior.hashes.has(String(b.cid))):nodes
    if(partial) assert(included.length<nodes.length)
    const extra=values.length?[values[0],await block({unrelated:seq})]:[]
    const b=await commit(seq,ops,data,[...values,...included,...extra],prior)
    frames.push(wire(b))
    prior={...b,data,hashes:new Set(nodes.map(n=>String(n.cid)))}
  }
  await step([]) // empty genesis
  await step(['z','a','0','1','b','c','d','9adeb165882c']) // height 8, empty intermediate levels
  await step(['y','0','m'],['a','1']) // unsorted, mixed actions
  await step(['b'],[],true) // unchanged nodes absent from the CAR
  await step([],[],true) // revision only, same root, no MST blocks
  await step([],['9adeb165882c']) // root collapses
  await step([],['z','0','b','c','d','y','m']) // back to the empty root
  const many=Array.from({length:200},(_,i)=>`shared-prefix-${String(i).padStart(4,'0')}`)
  await step(many)
  await step(many.filter((_,i)=>i%3===0),many.filter((_,i)=>i%3!==0))
  return frames
}

function audit(frames,accept=true) {
  const input=Buffer.isBuffer(frames)?frames:framed(frames)
  const p=spawnSync(bin,['audit-diffs'],{input,encoding:'utf8',timeout:10000})
  assert.equal(p.status,accept?0:1,p.stderr)
  if(!accept) return assert.equal(p.stdout,'')
  const result=JSON.parse(p.stdout)
  const repositories=new Set(frames.map(f=>body(f).repo)).size
  assert.deepEqual(result,{signatures_checked:false,frames:frames.length,commits:frames.length,controls:0,
    operations:frames.reduce((n,f)=>n+body(f).ops.length,0),repositories,continuations:frames.length-repositories})
}

// Derive expectations directly from the input operations, including order
// within a commit. A failure must leave exactly the verified prefix on disk
// and on the subscriber, even with a valid frame queued after it.
async function publish(frames,valid=frames.length,dir,legacy=false,durable=false,existing=0) {
  const expected=frames.slice(0,valid).flatMap(f=>{
    const b=body(f)
    return b.ops.map(op=>[b.repo,b.rev,op.action,op.path,op.cid?.toString()])
  })
  const temp=mkdtempSync(join(tmpdir(),'bloodstream-inversion-'))
  const history=join(temp,'archive')
  let prefix
  if(existing) {
    assert(!legacy && !durable)
    const row=JSON.stringify({$type:'message',payload:{$type:'network.bsky.jetstream.subscribeEvents#commit',
      did,seq:1,collection,operation:'create'}})
    const seed=spawnSync(bin,['fanout','--v2','--archive',history,'--port','0'],
      {input:(row+'\n').repeat(existing),timeout:5000})
    assert.equal(seed.status,0,seed.stderr.toString())
    prefix=readFileSync(history)
    assert.equal([...archiveRows(history)].length,existing)
    if(valid) appendFileSync(history,Buffer.alloc(7)) // discard only this torn tail
  }
  const http=createServer((req,res)=>{
    assert.match(req.url,/^\/did:plc:[a-z2-7]{24}$/)
    res.setHeader('Content-Type','application/json')
    res.end(dir?readFileSync(join(dir,req.url.slice(1))):JSON.stringify(doc))
  })
  const relay=new WebSocketServer({server:http})
  const connected=once(relay,'connection')
  http.listen(0,'127.0.0.1')
  await once(http,'listening')
  const child=spawn(bin,['serve','--verify','--local',String(http.address().port),'--port','0',
    ...(legacy?['--legacy']:['--archive',history]),...(durable?['--init-resume']:[]),
    '--count',String(frames.length)],{timeout:15000})
  const done=once(child,'close')
  const ready=Promise.withResolvers()
  let log='',client
  child.stderr.setEncoding('utf8').on('data',s=>{
    log+=s
    const url=log.match(/^ws:\/\/127\.0\.0\.1:\d+\/[^\n]+\n/m)
    if(url) ready.resolve(url[0].trimEnd())
  })
  try {
    const [url,[socket,request]]=await Promise.race([Promise.all([ready.promise,connected]),
      done.then(()=>{throw Error(log)})])
    assert.match(url,/^ws:\/\/127\.0\.0\.1:\d+\//)
    assert.equal(request.url,'/xrpc/com.atproto.sync.subscribeRepos','local event count used as a relay cursor')
    const received=[]
    client=new WebSocket(url)
    client.on('message',data=>received.push(data))
    await once(client,'open')
    const closed=once(client,'close')
    for(const frame of frames) socket.send(frame)
    const [code]=await done
    const [closeCode]=await closed
    if(existing && !valid) {
      const stored=[...archiveRows(history)].length
      assert.equal(received.length,0,`rejected commit: ${received.length} published, ${stored-existing} saved: ${log}`)
      assert(readFileSync(history).equals(prefix),'changed the archive on rejection')
    }
    assert.equal(closeCode,1000,log)
    assert.equal(code,valid===frames.length?0:1,log)
    if(valid!==frames.length) assert(log.includes(`rejected frame ${valid+1},`),log)
    assert.equal(received.length,expected.length,log)
    let checked=0
    for(const item of expectedEvents(framed(frames.slice(0,valid)))) {
      const {did,kind,time,event}=item
      const message=JSON.parse(received[checked++])
      const micros=Number((time.match(/\.(\d+)/)?.[1]??'').padEnd(6,'0').slice(3,6))
      const reference=legacy?{did,kind,time_us:Date.parse(time)*1000+micros,cursor:checked,[kind]:event}:
        expectedMessage(item,existing+checked)
      assert(isDeepStrictEqual(message,reference),`independent record mismatch at ${checked}`)
    }
    assert.equal(checked,received.length)
    if(legacy) return checked
    const journal=durable && readJournal(history,`ws://127.0.0.1:${http.address().port}/xrpc/com.atproto.sync.subscribeRepos`)
    if(durable) assert.equal(journal.length,valid)
    const rows=durable?journal.flatMap(tx=>tx.events):[...archiveRows(history)].slice(existing)
    if(existing) assert(readFileSync(history).subarray(0,prefix.length).equals(prefix))
    assert.equal(rows.length,expected.length,log)
    for(const [i,{row,payload:p}] of rows.entries()) {
      assert(row.equals(received[i]),`subscriber mismatch at ${i+1}`)
      assert.deepEqual([p.did,p.rev,p.operation,`${p.collection}/${p.rkey}`,p.cid],expected[i])
    }
    return rows.length
  } finally {
    if(child.exitCode===null) child.kill()
    client?.terminate()
    for(const s of relay.clients) s.terminate()
    relay.close()
    http.closeAllConnections()
    http.close()
    await done
    rmSync(temp,{recursive:true,force:true})
  }
}

const frames=await chain()
audit(frames)
audit(framed(frames).subarray(0,-1),false)
audit(Buffer.alloc(0),false)
const deliveries=await publish(frames)
assert.equal(await publish(frames,frames.length,undefined,true),deliveries)
const [empty,created,mixed,partial,unchanged]=frames.map(body)
// A canonical single-create with a 64-bit sequence and non-null since is
// the common relay layout. Add an extension to force generic decoding of
// the same commit. Compare both paths with a known signed previous head.
const commonRecord=await block({$type:collection,text:'single create'})
const commonTree=await tree(new Map([[path('0'),commonRecord.cid]]))
const beforeCreate=wire({...empty,seq:2**32})
const common={...await commit(2,[{action:'create',path:path('0'),cid:commonRecord.cid}],
  commonTree[0].cid,[commonTree[0],commonRecord],{...empty,data:created.prevData}),
  seq:2**32+1}
const specialized=frame=>{
  const p=spawnSync(bin,['stats',collection],{input:framed([frame]),encoding:'utf8'})
  assert.equal(p.status,0,p.stderr)
  return JSON.parse(p.stdout).specialized
}
assert.equal(specialized(wire(common)),1)
assert.equal(specialized(wire({...common,future:true})),0)
for(const extension of [{},{future:true}]) {
  const pair=change=>[beforeCreate,wire({...common,...extension,...change})]
  audit(pair({}))
  await publish(pair({}),2,undefined,false,true)
  for(const change of [{since:common.rev},{since:''},{prevData:common.commit},{commit:common.prevData},
    {ops:[{...common.ops[0],cid:common.commit}]},{ops:[{...common.ops[0],path:path('1')}]},
    {time:'2026-01-01T00:00:00-00:00'},{seq:2**32}]) {
    audit(pair(change),false)
    await publish(pair(change),1)
  }
}
// Changing the width of a text or integer argument cannot bypass the
// canonical decoder. The value encoded by each mutation remains valid.
const commonBytes=wire(common)
for(const [src,dst] of [
  [Buffer.from('637365711b0000000100000001','hex'),Buffer.from('637365711b0000000000000001','hex')],
  [Buffer.concat([Buffer.from('637265766d','hex'),Buffer.from(common.rev)]),
    Buffer.concat([Buffer.from('63726576780d','hex'),Buffer.from(common.rev)])]
]) {
  const i=commonBytes.indexOf(src)
  assert(i>=0)
  const bad=Buffer.concat([commonBytes.subarray(0,i),dst,commonBytes.subarray(i+src.length)])
  audit([bad],false)
  await publish([bad],0)
}
const [create,update,,del]=mixed.ops
const replace=(op,original=op)=>mixed.ops.map(o=>o.path===original.path?op:o)
const noPrev=({prev,...rest})=>rest
const mutations=[
  {...mixed,ops:[]},...mixed.ops.map(skip=>({...mixed,ops:mixed.ops.filter(op=>op!==skip)})),
  {...mixed,ops:replace({...noPrev(update),action:'create'})},
  {...mixed,ops:replace({...create,action:'update',prev:update.prev})},
  {...mixed,ops:replace({...create,prev:update.prev})},
  {...mixed,ops:replace({...update,prev:update.cid})},
  {...mixed,ops:replace({...update,prev:del.prev})},
  {...mixed,ops:replace({...del,prev:update.prev})},
  {...mixed,ops:replace(noPrev(update))},
  {...mixed,ops:replace(noPrev(del))},
  {...mixed,ops:replace({...del,path:path('not-present')},del)},
  {...mixed,ops:[...mixed.ops,create]},
  {...mixed,prevData:empty.commit},
  {...mixed,since:mixed.rev},
  {...mixed,seq:-1}, {...mixed,seq:0}
]
for(const b of mutations) {
  assert(!wire(b).equals(frames[2]),'test mutation did not change the envelope')
  audit([wire(b)],false)
  await publish([...frames.slice(0,2),wire(b),frames[3]],2)
}
audit([wire({...created,ops:created.ops.slice(1)})],false)
// The JS encoder refuses 2^53. Start at the largest safe sequence and
// increment the CBOR uint64 in place to test the receiver's upper bound.
const boundary=wire({...mixed,seq:Number.MAX_SAFE_INTEGER})
audit([boundary])
const position=boundary.indexOf(Buffer.from('637365711b001fffffffffffff','hex'))
assert(position>=0)
boundary.writeBigUInt64BE(2n**53n,position+5)
audit([boundary],false)
await publish([boundary],0)
for(const seq of [1,2]) {
  const reordered=[frames[0],frames[1],wire({...mixed,seq}),frames[3]]
  audit(reordered,false)
  await publish(reordered,2)
}
audit([wire({...empty,time:'invalid'})],false)
audit([wire({...unchanged,prevData:empty.commit})],false)
audit([wire({...partial,ops:[...partial.ops,{action:'delete',path:path('zz'),cid:null,prev:del.prev}]})],false)
const {prevData,...noRoot}=partial
audit([wire(noRoot)],false)
// First sight only establishes consistency with the asserted predecessor.
// Here the first two signed commits independently anchor the true prior
// root. Rewriting the unsigned diff and prevData together must then fail.
const rewritten=wire({...mixed,ops:[],prevData})
audit([rewritten])
audit([frames[0],frames[1],rewritten],false)
await publish([frames[0],frames[1],rewritten,frames[3]],2)

// Sign malformed trees afresh, so the signature and CAR hashes are valid.
const v=await block({$type:collection,text:'fixture'})
const entry=(key,p=0,t=null)=>({k:Buffer.from(key),p,t,v:v.cid})
const subtree=await block({e:[entry(path('0'))],l:null})
const malformed=[
  {l:null,e:[entry(path('0')),entry(path('1'))]}, // prefix must be maximal
  {l:null,e:[entry(path('0')),entry('a',path('').length)]}, // mixed heights
  {l:subtree.cid,e:[]}, // unnecessary top level
  {l:null,e:[entry(path('c'),0,subtree.cid)]}, // smaller key on right
  {l:subtree.cid,e:[entry(path('c'),0,subtree.cid)]}, // repeated child
  {l:subtree.cid,e:[entry(path('a'))]}, // skipped level
  {l:null,e:[entry(path('0'),0,subtree.cid)]}, // child below level zero
  {l:null,e:[entry(path('0'),1)]}
]
for(const node of malformed) {
  const root=await block(node)
  const first=node.e[0]?.k.toString()??path('0')
  const ops=[{path:first,action:'create',cid:v.cid}]
  const frame=wire(await commit(1,ops,root.cid,[root,subtree,v]))
  audit([frame],false)
  await publish([frame],0)
}
// Give malformed encodings valid block CIDs and signatures. The record and
// operation are unchanged. A permissive decoder could otherwise accept
// the same logical tree under multiple distinct binary representations.
const canonical=Buffer.from(subtree.bytes)
const change=(from,to)=>{
  const old=Buffer.from(from,'hex'),at=canonical.indexOf(old)
  assert(at>=0)
  return Buffer.concat([canonical.subarray(0,at),Buffer.from(to,'hex'),canonical.subarray(at+old.length)])
}
const invalidNodes=[
  change('a26165','b8026165'),change('616581','61659801'),change('a4616b','b804616b'),
  change('616b54','616b5814'),change('617000','61701800'),change('617000','6170190000'),
  change('6174f6','6174f7'),change('d82a5825','d9002a5825'),change('d82a5825','d82a590025'),
  change('0001711220','0001551220'),Buffer.concat([canonical,Buffer.of(0)])
]
for(const bytes of invalidNodes) {
  const node={bytes,cid:CID.createV1(0x71,await sha256.digest(bytes))}
  const frame=wire(await commit(1,[{path:path('0'),action:'create',cid:v.cid}],node.cid,[node,v]))
  audit([frame],false)
  await publish([frame],0)
}
const oversized=await block({$type:collection,text:'x'.repeat(1000000)})
const largeRoot=await block({l:null,e:[{...entry(path('0')),v:oversized.cid}]})
const largeOps=[{path:path('0'),action:'create',cid:oversized.cid}]
const large=wire(await commit(1,largeOps,largeRoot.cid,[largeRoot,oversized]))
audit([large],false)
await publish([large],0)
// The binary record fits the CAR and record limits, but base64 expands
// the second event past the fanout limit. Never send just the first row.
const expands=await block({$type:collection,binary:Buffer.alloc(800000)})
const expandedRoot=await block({l:null,e:[entry(path('0')),{...entry('1',path('').length),v:expands.cid}]})
const expandedOps=[v,expands].map(({cid},i)=>({path:path(i),action:'create',cid}))
const expanded=wire(await commit(1,expandedOps,expandedRoot.cid,[expandedRoot,v,expands]))
audit([expanded],false)
await publish([expanded],0)
await publish([expanded],0,undefined,true)
const second=wire(await commit(2,expandedOps,expandedRoot.cid,[expandedRoot,v,expands],{...empty,data:created.prevData}))
await publish([frames[0],second,frames[1]],1,undefined,false,true)
// On reopening an ordinary archive the width of the final local sequence
// can change. Make the last row fit exactly at seq 9, but overflow at 10.
async function boundaryCommit(text) {
  const value=await block({$type:collection,text})
  const root=await block({l:null,e:[entry(path('0')),{...entry('1',path('').length),v:value.cid}]})
  const ops=[v,value].map(({cid},i)=>({path:path(i),action:'create',cid}))
  return wire(await commit(1,ops,root.cid,[root,v,value]))
}
const lastSize=(frame,seq)=>Buffer.byteLength(JSON.stringify(expectedMessage([...expectedEvents(framed([frame]))][1],seq)))
const room=1048576-lastSize(await boundaryCommit(''),9)
const exact=await boundaryCommit('"'.repeat(500000)+'x'.repeat(room-1000000))
assert.equal(lastSize(exact,9),1048576)
assert.equal(lastSize(exact,10),1048577)
await publish([exact],1,undefined,false,false,7)
await publish([exact],0,undefined,false,false,8)
console.log('Ordinary archive restart: accepted a 1 MiB final row at sequence 9; rejected the whole commit at sequence 10.')
console.log(`MST inversion: ${frames.length} signed commits, ${deliveries} events in both formats, empty, partial, mixed and 200-op diffs; ${mutations.length} altered envelopes, ${malformed.length} malformed trees and ${invalidNodes.length} bad node encodings rejected before delivery.`)

// Every case gets a correctly signed new tree. A valid signature alone
// cannot tell us that the content describes the collection in the path.
async function recordCase(value,accept) {
  const record=await block(value)
  const tree=await block({l:null,e:[{...entry(path('0')),v:record.cid}]})
  const ops=[{path:path('0'),action:'create',cid:record.cid}]
  const frame=wire(await commit(1,ops,tree.cid,[tree,record]))
  audit([frame],accept)
  await publish([frame],Number(accept))
}
const ref=CID.createV1(0x55,await sha256.digest(Buffer.of()))
const blob={$type:'blob',ref,mimeType:'image/jpeg',size:0}
const valid={$type:collection,media:[blob],value:Buffer.of(1),nested:{$type:'com.example.defs#post',ref:v.cid}}
await recordCase(valid,true)
await recordCase({$type:collection,old:{cid:ref.toString(),mimeType:blob.mimeType},$future:'ignored'},true)
const deep=Array.from({length:126}).reduce(v=>[v],Buffer.of(1))
await recordCase({$type:collection,deep},true)
await recordCase({$type:collection,deep:[deep]},false)
const invalid=[
  {nested:{$type:collection}},...['app.bsky.feed.like',`${collection}#main`,'',null,42].map($type=>({$type})),
  ...[{$type:null},{$type:''},{$type:1},{$bytes:'QQ=='},{$link:v.cid.toString()},{$link:'bad',other:1},
    ...['ref','size','mimeType'].map(k=>Object.fromEntries(Object.entries(blob).filter(([name])=>name!==k))),
    ...[{ref:v.cid},{ref:ref.toString()},{size:-1},{size:'1'},{size:false},{mimeType:''},{mimeType:1}].map(fields=>({...blob,...fields}))
  ].map(nested=>({$type:collection,items:[nested]}))
]
for(const value of invalid) await recordCase(value,false)
console.log(`Record validation: accepted current and legacy blob examples; rejected ${invalid.length} signed records with invalid types, ambiguous maps or malformed blobs.`)

// Exercise the full NSID and record-key limits together. Use two adjacent
// height-zero keys so the second has a two-byte CBOR prefix length of 829.
const longest=['a'.repeat(63),'b'.repeat(63),'c'.repeat(63),'d'.repeat(63),'e'.repeat(61)].join('.')
assert.equal(longest.length,317)
const stem='o'.repeat(511)
const paths=[...'0123456789abcdef'].map(c=>`${longest}/${stem}${c}`)
  .filter(p=>createHash('sha256').update(p).digest()[0]>=64).slice(0,2)
assert.equal(paths.length,2)
assert(paths.every(p=>p.length===830))
const wide=await block({$type:longest,text:'long path'})
const nodes=await tree(new Map(paths.map(p=>[p,wide.cid])))
assert.equal(nodes.length,1)
const first=await commit(1,paths.map(path=>({action:'create',path,cid:wide.cid})),nodes[0].cid,[wide,...nodes])
const remaining=await tree(new Map([[paths[1],wide.cid]]))
const drop=await commit(2,[{action:'delete',path:paths[0],cid:null,prev:wide.cid}],remaining[0].cid,
  remaining,{...first,data:nodes[0].cid})
const longChain=[wire(first),wire(drop)]
audit(longChain)
assert.equal(await publish(longChain,2,undefined,false,true),3)
assert.equal(await publish(longChain,2,undefined,true),3)
for (const [nsid,key] of [[longest+'e','rkey'],[collection,stem+'12']]) {
  const record=await block({$type:nsid})
  const path=`${nsid}/${key}`
  const nodes=await tree(new Map([[path,record.cid]]))
  const frame=wire(await commit(1,[{action:'create',path,cid:record.cid}],nodes[0].cid,[record,...nodes]))
  audit([frame],false)
  await publish([frame],0)
}
console.log('Signed paths: 317-byte NSID, 512-byte record keys and a compressed sibling survived both formats and deletion. Both over-limit components rejected.')

for(const dir of process.argv.slice(2)) {
  const input=readFileSync(join(dir,'captured.frames'))
  const real=[]
  for(let i=0;i<input.length;) {
    const end=i+4+input.readUInt32BE(i)
    assert(end<=input.length)
    real.push(input.subarray(i+4,end))
    i=end
  }
  audit(real)
  const count=await publish(real,real.length,dir)
  assert.equal(await publish(real,real.length,dir,true),count)
  let rejected=0
  for(const action of ['create','update','delete','multi']) {
    const match=b=>action==='multi'?b.ops.length>1:b.ops.some(o=>o.action===action)
    const i=real.findIndex(f=>match(body(f)))
    if(i<0) continue
    const b=body(real[i])
    const index=action==='multi'?1:b.ops.findIndex(o=>o.action===action)
    const missing=wire({...b,ops:b.ops.filter((_,j)=>j!==index)})
    audit([missing],false)
    await publish([...real.slice(0,i),missing,...real.slice(i+1,i+3)],i,dir)
    rejected++
  }
  console.log(`Captured replay: ${real.length} verified commits, ${count} events, ${rejected} omissions rejected; subscriber and archive matched.`)
}
