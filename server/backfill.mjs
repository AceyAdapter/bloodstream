// Full repositories with independent keys/MST construction. No external I/O.
import assert from 'node:assert/strict'
import {spawn,spawnSync} from 'node:child_process'
import {createHash} from 'node:crypto'
import {once} from 'node:events'
import {mkdtempSync,readFileSync,rmSync,statSync,symlinkSync,writeFileSync,truncateSync} from 'node:fs'
import {createServer} from 'node:http'
import {tmpdir} from 'node:os'
import {join} from 'node:path'
import {encode,decode} from '@atproto/lex-cbor'
import {lexToJson} from '@atproto/lex-json'
import {CarBufferWriter} from '@ipld/car'
import WebSocket,{WebSocketServer} from 'ws'
import {block,tree,issue,keyPair,service,commitFields} from './signed-fixture.mjs'
import {readJournal} from './archive-check.mjs'

const bin=process.env.BLOODSTREAM_BIN||'target/bloodstream'
const tmp=mkdtempSync(join(tmpdir(),'bloodstream-backfill-'))
const file=join(tmp,'repo.car'),document=join(tmp,'doc.json'),archive=join(tmp,'log')
const did='did:plc:'+'a'.repeat(24),other='did:plc:'+'b'.repeat(24)
const collection='app.bsky.feed.post'
const time='2026-01-01T00:00:00.000000Z'
const k=keyPair('secp256k1'),p=keyPair('prime256v1')
const doc=key=>({id:did,service,verificationMethod:[{id:'#atproto',controller:did,type:'Multikey',publicKeyMultibase:key.multikey}]})
const wire=(t,body)=>Buffer.concat([encode({op:1,t}),encode(body)])
function car(root,blocks) {
  const writer=CarBufferWriter.createWriter(new ArrayBuffer(blocks.reduce((n,b)=>n+64+b.bytes.length,512)),{roots:[root]})
  for(const b of blocks)writer.write(b)
  return Buffer.from(writer.close())
}
async function repo(rev,entries,key=k,prev=null,high=false) {
  const nodes=await tree(new Map([...entries].map(([path,b])=>[path,b.cid])))
  const data=nodes.at(-1).cid
  const fields={did,version:3,data,rev,prev}
  const signed=await block({...fields,sig:issue(encode(fields),key.privateKey,high)})
  const root=signed.cid
  const values=[...new Set(entries.values())]
  const bytes=car(root,[...nodes,...values,signed])
  const sync=seq=>wire('#sync',{seq,did,time,rev,blocks:car(root,[signed])})
  return {bytes,sync,rev,root,nodes,values,signed,data,entries}
}
function expectRows(rows,snapshot,first=1,stamp) {
  const ordered=[...snapshot.entries.keys()].sort()
  assert.equal(rows.length,ordered.length)
  stamp??=rows[0]?.payload.time
  if(rows.length)assert(Number.isFinite(Date.parse(stamp)))
  for(const [i,path] of ordered.entries()){
    const b=snapshot.entries.get(path)
    const [collection,rkey]=path.split('/')
    assert.deepEqual(rows[i],{$type:'message',payload:{$type:'network.bsky.jetstream.subscribeEvents#commit',
      did,seq:first+i,time:stamp,witnessedAt:stamp,rev:snapshot.rev,operation:'create',collection,rkey,
      cid:String(b.cid),record:lexToJson(decode(b.bytes)),
      ...(first>1?{bloodstreamBackfill:{index:i+1,records:ordered.length}}:{})}})
  }
}
const saved=['backfill',did,'--car',file,'--document',document]
function run(args,status=0) {
  const result=spawnSync(bin,args,{encoding:'utf8',timeout:12000,maxBuffer:16<<20})
  assert.equal(result.status,status,result.stderr)
  if(status)assert.equal(result.stdout,'','rejection emitted part of a snapshot')
  return result
}
const rows=stdout=>stdout?stdout.trimEnd().split('\n').map(line=>JSON.parse(line)):[]
function check(snapshot,key=k) {
  writeFileSync(file,snapshot.bytes)
  writeFileSync(document,JSON.stringify(doc(key)))
  const answer=run([...saved,'--expect-commit',String(snapshot.root)])
  expectRows(rows(answer.stdout),snapshot)
  assert.deepEqual(JSON.parse(answer.stderr),{records:snapshot.entries.size,rev:snapshot.rev,commit:String(snapshot.root),signatures_checked:true})
}
const input=new Map()
const value=await block({$type:collection,text:'test',bytes:Buffer.of(1,2,3)})
for(let i=0;i<301;i++)input.set(`${collection}/rec${i}`,value)
input.set(`${collection}/9adeb165882c`,await block({$type:collection,text:'tall key'}))
const original=await repo('3lzzzzzzzzzza',new Map())
const current=await repo('3lzzzzzzzzzzb',input,k,original.root)
const replacement=await block({$type:collection,text:'updated'})
const path=`${collection}/rec1`
const after=await repo('3lzzzzzzzzzzc',new Map(input).set(path,replacement),k,current.root)
const continued=seq=>wire('#commit',{...commitFields,repo:did,time,seq,rev:after.rev,since:current.rev,
  prevData:current.data,commit:after.root,blocks:after.bytes,ops:[{action:'update',path,cid:replacement.cid,prev:value.cid}]})
const wrongSignature=await repo(current.rev,input,k,null,true)
const incomplete=car(current.root,[...current.nodes.slice(1),...current.values,current.signed])
const requests=[]
let response=current.bytes,identity=doc(k),status=200,unavailable=0
const http=createServer((req,res)=>{
  requests.push(req.url)
  assert.equal(req.method,'GET')
  if(req.url===`/${did}`){
    if(unavailable){unavailable--;return res.writeHead(503).end()}
    return res.writeHead(200,{'Content-Type':'application/json'}).end(JSON.stringify(identity))
  }
  assert.equal(req.url,`/xrpc/com.atproto.sync.getRepo?did=${did}`)
  res.writeHead(status,{'Content-Type':'application/vnd.ipld.car',Location:`/${did}`}).end(response)
})
const relay=new WebSocketServer({server:http})
http.listen(0,'127.0.0.1')
await once(http,'listening')
const port=http.address().port,local=['--local',String(port)]
const source=`ws://127.0.0.1:${port}/xrpc/com.atproto.sync.subscribeRepos`
async function fetchTest(ok,expected=2){
  const before=requests.length
  const proc=spawn(bin,['backfill',did,...local],{timeout:10000})
  let out='',err=''
  proc.stdout.setEncoding('utf8').on('data',data=>out+=data)
  proc.stderr.setEncoding('utf8').on('data',data=>err+=data)
  const [code]=await once(proc,'close')
  assert.equal(code,ok?0:1,err)
  if(ok)expectRows(rows(out),current)
  else assert.equal(out,'')
  assert.equal(requests.length-before,expected)
}

async function stream(file,frames,{resume=0,repair=did,accept=true,cursor,extra=[]}={}){
  const args=['serve','--verify','--archive',file,resume?'--resume':'--init-resume','--port','0',...local,
    '--count',String(frames.length),...(repair?['--repair-sync',repair]:[]),...extra]
  const waiting=once(relay,'connection')
  const proc=spawn(bin,args,{timeout:15000})
  const done=once(proc,'close')
  const ready=Promise.withResolvers()
  let log='',client
  proc.stderr.setEncoding('utf8').on('data',part=>{
    log+=part
    const url=log.match(/^ws:\/\/127\.0\.0\.1:\d+\/[^\n]+\n/m)
    if(url)ready.resolve(url[0].trim())
  })
  try{
    const [url,[upstream,req]]=await Promise.race([Promise.all([ready.promise,waiting]),
      done.then(()=>{throw Error(log)})])
    assert.equal(req.url,'/xrpc/com.atproto.sync.subscribeRepos'+(resume?`?cursor=${resume}`:''))
    client=new WebSocket(url+(cursor?`?cursor=${cursor}`:''))
    const observed=[]
    client.on('message',b=>observed.push(JSON.parse(b)))
    await once(client,'open')
    const closed=once(client,'close')
    for(const f of frames)upstream.send(f)
    assert.equal((await done)[0],accept?0:1,log)
    assert.equal((await closed)[0],1000)
    if(!accept)assert(log.includes('rejected frame'),log)
    return observed
  }finally{
    if(proc.exitCode===null)proc.kill()
    client?.terminate()
    for(const c of relay.clients)c.terminate()
    await done
  }
}

try{
  assert.match(run(['backfill','--help']).stderr,/--expect-commit/)
  assert.match(run(saved,1).stderr,/reading the DID document/)
  check(original)
  check(await repo(current.rev,input,p),p)
  // A full CAR can exceed the relay's 2 MB diff cap.
  const big=new Map()
  for(let i=0;i<4;i++)big.set(`${collection}/${i}`,await block({$type:collection,text:'x'.repeat(545000)+i}))
  const large=await repo(current.rev,big)
  assert(large.bytes.length>2000000)
  check(large)
  check(current)
  run([...saved,'--expect-commit',String(after.root)],1)
  for(const args of [[],['--car',file],['--document',document],['--car',file,...local],[...local,...local],
    ['--fetch',...local],['--fetch','--document',document],['--fetch','--fetch'],['--local','0']])
    run(['backfill',did,...args],2)
  for(const args of [[],['--verify'],['--verify','--archive',archive],['--verify','--archive',archive,'--init-resume','--legacy']])
    run(['serve',...local,...args,'--repair-sync',did],2)
  const opts=['serve',...local,'--verify','--archive',archive,'--init-resume']
  run([...opts,'--repair-car',file],2)
  for(const args of [['--repair-sync',other],['--repair-car',file,'--repair-car',file],['--repair-car'],['--repair-car','--verify']])
    run([...opts,'--repair-sync',did,...args],2)
  run(['backfill',other,...saved.slice(2)],1)
  const bad=Buffer.from(current.bytes)
  bad[bad.length-1]^=1
  const mistyped=await repo(current.rev,new Map([[path,await block({$type:'app.bsky.feed.like'})]]))
  const tooLarge=await repo(current.rev,new Map([[path,await block({$type:collection,bytes:Buffer.alloc(800000)})]]))
  for(const carBytes of [bad,current.bytes.subarray(0,-1),incomplete,wrongSignature.bytes,mistyped.bytes,tooLarge.bytes,
    car(current.root,[...current.nodes,...current.values.slice(1),current.signed]),
    (await repo('jzzzzzzzzzzzz',input)).bytes]) {
    writeFileSync(file,carBytes)
    run(saved,1)
  }
  truncateSync(file,67108865)
  assert.match(run(saved,1).stderr,/reading the repository CAR/)
  check(current)
  symlinkSync(file,file+'.link')
  run(['backfill',did,'--document',document,'--car',file+'.link'],1)
  writeFileSync(document,JSON.stringify(doc(p)))
  run(saved,1)
  await fetchTest(true)
  for(status of [206,302,404,429,503])await fetchTest(false)
  status=200
  identity={...doc(k),service:[...service,...service]}
  await fetchTest(false,1)
  identity=doc(k)
  const early=requests.length
  assert.deepEqual(await stream(join(tmp,'default'),[current.sync(1)],{repair:null,accept:false}),[])
  assert.deepEqual(await stream(join(tmp,'wrong-did'),[current.sync(1)],{repair:other,accept:false}),[])
  assert.equal(requests.length,early)
  assert.deepEqual(await stream(join(tmp,'bad-sig'),[wrongSignature.sync(1)],{accept:false}),[])
  assert.deepEqual(requests.slice(early),[`/${did}`])
  // The relay can name a commit that is no longer available from the
  // current PDS. Always authenticate the document, never fall back to HTTP.
  const savedLog=join(tmp,'saved')
  const repairFile=['--repair-car',file,'--lookup-retries','1']
  const prior=requests.length
  response=after.bytes
  unavailable=1
  const restored=await stream(savedLog,[current.sync(1)],{extra:repairFile})
  expectRows(restored.slice(1),current,2,time)
  assert.deepEqual(requests.slice(prior),[`/${did}`,`/${did}`])
  for(const badFile of [file+'.missing',file+'.link',file]){
    const before=requests.length
    assert.deepEqual(await stream(savedLog,[after.sync(2)],{resume:1,accept:false,extra:['--repair-car',badFile]}),[])
    assert.deepEqual(requests.slice(before),[`/${did}`])
  }
  // Same revision and another signed root is a conflict. An exact sync
  // should confirm without reaching the PDS or creating a second snapshot.
  const conflicting=await repo(current.rev,new Map())
  assert.deepEqual(await stream(savedLog,[conflicting.sync(2)],{resume:1,accept:false}),[])
  const start=requests.length
  const replay=await stream(savedLog,[current.sync(2)],{resume:1,cursor:Date.parse(time)*1000})
  assert.deepEqual(replay.slice(0,-1),restored)
  assert.equal(replay.at(-1).payload.bloodstreamBackfill,undefined)
  assert.equal(replay.at(-1).payload.sync.rev,current.rev)
  assert.deepEqual(requests.slice(start),[`/${did}`])
  // Repeated values can expand a small CAR far past the journal budget.
  const shared=await block({$type:collection,text:'q'.repeat(799000)})
  const oversize=await repo(current.rev,new Map(Array.from({length:22},(_,i)=>[`${collection}/${i}`,shared])))
  response=oversize.bytes
  const sizeLog=join(tmp,'limit')
  assert.deepEqual(await stream(sizeLog,[oversize.sync(1)],{accept:false}),[])
  assert.equal(readFileSync(sizeLog).length,40)
  response=original.bytes
  const empty=await stream(archive,[original.sync(1)])
  assert.equal(empty.length,1)
  assert.deepEqual(empty[0].payload.bloodstreamBackfill,{index:0,records:0})
  const prefix=readFileSync(archive)
  for(response of [incomplete,after.bytes,wrongSignature.bytes]){
    assert.deepEqual(await stream(archive,[current.sync(2),continued(3)],{resume:1,accept:false}),[])
    assert(readFileSync(archive).equals(prefix))
  }
  response=current.bytes
  const repaired=await stream(archive,[current.sync(2)],{resume:1})
  assert.equal(repaired[0].payload.sync.rev,current.rev)
  assert.deepEqual(repaired[0].payload.bloodstreamBackfill,{index:0,records:input.size})
  expectRows(repaired.slice(1),current,3,time)
  const good=readFileSync(archive)
  // Change a marker or a row, repairing both checksums. Recovery and
  // read-only audit must reject semantically inconsistent replacements.
  const [,{start:txStart,end:txEnd,events}]=readJournal(archive,source)
  const tampered=join(tmp,'tampered')
  for(const [idx,edit] of [[0,p=>p.bloodstreamBackfill.records++],[1,p=>p.bloodstreamBackfill.index++],
    [2,p=>p.operation='update'],[0,p=>p.sync.rev=original.rev]]) {
    const copy=Buffer.from(good)
    const {row}=events[idx]
    const obj=JSON.parse(row)
    edit(obj.payload)
    const replacement=Buffer.from(JSON.stringify(obj))
    assert.equal(replacement.length,row.length)
    const pos=copy.indexOf(row,txStart)
    assert(pos>txStart)
    replacement.copy(copy,pos)
    createHash('sha256').update(replacement).digest().copy(copy,pos+row.length)
    createHash('sha256').update(copy.subarray(txStart-32,txEnd-32)).digest().copy(copy,txEnd-32)
    writeFileSync(tampered,copy,{mode:0o600})
    run(['audit-archive',tampered,...local],1)
    run(['serve',...local,'--verify','--port','0','--archive',tampered,'--resume'],1)
    assert(readFileSync(tampered).equals(copy))
  }
  const before=requests.length
  assert.deepEqual(await stream(archive,[original.sync(3)],{resume:2,accept:false}),[])
  assert.equal(requests.length,before)
  assert(readFileSync(archive).equals(good))
  // A crash cuts a full replacement transaction at its last byte. Recovery
  // must request the last durable cursor and re-verify the entire repair.
  truncateSync(archive,good.length-1)
  assert.deepEqual(await stream(archive,[current.sync(2)],{resume:1}),repaired)
  assert(readFileSync(archive).equals(good))
  const tail=await stream(archive,[continued(3)],{resume:2,repair:null,cursor:1})
  assert.deepEqual(tail.slice(0,-1),[...empty,...repaired])
  assert.equal(tail.at(-1).payload.cid,String(replacement.cid))
  const journal=readJournal(archive,source)
  assert.deepEqual(journal.map(tx=>[tx.kind,tx.position,tx.events.length]),[[6,1,1],[6,2,303],[1,3,1]])
  assert(journal[1].root.equals(current.data.bytes)&&journal[1].commit.equals(current.root.bytes))
  assert.deepEqual(journal.flatMap(tx=>tx.events.map(e=>JSON.parse(e.row))),tail)
  const audit=JSON.parse(run(['audit-archive',archive,...local]).stdout)
  assert.deepEqual(audit,{signatures_checked:false,frames:3,commits:1,events:305,tracked_dids:1,last_relay_seq:3})
  const disabled=wire('#account',{seq:4,did,time,active:false,status:'deactivated'})
  const inactive=await stream(archive,[disabled,after.sync(5)],{resume:3,accept:false})
  assert.equal(inactive.length,1)
  assert.equal(inactive[0].payload.account.active,false)
  response=large.bytes
  const bulk=await stream(join(tmp,'large'),[large.sync(1)])
  expectRows(bulk.slice(1),large,2,time)
  console.log('backfill: both curves, complete MST, bounded files, loopback getRepo, signed repair, torn tail, replay and continuation passed')

  if(process.env.BACKFILL_LIMITS==='1'){
    // Pad a signed empty repository with a correctly hashed raw block to
    // exercise the total byte cap without an enormous JSON comparison.
    const size=64<<20,raw=Buffer.alloc(size-original.bytes.length-40)
    const section=raw.length+36
    const prefix=Buffer.from([(section&127)|128,((section>>>7)&127)|128,((section>>>14)&127)|128,
      section>>>21,1,0x55,0x12,0x20])
    writeFileSync(document,JSON.stringify(doc(k)))
    writeFileSync(file,Buffer.concat([original.bytes,prefix,createHash('sha256').update(raw).digest(),raw]))
    assert.equal(statSync(file).size,size)
    assert.equal(JSON.parse(run(saved).stderr).records,0)
    truncateSync(file,size+1)
    run(saved,1)
    const expanded=await repo(current.rev,new Map(Array.from({length:170},(_,i)=>[`${collection}/${i}`,shared])))
    writeFileSync(file,expanded.bytes)
    run(saved,1)
    // A full row here costs over 512 bytes once marked and journaled.
    // This hits the byte limit before the independent record limit.
    const full=await repo(current.rev,new Map(Array.from({length:32767},(_,i)=>[`${collection}/${i}`,value])))
    response=full.bytes
    const bytesLog=join(tmp,'bytes')
    assert.deepEqual(await stream(bytesLog,[full.sync(1)],{accept:false}),[])
    assert.equal(statSync(bytesLog).size,40)
    const tiny=await block({$type:'a.b.c'})
    const entries=new Map(Array.from({length:32767},(_,i)=>[`a.b.c/${i}`,tiny]))
    const max=await repo(current.rev,entries)
    response=max.bytes
    const log=join(tmp,'max')
    const result=await stream(log,[max.sync(1)])
    expectRows(result.slice(1),max,2,time)
    assert.equal(JSON.parse(run(['audit-archive',log,...local]).stdout).events,32768)
    entries.set('a.b.c/more',tiny)
    const tooMany=await repo(current.rev,entries)
    response=tooMany.bytes
    const over=join(tmp,'over')
    assert.deepEqual(await stream(over,[tooMany.sync(1)],{accept:false}),[])
    assert.equal(statSync(over).size,40)
    console.log('backfill limits: 64 MiB accepted, extra byte and >128 MiB expansion rejected, 32767-record repair and audit passed, 32768 records rejected')
  }
}finally{
  relay.close()
  http.closeAllConnections()
  http.close()
  rmSync(tmp,{recursive:true,force:true})
}
