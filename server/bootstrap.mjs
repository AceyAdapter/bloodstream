// Real signed repositories and two sampled relay tips. Every request,
// including all fault cases, terminates at the same loopback fixture.
import assert from 'node:assert/strict'
import {spawn,spawnSync} from 'node:child_process'
import {createHash} from 'node:crypto'
import {once} from 'node:events'
import {existsSync,mkdtempSync,readFileSync,rmSync,writeFileSync} from 'node:fs'
import {createServer} from 'node:http'
import {tmpdir} from 'node:os'
import {join} from 'node:path'
import {decodeAll,encode} from '@atproto/lex-cbor'
import {CarBufferWriter,CarReader} from '@ipld/car'
import WebSocket,{WebSocketServer} from 'ws'
import {synthetic} from './signed-fixture.mjs'

const bin=process.env.BLOODSTREAM_BIN||'target/bloodstream'
const dir=mkdtempSync(join(tmpdir(),'bloodstream-bootstrap-'))
const docs=new Map()
const {frames}=await synthetic(docs)
const rotated=new Map()
const {frames:alternative}=await synthetic(rotated)
const [a,b]=docs.keys()
const more=new Map()
const {frames:[empty,genesis,unlisted,continued,unanchored]}=await synthetic(more,{offset:3,empty:true})
const emptyDid=body(empty).repo
for(const [did,doc] of more)docs.set(did,{...doc,service:[{...doc.service[0],serviceEndpoint:'https://idle.example.org'}]})
const inactive='did:plc:'+'c'.repeat(24)
function body(f){return [...decodeAll(f)][1]}
const wire=(tag,obj)=>Buffer.concat([encode({op:1,t:tag}),encode(obj)])
const commit=(i,seq,changes={})=>wire('#commit',{...body(frames[i]),seq,...changes})
const identity=seq=>wire('#identity',{did:a,time:body(frames[0]).time,seq})
const expired=wire('#info',{name:'OutdatedCursor',message:'outside retention'})
const expiredError=Buffer.concat([encode({op:-1}),encode({error:'OutdatedCursor'})])
const page=f=>({did:body(f).repo,head:String(body(f).commit),rev:body(f).rev,active:true})
const writer=CarBufferWriter.createWriter(new ArrayBuffer(8192),{roots:[body(frames[2]).commit]})
for(const i of [2,0]){
  const car=await CarReader.fromBytes(body(frames[i]).blocks)
  for await(const block of car.blocks())if(i===2||block.cid.equals(body(frames[0]).ops[0].cid))writer.write(block)
}
const cars=new Map([[a,Buffer.from(writer.close())],[b,body(frames[1]).blocks],[emptyDid,body(empty).blocks]])
const cursor='next?x=&/+ %'
const relayPath='/xrpc/com.atproto.sync.subscribeRepos'
const host={hostname:'pds.example.org',status:'active',seq:123456,accountCount:100000}
const first=70,tip=74
const prefix=[commit(0,71),commit(3,72),commit(2,73),identity(tip)]
let mode,requests,connections,probe,active,peak,delivery,proof,old
const server=createServer((req,res)=>{
  requests.push(req.url)
  assert.equal(req.method,'GET')
  const {pathname,searchParams:q}=new URL(req.url,'http://127.0.0.1')
  const json=o=>res.writeHead(200,{'Content-Type':'application/json'}).end(JSON.stringify(o))
  if(pathname.startsWith('/did:')){
    const did=pathname.slice(1)
    assert(docs.has(did))
    const doc=docs.get(did)
    if(mode==='collision'&&probe===2&&did===a)return json(rotated.get(did))
    if(mode==='attribution'&&did===a)return json({...doc,service:docs.get(emptyDid).service})
    if(mode==='wrong-key'&&did===b)return json({...doc,verificationMethod:[{...doc.verificationMethod[0],
      publicKeyMultibase:docs.get(a).verificationMethod[0].publicKeyMultibase}]})
    return json(doc)
  }
  if(pathname.endsWith('.getRepo')){
    const did=q.get('did')
    assert(cars.has(did))
    peak=Math.max(peak,++active)
    return setTimeout(()=>{
      active--
      if(mode==='rate'&&did===b)return res.writeHead(429).end()
      let bytes=cars.get(did)
      if(mode==='missing'&&did===a)bytes=body(frames[2]).blocks
      if(mode==='drift'&&did===a)bytes=body(frames[0]).blocks
      res.writeHead(200,{'Content-Type':'application/vnd.ipld.car'}).end(bytes)
    },did===a?22:5)
  }
  assert.equal(probe,1,'inventory must start after the first probe and finish before the second')
  assert.equal(q.get('limit'),'1000')
  assert.deepEqual([...q.keys()],q.has('cursor')?['limit','cursor']:['limit'])
  if(q.has('cursor'))assert.equal(q.get('cursor'),cursor)
  if(pathname.endsWith('.listHosts')){
    if(!q.has('cursor')){
      proof++
      return json({hosts:[mode==='unsafe'?{...host,hostname:'127.0.0.1'}:host],cursor})
    }
    return json({hosts:[{hostname:'other.example.org',status:mode==='topology'&&proof===2?'active':'banned'},
      {hostname:'idle.example.org',status:'idle'}]})
  }
  assert.equal(pathname,'/xrpc/com.atproto.sync.listRepos')
  if(req.headers['x-bloodstream-host']==='idle.example.org')return json({repos:[page(empty)]})
  assert.equal(req.headers['x-bloodstream-host'],host.hostname)
  if(q.has('cursor')){
    if(mode==='duplicate')return json({repos:[page(frames[1])]})
    return json({repos:[{did:inactive,active:false}],...(mode==='cycle'?{cursor}:{})})
  }
  if(mode==='bad-page')return res.end('{"repos":[],"re\\u0070os":[]}')
  return json({repos:[page(frames[2]),{...page(frames[1]),...(mode==='rev'?{rev:body(frames[3]).rev}:{})}],cursor})
})
const relay=new WebSocketServer({server})
relay.on('connection',(ws,req)=>{
  connections.push(req.url)
  if(old&&connections.length===1){
    assert.equal(req.url,relayPath+'?cursor='+old)
    return ws.send(mode==='future'?wire('#info',{name:'FutureCursor'}):mode==='ordinary'?identity(old+1):
      mode==='ambiguous'?wire('#info',{name:'OutdatedCursor',seq:999}):mode==='error'?expiredError:expired)
  }
  if(req.url===relayPath){
    probe++
    if(mode==='seed')return ws.send(identity(10))
    if(mode==='bad-probe')return ws.send(expired)
    if(mode==='signed')return ws.send(probe===1?commit(0,first):commit(5,tip))
    if(mode==='ahead')return ws.send(commit(4,first))
    return ws.send(identity(probe===1?first:tip))
  }
  if(req.url===relayPath+'?cursor='+first){
    assert.equal(probe,2)
    const replay=[...prefix]
    if(mode==='signed'){
      replay[0]=identity(71)
      replay[3]=commit(5,tip)
    }
    // A fresh valid key signs the same MST and revision, producing a
    // different commit CID. Exact overlap validation must still reject it.
    if(mode==='collision'){
      replay[0]=wire('#commit',{...body(alternative[0]),seq:71})
      replay[2]=wire('#commit',{...body(alternative[2]),seq:73})
    }
    if(mode==='unknown')replay[1]=wire('#commit',{...body(unanchored),seq:72})
    if(mode==='missing-seq')replay.splice(1,1)
    if(mode==='missed-join')replay[2]=identity(73)
    if(mode==='tamper')replay[0]=commit(0,71,{ops:[]})
    if(mode==='fork')replay[2]=commit(4,73)
    if(mode==='different-tip')replay[3]=wire('#identity',{...body(identity(tip)),did:b})
    if(mode==='expired')return ws.send(expired)
    for(const frame of replay)ws.send(frame)
    return
  }
  delivery.resolve(ws)
})
server.listen(0,'127.0.0.1')
await once(server,'listening')
const port=server.address().port
const local=['--local',String(port)]
const args=file=>['serve',...local,'--verify','--port','0','--archive',file]
const boot=['--init-resume','--bootstrap']
function command(args,status=0){
  const r=spawnSync(bin,args,{encoding:'utf8',timeout:6000})
  assert.equal(r.status,status,r.stderr)
  return r
}
const audit=(file,status=0)=>command(['audit-archive',file,...local],status)
async function run(file,fault='',{previous,continueAt,limit=2,frame=commit(4,75),rejectLive=false,variant=fault,extra=[]}={}){
  mode=variant
  old=previous?10:0
  probe=active=peak=proof=0
  requests=[]
  connections=[]
  delivery=Promise.withResolvers()
  const ready=Promise.withResolvers()
  const opts=continueAt?['--resume']:[...boot,'--bootstrap-workers',String(limit),...(previous?['--recover-expired',previous]:[])]
  const p=spawn(bin,[...args(file),...opts,...extra,'--count','1'],{timeout:15000})
  const closed=once(p,'close')
  let log='',client
  p.stderr.setEncoding('utf8').on('data',s=>{
    log+=s
    const match=log.match(/^ws:\/\/127\.0\.0\.1:\d+\/[^\n]+\n/m)
    if(match)ready.resolve(match[0].trim())
  })
  try{
    if(fault){
      assert.equal((await closed)[0],1,`${fault}: ${log}`)
      assert(!log.includes('ws://'),`${fault} published an unsealed bootstrap: ${log}`)
      if(existsSync(file))audit(file,1)
      return log
    }
    const [up,url]=await Promise.race([Promise.all([delivery.promise,ready.promise]),closed.then(()=>{throw Error(log)})])
    assert.equal(connections.at(-1),relayPath+'?cursor='+(continueAt??tip))
    const received=[]
    client=new WebSocket(url+'?cursor=0')
    client.on('message',raw=>received.push(JSON.parse(raw).payload))
    await once(client,'open')
    const end=once(client,'close')
    up.send(frame)
    assert.equal((await closed)[0],rejectLive?1:0,log)
    assert.equal((await end)[0],1000)
    return {log,received}
  }finally{
    if(p.exitCode===null)p.kill()
    client?.terminate()
    for(const ws of relay.clients)ws.terminate()
    await closed
  }
}
try{
  const archive=join(dir,'seed')
  for(const flags of [['--bootstrap'],['--resume','--bootstrap'],['--init-resume','--bootstrap-workers','1'],
    [...boot,'--bootstrap-workers','5'],[...boot,'--bootstrap-workers','0'],[...boot,'--legacy'],
    [...boot,'--adaptive-lookups'],[...boot,'--lookup-retries','1'],[...boot,'--isolate-repos'],
    [...boot,'--auto-repair'],[...boot,'--repair-sync',a],
    ['--init-resume','--recover-expired',archive],[...boot,'--recover-expired',archive]])command([...args(archive),...flags],2)
  const {received}=await run(archive)
  assert.equal(peak,2)
  assert.equal(proof,2)
  assert.deepEqual(connections,[relayPath,relayPath,relayPath+'?cursor=70',relayPath+'?cursor=74'])
  assert.deepEqual(received.map(p=>[p.seq,p.did,p.rkey??'identity']),[
    [1,a,'0'],[2,a,'1'],[3,b,'0'],[4,b,'1'],[5,a,'identity'],[6,a,'2']])
  for(const [i,p] of received.entries()){
    assert.deepEqual(p.bloodstreamBootstrap,i<3?{index:i===1?2:1,records:i===2?1:2,watermark:first,gapAfter:0}:undefined)
    if(p.record)assert.equal(p.record.text,'version '+p.rkey)
  }
  assert.deepEqual(JSON.parse(audit(archive).stdout),{signatures_checked:false,frames:5,commits:2,events:6,
    tracked_dids:4,last_relay_seq:75,bootstrap_watermark:first,bootstrap_repositories:4,cutover:tip,overlap_commits:2,gap_after:0})
  const initial=readFileSync(archive)
  const trimmed=join(dir,'trimmed')
  const compact=['compact-archive',archive,trimmed,'--keep-frames']
  command([...compact,'2',...local],1)
  command([...compact,'1',...local])
  assert.deepEqual(JSON.parse(audit(trimmed).stdout),{signatures_checked:false,frames:1,commits:1,events:1,
    tracked_dids:4,last_relay_seq:75,bootstrap_watermark:first,bootstrap_repositories:4,cutover:tip,overlap_commits:2,
    checkpoint_relay_seq:74,first_seq:6,last_seq:6,gap_after:0})
  const resumed=await run(trimmed,'',{continueAt:75,frame:commit(5,76),extra:['--adaptive-lookups','--isolate-repos']})
  assert.deepEqual(resumed.received.map(p=>p.seq),[6,7])
  const capped=join(dir,'capped')
  await run(capped,'budget',{variant:'',extra:['--archive-max-bytes','64']})
  assert(readFileSync(capped).length<=64)
  for(const frame of [identity(77),expired,commit(0,76),wire('#commit',{...body(unanchored),seq:76})]){
    const {log}=await run(archive,'',{continueAt:75,frame,rejectLive:true})
    if(frame===expired)assert.match(log,/OutdatedCursor.*--recover-expired/)
    assert(readFileSync(archive).equals(initial))
  }
  const again=await run(archive,'',{continueAt:75,frame:commit(5,76)})
  assert.deepEqual(again.received.slice(0,-1),received)
  assert.equal(again.received.at(-1).seq,7)
  const torn=join(dir,'interrupted')
  let seal,tx=40
  const kinds=[]
  let chain=createHash('sha256').update(initial.subarray(0,40)).digest()
  while(tx<initial.length){
    const end=tx+initial.readUInt32BE(tx)
    chain=createHash('sha256').update(chain).update(initial.subarray(tx,end-32)).digest()
    assert(chain.equals(initial.subarray(end-32,end)))
    const kind=initial[tx+32]
    if(kind===13)seal=tx
    kinds.push([kind,Number(initial.readBigUInt64BE(tx+20))])
    tx=end
  }
  assert.deepEqual(kinds,[[9,70],[10,70],[10,70],[11,70],[10,70],[12,71],[1,72],[12,73],[2,74],[13,74],[1,75]])
  for(const cut of [seal,seal+1,seal+initial.readUInt32BE(seal)-1]){
    writeFileSync(torn,initial.subarray(0,cut),{mode:0o600})
    audit(torn,1)
    await run(torn,'incomplete',{continueAt:tip})
    assert.equal(connections.length,0)
    assert(readFileSync(torn).equals(initial.subarray(0,cut)))
  }
  // Fix all checksums after altering one field. The semantic checks must
  // reject even a digest-consistent conflict before opening either socket.
  for(const fault of ['seal','target','gap','index']){
    const copy=Buffer.from(initial)
    let chain=createHash('sha256').update(copy.subarray(0,40)).digest(),changed=false
    for(let i=40;i<copy.length;){
      const end=i+copy.readUInt32BE(i)
      const updateEnd=i+16+copy.readUInt32BE(i+16)
      const kind=copy[i+32]
      if(fault==='seal'&&kind===13){copy[updateEnd-1]++;changed=true}
      if(fault==='target'&&kind===12&&copy.readBigUInt64BE(i+20)===73n){copy[updateEnd-1]^=1;changed=true}
      if(!changed&&kind===10&&(fault==='gap'||fault==='index')){
        const start=updateEnd+16,stop=start+copy.readUInt32BE(updateEnd)
        const row=JSON.parse(copy.subarray(start,stop))
        row.payload.bloodstreamBootstrap[fault==='gap'?'gapAfter':'index']++
        const replacement=Buffer.from(JSON.stringify(row))
        assert.equal(replacement.length,stop-start)
        replacement.copy(copy,start)
        createHash('sha256').update(replacement).digest().copy(copy,stop)
        changed=true
      }
      chain=createHash('sha256').update(chain).update(copy.subarray(i,end-32)).digest()
      chain.copy(copy,end-32)
      i=end
    }
    assert(changed)
    writeFileSync(torn,copy)
    await run(torn,'inconsistent',{continueAt:75})
    assert.equal(connections.length,0)
    assert(readFileSync(torn).equals(copy))
  }
  const signedFile=join(dir,'signed')
  const signed=await run(signedFile,'',{variant:'signed'})
  assert.deepEqual(signed.received.slice(3).map(p=>p.rkey??'identity'),['identity','1','2','2'])
  assert.equal(JSON.parse(audit(signedFile).stdout).overlap_commits,1)
  for(const [i,frame] of [genesis,unlisted,continued].entries()){
    const resumed=await run(signedFile,'',{continueAt:75+i,frame:wire('#commit',{...body(frame),seq:76+i})})
    assert.equal(resumed.received.at(-1).seq,8+i)
  }
  for(const fault of ['bad-probe','unsafe','bad-page','duplicate','cycle','topology','rev','missing','wrong-key','unknown','ahead',
    'drift','rate','tamper','missing-seq','missed-join','fork','different-tip','expired','collision','attribution']){
    const log=await run(join(dir,fault),fault)
    if(fault==='bad-probe')assert.equal(requests.length,0)
    if(fault==='unsafe')assert.equal(requests.length,1)
    if(fault==='collision')assert.match(log,/could not be joined safely/)
    if(fault==='attribution')assert(!requests.some(path=>path.includes('getRepo')))
  }
  // Build a separate plain resumable archive at the old position.
  const previous=join(dir,'old')
  mode='seed'
  old=0
  delivery=Promise.withResolvers()
  const proc=spawn(bin,[...args(previous),'--init-resume','--count','1'],{timeout:10000})
  const exit=once(proc,'close')
  assert.equal((await exit)[0],0)
  const saved=readFileSync(previous)
  const last=JSON.parse(audit(previous).stdout).last_relay_seq
  assert.equal(last,10)
  for(const fault of ['ordinary','future','ambiguous']){
    const file=join(dir,fault)
    await run(file,fault,{previous})
    assert.equal(connections.length,1)
    assert(!existsSync(file))
  }
  const next=join(dir,'new')
  const recovery=await run(next,'',{previous,limit:1})
  assert.equal(peak,1)
  assert.match(recovery.log,/HISTORY GAP relay sequences 11\.\.70/)
  assert.equal(recovery.received[0].bloodstreamBootstrap.gapAfter,10)
  assert.equal(JSON.parse(audit(next).stdout).gap_after,10)
  assert(readFileSync(previous).equals(saved))
  const restart=await run(next,'',{continueAt:75,frame:commit(5,76)})
  assert.match(restart.log,/HISTORY GAP relay sequences 11\.\.70/)
  const compactRecovery=join(dir,'trimmed-recovery')
  command(['compact-archive',next,compactRecovery,'--keep-frames','1',...local])
  const savedGap=JSON.parse(audit(compactRecovery).stdout)
  assert.deepEqual([savedGap.gap_after,savedGap.bootstrap_watermark,savedGap.cutover],[10,first,tip])
  const afterError=await run(join(dir,'error'),'',{previous,variant:'error'})
  assert.match(afterError.log,/HISTORY GAP relay sequences 11\.\.70/)
  assert(readFileSync(previous).equals(saved))
  console.log('bootstrap: signed pagination, bounded downloads, exact overlap, restart, expired cursor recovery, incomplete seal and closed failure paths passed')
}finally{
  relay.close()
  server.closeAllConnections()
  server.close()
  rmSync(dir,{recursive:true,force:true})
}
