// Real process restarts, distinct relay and subscriber cursors, and an
// independent reader for the transaction log. All network traffic is local.
import assert from 'node:assert/strict'
import {execFileSync,spawn,spawnSync} from 'node:child_process'
import {createHash} from 'node:crypto'
import {once} from 'node:events'
import {chmodSync,existsSync,linkSync,mkdtempSync,readFileSync,rmSync,statSync,symlinkSync,writeFileSync} from 'node:fs'
import {createServer} from 'node:http'
import {tmpdir} from 'node:os'
import {join} from 'node:path'
import {isDeepStrictEqual} from 'node:util'
import {decodeAll,encode} from '@atproto/lex-cbor'
import {CarReader} from '@ipld/car'
import WebSocket,{WebSocketServer} from 'ws'
import {readJournal} from './archive-check.mjs'
import {ordered,synthetic} from './signed-fixture.mjs'
import {expectedEvents,expectedMessage} from '../oracle.mjs'

const bin=process.env.BLOODSTREAM_BIN || 'target/bloodstream'
const subscribers=Number(process.env.RESTART_CLIENTS??2)
assert(Number.isInteger(subscribers) && subscribers>=2 && subscribers<=1000)
const root=mkdtempSync(join(tmpdir(),'bloodstream-journal-'))
const docs=new Map(), requests=[], lookups=[]
const relayPath='/xrpc/com.atproto.sync.subscribeRepos'
const http=createServer((req,res)=>{
  assert.match(req.url,/^\/did:plc:[a-z2-7]{24}$/)
  const did=req.url.slice(1)
  lookups.push(did)
  res.setHeader('Content-Type','application/json')
  res.end(docs.get(did))
})
const relay=new WebSocketServer({server:http})
relay.on('connection',(_,req)=>requests.push(req.url))
http.listen(0,'127.0.0.1')
await once(http,'listening')
const port=http.address().port
const source=`ws://127.0.0.1:${port}${relayPath}`
const body=f=>[...decodeAll(f)][1]
const wire=(t,b)=>Buffer.concat([encode({op:1,t}),encode(b)])
const edit=(frame,fields)=>wire('#commit',{...body(frame),...fields})
const rowCount=frames=>frames.reduce((sum,f)=>sum+(body(f).ops?.length??1),0)
const cursor=frames=>relayPath+(frames.length?`?cursor=${body(frames.at(-1)).seq}`:'')
const args=(file,init=false)=>['--verify',init?'--init-resume':'--resume','--archive',file]

function audit(file,frames=null,sourcePort=port) {
  const bytes=existsSync(file)?readFileSync(file):null
  const r=spawnSync(bin,['audit-archive',file,...(sourcePort?['--local',String(sourcePort)]:[])],
    {encoding:'utf8',timeout:5000})
  assert.equal(r.status,frames?0:1,r.stderr)
  if(bytes) assert(readFileSync(file).equals(bytes),'read-only audit changed the archive')
  else assert(!existsSync(file),'read-only audit created an archive')
  if(!frames) return assert.equal(r.stdout,'')
  const bodies=frames.map(body)
  assert.deepEqual(JSON.parse(r.stdout),{signatures_checked:false,frames:frames.length,
    commits:bodies.filter(b=>b.ops).length,events:rowCount(frames),
    tracked_dids:new Set(bodies.map(b=>b.repo??b.did)).size,last_relay_seq:bodies.at(-1).seq})
}

// Verify the update metadata against the actual signed commit, and match
// the stored event bytes against both the replay and live-only readers.
async function check(file,frames) {
  const journal=readJournal(file,source)
  assert.equal(journal.length,frames.length)
  let seq=0
  for(const [index,tx] of journal.entries()) {
    const [h,b]=decodeAll(frames[index])
    assert.equal(tx.position,b.seq)
    assert.equal(tx.did,b.repo??b.did)
    assert.equal(tx.kind,({'#commit':1,'#identity':2,'#account':b.active?4:3,'#sync':5})[h.t])
    const size=Buffer.alloc(4)
    size.writeUInt32BE(frames[index].length)
    let eventIndex=0
    for(const item of expectedEvents(Buffer.concat([size,frames[index]]))) {
      const event=tx.events[eventIndex++]
      assert(event && isDeepStrictEqual(JSON.parse(event.row),expectedMessage(item,++seq)),
        `independent event mismatch in transaction ${index+1}, row ${eventIndex}`)
    }
    assert.equal(eventIndex,tx.events.length)
    if(h.t!=='#commit') {
      const event=tx.events[0].payload[h.t.slice(1)]
      assert.equal(event.seq,b.seq)
      if(h.t==='#account') assert.equal(event.active,b.active)
      continue
    }
    const car=await CarReader.fromBytes(b.blocks)
    const [signed]=decodeAll((await car.get(b.commit)).bytes)
    assert.equal(tx.rev,signed.rev)
    assert(tx.root.equals(signed.data.bytes))
    assert(tx.commit.equals(b.commit.bytes))
    assert.equal(tx.events.length,b.ops.length)
    for(const [i,op] of b.ops.entries()) {
      const p=tx.events[i].payload
      assert.deepEqual([p.operation,`${p.collection}/${p.rkey}`,p.cid],[op.action,op.path,op.cid?.toString()])
    }
  }
  return journal.flatMap(tx=>tx.events.map(e=>e.row))
}

function launch(options,count,onPort=port,wrapper=[]) {
  const [command,...argv]=[...wrapper,bin,'serve','--port','0','--local',String(onPort),'--count',String(count),...options]
  const child=spawn(command,argv,
    {detached:true,timeout:15000})
  const ready=Promise.withResolvers()
  let log=''
  child.stderr.setEncoding('utf8').on('data',s=>{
    log+=s
    const url=log.match(/^ws:\/\/127\.0\.0\.1:\d+\/[^\n]+\n/m)
    if(url) ready.resolve(url[0].trimEnd())
  })
  const done=once(child,'close')
  return {child,ready:ready.promise,done,log:()=>log}
}

async function refuse(options,status=1,onPort=port,wrapper=[]) {
  const before=requests.length
  const p=launch(options,1,onPort,wrapper)
  const [code]=await p.done
  assert.equal(code,status,p.log())
  assert.equal(requests.length,before,'upstream dialed before successful recovery')
  assert(!p.log().includes('ws://'),p.log())
}

async function run(file,previous,batch,{accept=batch.length,kill=false,lock=false,reset=0,start=1,cache,reference,
    reconnect=!!reset}={}) {
  const before=requests.length
  const connected=once(relay,'connection')
  const p=launch([...args(file,!previous.length),...(reconnect?['--reconnect']:[]),...(cache?['--key-cache',cache]:[])],
    batch.length+Number(kill))
  const closedEarly=p.done.then(()=>{throw Error(`server exited after ${previous.length} restored frames: ${p.log()}`)})
  const clients=[]
  const expected=previous.concat(batch.slice(0,accept))
  try {
    const [url,[socket]]=await Promise.race([Promise.all([p.ready,connected]),closedEarly])
    assert.equal(requests[before],cursor(previous))
    if(lock) {
      audit(file)
      await refuse(args(file))
    }
    const all=[],live=[]
    const received=Promise.withResolvers()
    const count=rowCount(expected)-start+1
    const readers=await Promise.all([[`?cursor=${start}`,all],['',live]].map(async ([query,rows])=>{
      const reader=new WebSocket(url+query)
      clients.push(reader)
      reader.on('message',data=>{
        rows.push(data)
        if(rows===all && all.length===count) received.resolve()
      })
      await once(reader,'open')
      return {closed:once(reader,'close')}
    }))
    // Captured restart trials can add readers without retaining an entire
    // replay per socket. Compare every message to the uninterrupted stream.
    const boundary=rowCount(previous)
    const extra=reference?await Promise.all(Array.from({length:subscribers-2},async (_,i)=>{
      const first=boundary?[0,i%boundary,boundary,boundary][i%4]:0
      const query=i%4===3?'':`?cursor=${first+1}&kinds=commit`
      const reader=new WebSocket(url+query)
      clients.push(reader)
      let at=first
      reader.on('message',(data,binary)=>{
        assert(!binary && reference[at]?.equals(data),`reader ${i+3} received wrong row at ${at+1}`)
        at++
      })
      await once(reader,'open')
      return {closed:once(reader,'close'),count:()=>{
        assert.equal(at,reference.length,`reader ${i+3} missed rows`)
        return at-first
      }}
    })): []
    let current=socket
    for(const [i,frame] of batch.entries()) {
      if(i && i===reset) {
        const opening=once(relay,'connection')
        current.close()
        const [reconnected]=await Promise.race([opening,closedEarly])
        assert.equal(requests[before+1],cursor(batch.slice(0,i)))
        // Reconnect must wait for the complete prefix, even on a clean
        // close with outstanding lookups and a multi-operation commit.
        assert.equal(readJournal(file,source).length,previous.length+i)
        current=reconnected
      }
      current.send(frame)
    }
    if(kill) {
      await Promise.race([received.promise,closedEarly])
      process.kill(-p.child.pid,'SIGKILL') // our detached test process group
    }
    const [code,signal]=await p.done
    const closed=await Promise.all([...readers,...extra].map(r=>r.closed))
    if(!kill) for(const [status] of closed) assert.equal(status,1000,p.log())
    if(kill) assert.equal(signal,'SIGKILL')
    else {
      assert.equal(code,accept===batch.length?0:1,p.log())
      if(accept<batch.length) assert(p.log().includes(`rejected frame ${accept+1},`),p.log())
    }
    assert.equal(requests.length,before+1+Number(!!reset))
    const stored=await check(file,expected)
    if(reference) {
      assert.equal(stored.length,reference.length)
      stored.forEach((row,i)=>assert(row.equals(reference[i]),`archive changed at ${i+1}`))
      const total=extra.reduce((n,reader)=>n+reader.count(),all.length+live.length)
      const trial=accept<batch.length?'Rejection prefix':'Restart replay'
      console.log(`${trial}: ${clients.length} subscribers, ${total} byte-checked deliveries across cursor and live-only subscriptions.`)
    }
    for(const [received,first] of [[all,start-1],[live,rowCount(previous)]]) {
      if(kill && received===live) continue // peer can be killed mid-send
      assert.equal(received.length,stored.length-first,p.log())
      received.forEach((bytes,i)=>assert(bytes.equals(stored[first+i]),`mismatch at ${first+i+1}`))
    }
    return p.log()
  } finally {
    if(p.child.exitCode===null && p.child.signalCode===null) p.child.kill()
    for(const client of clients) client.terminate()
    for(const socket of relay.clients) socket.terminate()
    await p.done
  }
}

async function generated(opts) {
  const identities=new Map()
  const {frames}=await synthetic(identities,opts)
  for(const [did,doc] of identities) docs.set(did,JSON.stringify(doc))
  return frames
}

// Optional Linux fault injection. Restrict file-size limits and syscall
// failures to the disposable server process group and its private archive.
async function storageFailures(frames,multi,complete) {
  const file=join(root,'storage-failure'),trace=join(root,'sync.trace')
  const prefix=complete.subarray(0,multi.start)
  const failSync=n=>['strace','-f','-o',trace,'-e','trace=fsync','-e',`inject=fsync:error=EIO:when=${n}`,'--']
  const injected=()=>assert.match(readFileSync(trace,'utf8'),/fsync\(.*EIO.*INJECTED/)
  writeFileSync(file,prefix,{mode:0o600})
  // Startup syncs both the recovered log and its directory before opening
  // the listener or requesting the restored relay cursor.
  for(const n of [1,2]) {
    await refuse(args(file),1,port,failSync(n))
    injected()
    assert(readFileSync(file).equals(prefix))
  }
  for(const partial of [true,false]) {
    writeFileSync(file,prefix)
    const wrapper=partial?['prlimit','--core=0',`--fsize=${multi.end-1}`,'--']:failSync(3)
    const before=requests.length
    const connected=once(relay,'connection')
    const p=launch([...args(file),'--reconnect'],2,port,wrapper)
    let reader
    try {
      const early=p.done.then(()=>{throw Error(`unexpected startup failure: ${p.log()}`)})
      const [url,[upstream]]=await Promise.race([Promise.all([p.ready,connected]),early])
      assert.equal(requests[before],cursor(frames.slice(0,2)))
      const emitted=[]
      reader=new WebSocket(url)
      reader.on('message',data=>emitted.push(data))
      await once(reader,'open')
      const closed=once(reader,'close')
      upstream.send(frames[2])
      upstream.close() // force the cursor acknowledgement path
      const [code]=await p.done
      await closed
      assert.equal(code,1,p.log())
      assert.equal(requests.length,before+1,'redialed after a storage failure')
      assert.equal(emitted.length,0,'published an unsynced transaction')
      if(!partial) injected()
    } finally {
      if(p.child.exitCode===null && p.child.signalCode===null) p.child.kill()
      reader?.terminate()
      for(const socket of relay.clients) socket.terminate()
      await p.done
    }
    // A failed fsync can leave a complete packet in the page cache. The
    // next successful startup must sync that prefix again before using it.
    assert(readFileSync(file).equals(complete.subarray(0,multi.end-Number(partial))))
    const split=partial?2:3
    await run(file,frames.slice(0,split),frames.slice(split))
    assert(readFileSync(file).equals(complete))
  }
  console.log('Storage failures: short write and failed file, directory and transaction syncs blocked publication and redial. Clean restart matched the uninterrupted archive.')
}

async function syntheticRestarts() {
  const frames=await generated({multi:true,empty:true})
  const file=join(root,'verified')
  await refuse(['--verify','--resume'],2)
  await refuse(['--archive',file,'--resume'],2)
  await refuse([...args(file),'--legacy'],2)
  await refuse([...args(file),'--init-resume'],2)
  await refuse(args(file))
  assert(!existsSync(file))
  audit(file)
  await run(file,[],frames.slice(0,1))
  audit(file,frames.slice(0,1))
  audit(file,null,0) // Default public source cannot match this loopback log.
  assert.equal(statSync(file).mode&0o777,0o600)
  await refuse(args(file,true))
  // Opening a journal as an ordinary verified archive must fail before
  // dialing the relay at its live tip or requesting any identity.
  await refuse(['--verify','--archive',file])
  audit(file,frames.slice(0,1))
  await refuse(args(file),1,port===65535?port-1:port+1)
  await run(file,frames.slice(0,1),frames.slice(1,3),{lock:true,kill:true})
  const prefix=frames.slice(0,3)
  audit(file,prefix)
  const saved=readFileSync(file)
  const [,,multi]=readJournal(file,source)
  assert.equal(multi.events.length,2)
  const next=frames[3]
  for(const bad of [edit(next,{seq:3}),edit(next,{seq:5}),edit(next,{since:'2222222222222'}),
    edit(frames[5],{seq:4}),wire('#info',{name:'OutdatedCursor'})]) {
    await run(file,prefix,[bad,next],{accept:0})
    assert(readFileSync(file).equals(saved))
  }
  const count=lookups.length
  await run(file,prefix,frames.slice(3),{start:2,reset:2})
  assert.equal(lookups.length-count,2,'restored heads must obtain fresh keys')
  const complete=readFileSync(file)
  audit(file,frames)
  if(process.env.JOURNAL_FAULTS==='1') await storageFailures(frames,multi,complete)
  const torn=join(root,'torn')
  for(const cut of [1,7,8,16,35,200,multi.end-multi.start-35, multi.end-multi.start-1]) {
    writeFileSync(torn,saved.subarray(0,multi.start+cut),{mode:0o600})
    audit(torn)
    assert.match(await run(torn,frames.slice(0,2),frames.slice(2)),/recovering incomplete relay transaction/)
    assert(readFileSync(torn).equals(complete),'recovery differs from uninterrupted archive')
  }
  const badFile=join(root,'bad')
  for(const bytes of [Buffer.of(),Buffer.from('BLDSTRM2'),saved.subarray(0,39),saved.subarray(0,40),
    saved.subarray(0,56),...[0,8,42,48,60,78,94,multi.start+5,multi.start+35,multi.end-50,multi.end-1].map(at=>{
      const changed=Buffer.from(saved)
      changed[at]^=1
      return changed
    })]) {
    writeFileSync(badFile,bytes,{mode:0o600})
    audit(badFile)
    await refuse(args(badFile))
    assert(readFileSync(badFile).equals(bytes))
  }
  // Even a checksum-consistent invalid header must fail the verifier's
  // restore pass before either socket opens.
  const rehash=bytes=>{
    createHash('sha256').update(bytes.subarray(multi.start-32,multi.end-32)).digest().copy(bytes,multi.end-32)
    return bytes
  }
  const rejectHistory=async bytes=>{
    writeFileSync(badFile,bytes)
    audit(badFile)
    await refuse(args(badFile))
    assert(readFileSync(badFile).equals(bytes),'failed verifier restore modified the file')
  }
  const wrongDid=Buffer.from(saved)
  wrongDid[multi.start+33]=0
  await rejectHistory(rehash(wrongDid))
  // A torn final packet must not authorize *any* truncation until the
  // parent has checked the entire preceding verifier history.
  const wrongRoot=Buffer.from(saved)
  wrongRoot[multi.start+33+32+13]=0
  await rejectHistory(Buffer.concat([rehash(wrongRoot),complete.subarray(multi.end,multi.end+16)]))
  // A consistent chain is insufficient if the signed-frame metadata and
  // JSON disagree. Change just one field, retaining both valid checksums.
  const start=multi.start+16+saved.readUInt32BE(multi.start+16)+16
  const end=start+saved.readUInt32BE(start-16)
  const original=saved.subarray(start,end)
  for(const [key,value] of [['did',body(frames[1]).repo],['rev','2222222222222'],['seq',7]]) {
    const bytes=Buffer.from(saved),message=JSON.parse(original)
    assert.notEqual(message.payload[key],value)
    message.payload[key]=value
    const updated=Buffer.from(JSON.stringify(message))
    assert.equal(updated.length,original.length)
    updated.copy(bytes,start)
    createHash('sha256').update(updated).digest().copy(bytes,end)
    await rejectHistory(rehash(bytes))
  }
  const alias=join(root,'alias')
  symlinkSync(root,alias)
  await refuse(args(join(alias,'verified')))
  symlinkSync(file,join(root,'link'))
  await refuse(args(join(root,'link')))
  execFileSync('mkfifo',[join(root,'pipe')])
  await refuse(args(join(root,'pipe')))
  chmodSync(file,0o644)
  await refuse(args(file))
  chmodSync(file,0o600)
  chmodSync(root,0o755)
  await refuse(args(file))
  chmodSync(root,0o700)
  linkSync(file,join(root,'hardlink'))
  await refuse(args(file))
  assert(readFileSync(file).equals(complete))
  console.log('Verified restart: empty and multi-operation commits, SIGKILL, reconnect, replay, eight torn tails, corrupt metadata and rows, wrong source, unsafe paths and concurrent writers checked.')

  const controls=join(root,'controls')
  const first=body(frames[1])
  const signal=(tag,fields)=>wire(tag,{did:first.repo,seq:1,time:first.time,...fields})
  const events=ordered(frames[0],frames[1],signal('#account',{active:false}),signal('#identity',{}),
    signal('#account',{active:true}),signal('#sync',{rev:first.rev,blocks:first.blocks}),next,frames[5])
  await run(controls,[],events.slice(0,4))
  await run(controls,events.slice(0,4),[edit(next,{seq:5})],{accept:0})
  await run(controls,events.slice(0,4),events.slice(4,6))
  await run(controls,events.slice(0,6),events.slice(6))
  audit(controls,events)
  // A still-valid disk entry is insufficient for the first continuation
  // after restart. A directory that now rejects the old key must stop it.
  const cache=mkdtempSync(join(root,'keys-'))
  const cached=join(root,'cached')
  await run(cached,[],prefix,{cache})
  const keyFile=join(cache,`local-${port}-${first.repo}`)
  const coldKey=readFileSync(keyFile),coldHistory=readFileSync(cached)
  const before=lookups.length,old=docs.get(first.repo)
  const changed=new Map()
  await synthetic(changed)
  docs.set(first.repo,JSON.stringify(changed.get(first.repo)))
  await run(cached,prefix,[next],{accept:0,cache})
  assert.equal(lookups.length,before+1)
  assert(readFileSync(keyFile).equals(coldKey))
  assert(readFileSync(cached).equals(coldHistory))
  docs.set(first.repo,old)
  await run(cached,prefix,frames.slice(3),{cache})
  assert.equal(lookups.length,before+3)
  // A user can accidentally choose a cache filename as the archive path.
  // Both a successful key lookup and a subsequent invalidation must leave
  // that archive in place, including across a restart.
  const collision=mkdtempSync(join(root,'collision-'))
  const same=join(collision,`local-${port}-${first.repo}`)
  await run(same,[],events.slice(0,4),{cache:collision})
  await run(same,events.slice(0,4),events.slice(4),{cache:collision})
  console.log('Restored heads ignored a stale disk key; lookup failure left the archive and cache intact. Cache filename collision preserved the archive.')
  const broken=await generated({multi:true,brokenPrev:true})
  const fork=join(root,'fork')
  await run(fork,[],broken.slice(0,3))
  await run(fork,broken.slice(0,3),broken.slice(3),{accept:0})
  const large=await generated({multi:true,padding:570000})
  const largeFile=join(root,'large')
  await run(largeFile,[],large.slice(0,3))
  await run(largeFile,large.slice(0,3),large.slice(3))
  audit(largeFile,large)
  const deep=await generated({deep:true})
  const deepFile=join(root,'deep')
  await run(deepFile,[],deep.slice(0,2))
  await run(deepFile,deep.slice(0,2),deep.slice(2))
  audit(deepFile,deep)
  console.log('Read-only archive audit checked counts and relay position; refused incomplete, corrupt, mismatched and locked histories without altering files.')
  console.log('Restored inactive state, reactivation, identity and exact signed sync; broken signed predecessor rejected. Replayed a commit exceeding 1 MiB of JSON.')
}

async function captured(dir,index) {
  const simulated=existsSync(join(dir,'signed.frames')) && !existsSync(join(dir,'captured.frames'))
  const input=readFileSync(join(dir,simulated?'signed.frames':'captured.frames'))
  const frames=[],seen=new Set()
  let split=0,last=0
  for(let i=0;i<input.length;) {
    const end=i+4+input.readUInt32BE(i)
    assert(end<=input.length)
    const f=input.subarray(i+4,end),b=body(f)
    assert.match(b.repo,/^did:plc:[a-z2-7]{24}$/)
    // A sampled capture can have deliberate gaps. Exercise an actual
    // continuation at an adjacent pair, with the original sequences intact.
    if(seen.has(b.repo) && b.seq===last+1 && !split && (!simulated || frames.length>600)) split=frames.length
    last=b.seq
    seen.add(b.repo)
    docs.set(b.repo,readFileSync(join(dir,b.repo)))
    frames.push(f)
    i=end
  }
  assert(split>0,'need a real continuation across the restart')
  const file=join(root,`captured-${index}`),previous=frames.slice(0,split)
  await run(file,[],previous)
  const saved=readFileSync(file)
  await run(file,previous,[edit(frames[split],{since:'2222222222222'}),frames[split+1]],{accept:0})
  assert(readFileSync(file).equals(saved))
  let reference
  if(subscribers>2) {
    const output=execFileSync(bin,['events'],{input,maxBuffer:64<<20,timeout:10000})
    reference=output.toString().trimEnd().split('\n').map(row=>Buffer.from(row))
    assert.equal(reference.length,rowCount(frames))
  }
  await run(file,previous,frames.slice(split),{reference})
  audit(file,frames)
  console.log(`${simulated?'Simulator':'Capture'}: ${frames.length} signed commits, ${rowCount(frames)} deliveries, valid continuation after ${split} frames and incorrect since rejected.`)
  // A complete but damaged CAR followed by valid queued frames must stop
  // ingestion, even with reconnect enabled. Retrying from the last accepted
  // upstream position with the original bytes must reproduce the full log.
  const retry=join(root,`retry-${index}`)
  const blocks=Buffer.from(body(frames[split]).blocks)
  blocks[blocks.length-1]^=1
  const bad=edit(frames[split],{blocks})
  await run(retry,[],[...previous,bad,...frames.slice(split+1,split+17)],{
    accept:split,reconnect:true,reference:reference?.slice(0,rowCount(previous))
  })
  audit(retry,previous)
  assert(readFileSync(retry).equals(saved),'rejected frame changed the verified prefix')
  await run(retry,previous,frames.slice(split))
  assert(readFileSync(retry).equals(readFileSync(file)),'corrected continuation changed the archive')
  console.log(`Corrupt CAR at frame ${split+1}: no later delivery or redial; corrected restart matched the entire archive.`)
}

try {
  await syntheticRestarts()
  for(const [i,dir] of process.argv.slice(2).entries()) await captured(dir,i)
} finally {
  relay.close()
  http.closeAllConnections()
  http.close()
  rmSync(root,{recursive:true,force:true})
}
