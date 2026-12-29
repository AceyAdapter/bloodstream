// Interrupt the upstream socket while a subscriber stays connected. No
// public endpoints. Optional simulator directory adds verified chain cases.
import {spawn} from 'node:child_process'
import {once} from 'node:events'
import {readFileSync, mkdtempSync, rmSync} from 'node:fs'
import {tmpdir} from 'node:os'
import {join} from 'node:path'
import {createServer} from 'node:http'
import {encode,decodeAll} from '@atproto/lex-cbor'
import WebSocket,{WebSocketServer} from 'ws'
import assert from 'node:assert/strict'
import {synthetic} from './signed-fixture.mjs'
import {archiveRows} from './archive-check.mjs'

const bin = process.env.BLOODSTREAM_BIN || 'target/bloodstream'
const directory = process.argv[2]
const control = seq => Buffer.concat([encode({op:1,t:'#account'}),encode({
  did:'did:plc:aaaaaaaaaaaaaaaaaaaaaaaa',active:true,time:'2026-01-01T00:00:00Z',seq})])
const seq = frame => [...decodeAll(frame)][1].seq
function operations(frames) {
  return frames.flatMap(frame=>{
    const [,body]=decodeAll(frame)
    return body.ops.map(op=>[body.repo,body.rev,op.action,op.path,op.cid?.toString()])
  })
}
async function trial(first,second,{docs,verify=!!docs,enable=true,clean=false,ok=true,resetAgain=false}={}) {
  const temp=mkdtempSync(join(tmpdir(),'bloodstream-resume-'))
  const before=verify?operations(first).length:first.length
  const lookups=[]
  const http=createServer((req,res)=>{
    if (!verify || !/^\/did:plc:[a-z2-7]{24}$/.test(req.url)) return res.writeHead(404).end()
    res.setHeader('Content-Type','application/json')
    const did=req.url.slice(1)
    lookups.push(did)
    // Let the clean close arrive while the signed prefix is still pending.
    if (docs) return setTimeout(()=>res.end(JSON.stringify(docs.get(did))),25)
    res.end(readFileSync(join(directory,did)))
  })
  const relay=new WebSocketServer({server:http})
  const requests=[]
  const downstream=Promise.withResolvers()
  relay.on('connection',async (socket,req)=>{
    requests.push(req.url)
    const initial=requests.length===1
    if (resetAgain && requests.length===2) return socket.terminate()
    await downstream.promise
    for (const frame of initial?first:second) socket.send(frame)
    if (initial && clean) socket.close()
  })
  http.listen(0,'127.0.0.1')
  await once(http,'listening')
  const child=spawn(bin,['serve','--local',String(http.address().port),'--port','0',
    '--archive',join(temp,'archive'),'--count',String(first.length+second.length),
    ...(enable?['--reconnect']:[]),...(verify?['--verify']:[])],{timeout:10000})
  const done=once(child,'close')
  let log='',client
  const ready=Promise.withResolvers()
  child.stderr.setEncoding('utf8').on('data',part=>{
    log+=part
    if (log.includes('\n')) ready.resolve(log.split('\n')[0])
  })
  try {
    const url=await Promise.race([ready.promise,done.then(()=>{throw Error(log)})])
    assert.match(url,/^ws:\/\/127\.0\.0\.1:\d+\//)
    client=new WebSocket(url)
    const rows=[], received=[]
    client.on('message',data=>{
      rows.push(JSON.parse(data).payload)
      received.push(data)
      if (!clean && rows.length===before) {
        for (const socket of relay.clients) socket.terminate()
      }
    })
    await once(client,'open')
    const closed=once(client,'close')
    downstream.resolve()
    const [code]=await done
    await closed
    assert.equal(code,ok?0:1,log)
    const path='/xrpc/com.atproto.sync.subscribeRepos'
    const resumed=`${path}?cursor=${seq(first.at(-1))}`
    assert.deepEqual(requests,enable?[path,resumed,...(resetAgain?[resumed]:[])]:[path],log)
    const expected=ok?[...first,...second]:first
    const events=verify?operations(expected):expected.map(seq)
    assert.deepEqual(rows.map(p=>p.seq),events.map((_,i)=>i+1))
    const stored=[...archiveRows(join(temp,'archive'))]
    assert.equal(stored.length,events.length)
    for (const [i,{row}] of stored.entries()) assert(row.equals(received[i]),`archive differs at sequence ${i+1}`)
    if (verify) {
      assert.deepEqual(rows.map(p=>[p.did,p.rev,p.operation,`${p.collection}/${p.rkey}`,p.cid]),events)
      assert.deepEqual(lookups.sort(),[...new Set(events.map(e=>e[0]))].sort(),'reconnect lost a validated key')
      if (!ok) assert.match(log,/rejected frame/)
    } else assert.deepEqual(rows.map(p=>p.account.seq),events)
  } finally {
    if (child.exitCode===null) child.kill()
    client?.terminate()
    for (const socket of relay.clients) socket.terminate()
    relay.close()
    http.closeAllConnections()
    http.close()
    await done
    rmSync(temp,{recursive:true,force:true})
  }
}
const first=[control(900),control(901)]
await trial(first,[control(902),control(903)])
await trial(first,[control(902)],{clean:true})
await trial(first,[control(902)],{resetAgain:true})
await trial(first,[control(902)],{enable:false,ok:false})
await trial(first,[control(901)],{ok:false})
await trial(first,[control(904)],{ok:false})
await trial(first,[Buffer.of(0)],{ok:false})
await trial(first,[Buffer.concat([encode({op:1,t:'#info'}),encode({name:'OutdatedCursor'})])],{ok:false})
console.log('Reconnect: clean close and reset resumed at the relay cursor, preserved subscriber order, rejected duplicate, gap and malformed frame.')
// The second relay frame publishes two events. The next connection must
// request cursor=2 even though the subscriber has already received seq=3.
const docs=new Map()
const valid=await synthetic(docs,{multi:true})
assert.equal(operations(valid.frames.slice(0,2)).length,3)
await trial(valid.frames.slice(0,2),valid.frames.slice(2),{docs,clean:true})
const broken=await synthetic(docs,{multi:true,brokenPrev:true})
await trial(broken.frames.slice(0,3),broken.frames.slice(3),{docs,ok:false})
console.log('Signed reconnect: drained pending lookups, preserved keys and heads across multi-operation commits, rejected a broken signed link.')
if (directory) {
  const bytes=readFileSync(join(directory,'signed.frames'))
  const frames=[]
  for (let i=0;i<bytes.length && frames.length<65;) {
    const end=i+4+bytes.readUInt32BE(i)
    frames.push(bytes.subarray(i+4,end))
    i=end
  }
  const [h,b]=decodeAll(frames[64])
  assert.equal(b.repo,[...decodeAll(frames[0])][1].repo)
  await trial(frames.slice(0,64),[frames[64]],{verify:true})
  const fork=Buffer.concat([encode(h),encode({...b,since:'3lzzzzzzzzzzz'})])
  await trial(frames.slice(0,64),[fork],{verify:true,ok:false})
  console.log('Verified heads survived reconnect: valid continuation passed, broken chain rejected.')
}
