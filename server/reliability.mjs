// End-to-end shutdown and key rotation with real reader, writer and client
// sockets. No external endpoints. Run from the root after make native dictionary.
import assert from 'node:assert/strict'
import {spawn,spawnSync} from 'node:child_process'
import {once} from 'node:events'
import {mkdtempSync,readFileSync,rmSync} from 'node:fs'
import {createServer} from 'node:http'
import {tmpdir} from 'node:os'
import {join} from 'node:path'
import {isDeepStrictEqual} from 'node:util'
import {decodeAll,encode} from '@atproto/lex-cbor'
import WebSocket,{WebSocketServer} from 'ws'
import {expectedEvents,expectedMessage} from '../oracle.mjs'
import {readJournal} from './archive-check.mjs'
import {ordered,synthetic} from './signed-fixture.mjs'

const bin=process.env.BLOODSTREAM_BIN || 'target/bloodstream'
const dict='target/v2.zdict'
const dictionary=readFileSync(dict).readUInt32LE(4)
const body=f=>[...decodeAll(f)][1]
const docs=new Map(),rotated=new Map()
const first=await synthetic(docs)
const changed=await synthetic(rotated)
const did=body(first.frames[0]).repo
const notice=(t,fields)=>Buffer.concat([encode({op:1,t}),encode({
  seq:1,did,time:body(first.frames[0]).time,...fields
})])
// Same first record, revision and root. The next commit has a new signing
// key. Going back to the old key for the third commit must fail.
const controls=[notice('#account',{active:false}),notice('#identity',{handle:'new.example.org'}),
  notice('#account',{active:true})]
const large=[]
for(let offset=2;offset<=24;offset+=2) {
  const {frames}=await synthetic(docs,{offset,padding:700000})
  large.push(frames[1])
}
const prefix=ordered(first.frames[0],first.frames[1],...controls,changed.frames[2],...large)
const trailing=ordered(...prefix,first.frames[4],changed.frames[4],first.frames[3]).slice(prefix.length)
const one=f=>{
  const size=Buffer.alloc(4)
  size.writeUInt32BE(f.length)
  const items=[...expectedEvents(Buffer.concat([size,f]))]
  assert.equal(items.length,1)
  return items[0]
}

async function trial(mode,frames) {
  const expected=frames.map((f,i)=>expectedMessage(one(f),i+1))
  const slow=mode==='rotation'
  const dir=mkdtempSync(join(tmpdir(),'bloodstream-reliability-'))
  const file=join(dir,'archive')
  let connections=0,calls=0
  const http=createServer((req,res)=>{
    const id=req.url.slice(1)
    assert(docs.has(id))
    const doc=id===did && ++calls>1 ? rotated.get(id) : docs.get(id)
    res.setHeader('Content-Type','application/json')
    // On early close there may still be a lookup for the valid prefix.
    if(!slow && id===did) return setTimeout(()=>res.end(JSON.stringify(doc)),30)
    res.end(JSON.stringify(doc))
  })
  const relay=new WebSocketServer({server:http,perMessageDeflate:false})
  relay.on('connection',()=>connections++)
  http.listen(0,'127.0.0.1')
  await once(http,'listening')
  const port=String(http.address().port)
  const connected=once(relay,'connection')
  const child=spawn(bin,['serve','--local',port,'--port','0','--verify','--lookup-workers','8',
    '--init-resume','--archive',file,'--dictionary',dict,
    '--count',String(frames.length+(mode==='limit'?0:3)),...(mode==='partial'?[]:['--reconnect'])],
    {timeout:20000})
  const done=once(child,'close')
  const ready=Promise.withResolvers()
  let log=''
  child.stderr.setEncoding('utf8').on('data',s=>{
    log+=s
    if(log.includes('\n')) ready.resolve(log.split('\n')[0])
  })
  const early=done.then(()=>{throw Error(`early shutdown: ${log}`)})
  const clients=[]
  try {
    const [url,[socket]]=await Promise.race([Promise.all([ready.promise,connected]),early])
    assert.match(url,/^ws:\/\/127\.0\.0\.1:\d+\//)
    async function reader(query='',compressed=false) {
      const ws=new WebSocket(url+query,{perMessageDeflate:false})
      clients.push(ws)
      const rows=[]
      ws.on('message',(data,binary)=>{
        assert.equal(binary,compressed)
        rows.push(data)
      })
      const closed=once(ws,'close')
      await once(ws,'open')
      return {ws,rows,closed}
    }
    const live=await reader()
    const compressed=await reader(`?zstdDictionary=${dictionary}`,true)
    const stalled=slow && await reader()
    if(stalled) stalled.ws.pause()
    // Ping between fragments. This interrupted message must be reassembled
    // before any subscriber sees it or the relay cursor advances.
    const pong=once(socket,'pong')
    socket.send(frames[0].subarray(0,11),{fin:false})
    socket.ping('mid-frame')
    const [reply]=await Promise.race([pong,early])
    assert.equal(reply.toString(),'mid-frame')
    assert.equal(live.rows.length,0)
    socket.send(frames[0].subarray(11))
    let replay
    for(let i=1;i<frames.length;i++) {
      // Pace by the healthy reader so only the intentionally paused peer
      // exceeds its queue. Join the DID-filtered reader after the controls.
      if(slow) {
        while(live.rows.length<i) await Promise.race([once(live.ws,'message'),early])
        if(i===6) replay=await reader(`?cursor=1&dids=${encodeURIComponent(did)}`)
      }
      socket.send(frames[i])
    }
    if(mode==='partial') {
      socket.send(trailing[0].subarray(0,30),{fin:false})
      socket.close()
    } else if(mode==='rotation') {
      for(const frame of trailing) socket.send(frame)
    } else {
      // Ignore this after reaching --count; reject otherwise. The valid
      // binary message queued immediately after the text must never leak.
      socket.send('unexpected text')
      socket.send(ordered(...frames,first.frames[2]).at(-1))
    }
    const [code]=await done
    if(stalled) stalled.ws.resume()
    assert.equal(code,mode==='limit'?0:1,log)
    assert.equal(connections,1,'unexpected redial')
    assert.match(log,new RegExp(`events=${expected.length} skipped=0 slow=${Number(slow)}\\b`))
    for(const c of [live,compressed,replay].filter(Boolean)) assert.equal((await c.closed)[0],1000,log)
    const journal=readJournal(file,`ws://127.0.0.1:${port}/xrpc/com.atproto.sync.subscribeRepos`)
    assert.equal(journal.length,frames.length)
    assert.equal(live.rows.length,expected.length)
    assert.equal(compressed.rows.length,expected.length)
    for(const [i,row] of live.rows.entries()) {
      assert(isDeepStrictEqual(JSON.parse(row),expected[i]),`independent event mismatch at ${i+1}`)
      assert.equal(journal[i].position,body(frames[i]).seq)
      assert.equal(journal[i].events.length,1)
      assert(row.equals(journal[i].events[0].row))
    }
    const decoded=spawnSync('zstd',['-dc','-D',dict],{input:Buffer.concat(compressed.rows),maxBuffer:32<<20})
    assert.equal(decoded.status,0)
    assert(decoded.stdout.equals(Buffer.concat(live.rows)))
    if(slow) {
      assert(log.includes(`rejected frame ${frames.length+1},`),log)
      assert.equal(calls,3,'expected the original key, a rotation and one refresh on mismatch')
      assert.deepEqual(replay.rows,live.rows.filter((_,i)=>expected[i].payload.did===did))
      assert.equal((await stalled.closed)[0],1006)
      assert(stalled.rows.length<live.rows.length)
      assert(stalled.rows.every((row,i)=>row.equals(live.rows[i])))
    } else assert.equal(calls,1)
    console.log(`${mode}: ${frames.length} verified frames, ${live.rows.length+compressed.rows.length+(replay?.rows.length??0)} healthy deliveries, ${Number(slow)} stalled reader evicted, exit ${code}.`)
  } finally {
    for(const c of clients)c.terminate()
    for(const s of relay.clients)s.terminate()
    if(child.exitCode===null && child.signalCode===null) child.kill()
    await done
    relay.close()
    http.closeAllConnections()
    http.close()
    rmSync(dir,{recursive:true,force:true})
  }
}
for(const mode of ['limit','text','partial']) await trial(mode,first.frames.slice(0,2))
await trial('rotation',prefix)
