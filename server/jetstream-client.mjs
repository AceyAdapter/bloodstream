// Run from the root after building comparison/subscriber with the pinned Go module.
// A verified server plus the upstream Jetstream client. No public sockets.
import assert from 'node:assert/strict'
import {spawn} from 'node:child_process'
import {once} from 'node:events'
import {mkdtempSync,rmSync} from 'node:fs'
import {createServer} from 'node:http'
import {tmpdir} from 'node:os'
import {join} from 'node:path'
import {decodeAll,encode} from '@atproto/lex-cbor'
import {WebSocketServer} from 'ws'
import {expectedEvents} from '../oracle.mjs'
import {ordered,synthetic} from './signed-fixture.mjs'

const root=mkdtempSync(join(tmpdir(),'jetstream-client-'))
const docs=new Map()
const {frames,mutations}=await synthetic(docs,{multi:true})
const [a]=docs.keys()
const time='2026-01-01T00:00:00Z'
const control=(t,fields)=>Buffer.concat([encode({op:1,t}),encode({did:a,time,...fields})])
const later='2026-01-01T00:00:01Z'
const input=ordered(...frames,control('#identity',{handle:'alice.example.com'}),...mutations,control('#account',{active:false})).map((f,i)=>{
  if (i<3) return f
  const [header,body]=decodeAll(f)
  return Buffer.concat([encode(header),encode({...body,time:later})])
})
const expected=input.flatMap(f=>{
  const header=Buffer.alloc(4)
  header.writeUInt32BE(f.length)
  return [...expectedEvents(Buffer.concat([header,f]))]
}).map((event,i)=>({...event,seq:i+1}))
const server=createServer((req,res)=>{
  const doc=docs.get(req.url.slice(1))
  assert(doc)
  res.writeHead(200,{'Content-Type':'application/json'}).end(JSON.stringify(doc))
})
const relay=new WebSocketServer({server})
const connection=once(relay,'connection')
server.listen(0,'127.0.0.1')
await once(server,'listening')
const proc=spawn(process.env.BLOODSTREAM_BIN||'target/bloodstream',['serve','--local',String(server.address().port),
  '--port','0','--verify','--archive',join(root,'journal'),'--init-resume','--compress','--count',String(input.length+1)],
  {timeout:30000})
const done=once(proc,'close')
let log=''
const ready=Promise.withResolvers()
proc.stderr.setEncoding('utf8').on('data',s=>{
  log+=s
  const m=log.match(/^ws:\/\/127\.0\.0\.1:(\d+)\//m)
  if(m) ready.resolve(m[1])
})
async function check(port,want,opts,send){
  const go=spawn(process.env.JETSTREAM_CLIENT||'comparison/.cache/subscriber',['-port',port,'-n',String(want.length),...opts],
    {timeout:12000})
  let out='',err=''
  go.stdout.setEncoding('utf8').on('data',s=>{
    out+=s
    if(send&&out.startsWith('ready\n')){send();send=undefined}
  })
  go.stderr.setEncoding('utf8').on('data',s=>{err+=s})
  const [code]=await once(go,'close')
  assert.equal(code,0,`${opts.join(' ')}: ${err}\n${log}`)
  const [status,...lines]=out.trim().split('\n')
  assert.equal(status,'ready')
  assert.equal(lines.length,want.length)
  for(const [i,row] of lines.entries()){
    const ev=JSON.parse(row)
    const {did,seq,kind,event,time}=want[i]
    assert.deepEqual([ev.did,ev.cursor,ev.kind,ev.time_us,ev.witnessed_at_us],[did,seq,kind,Date.parse(time)*1000,Date.parse(time)*1000])
    const payload=ev[kind]
    delete payload.record_cbor
    assert.deepEqual(payload,event)
  }
}
try{
  const [port,[up]]=await Promise.race([Promise.all([ready.promise,connection]),done.then(()=>{throw Error(log)})])
  await check(port,expected,[],()=>input.forEach(f=>up.send(f)))
  // Cursor 2 is the first half of a two-operation commit. Jetstream drops
  // its already-consumed boundary event and must retain the second half.
  await check(port,expected.slice(2),['-cursor','2','-zstd'])
  const fromTime=expected.filter(e=>e.time===later)
  const since=['-cursor',String(Date.parse(later)*1000)]
  await check(port,fromTime,since)
  await check(port,fromTime.filter(e=>e.did===a&&e.kind==='commit'),[...since,'-did',a])
  up.send(control('#identity',{seq:input.length+1}))
  assert.equal((await done)[0],0,log)
  console.log('Jetstream v0.4.9 client: verified live feed, dictionary compression, sequence deduplication, time cursor, filters, controls, edits and deletes passed.')
}finally{
  if(proc.exitCode===null&&proc.signalCode===null)proc.kill()
  for(const ws of relay.clients)ws.terminate()
  relay.close()
  server.closeAllConnections()
  server.close()
  await done
  rmSync(root,{recursive:true,force:true})
}
