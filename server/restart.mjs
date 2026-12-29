// Isolate the opt-in key cache. Two new processes per pair use the same
// fixture port and signing-key cache but different, empty event archives.
import {once} from 'node:events'
import {spawn,spawnSync} from 'node:child_process'
import {createServer} from 'node:http'
import {createHash} from 'node:crypto'
import {readFileSync,mkdtempSync,rmSync} from 'node:fs'
import {join} from 'node:path'
import WebSocket,{WebSocketServer} from 'ws'
import {decodeAll} from '@atproto/lex-cbor'
import assert from 'node:assert/strict'
import {archiveRows} from './archive-check.mjs'

const dir=process.argv[2]
const bin=process.env.BLOODSTREAM_BIN || 'target/bloodstream'
const lag=Number(process.env.PLC_DELAY_MS??10)
assert(Number.isInteger(lag) && lag>=0 && lag<=100)
const input=readFileSync(join(dir,'captured.frames'))
const frames=[],ids=new Set()
for(let i=0;i<input.length;) {
  const end=i+4+input.readUInt32BE(i)
  const frame=input.subarray(i+4,end)
  const [header,body]=decodeAll(frame)
  assert(header.t==='#commit' && /^did:plc:[a-z2-7]{24}$/.test(body.repo))
  frames.push(frame)
  ids.add(body.repo)
  i=end
}
const reference=spawnSync(bin,['events'],{input,maxBuffer:64<<20})
assert.equal(reference.status,0)
const rows=reference.stdout.toString().trimEnd().split('\n').map(s=>Buffer.from(s))
const hash=b=>createHash('sha256').update(b).digest('hex')
const report={input_sha256:hash(input),bloodstream_sha256:hash(readFileSync(bin)),plc_delay_ms:lag,
  commits:frames.length,events:rows.length,identities:ids.size,pairs:[]}
async function pair() {
  const temp=mkdtempSync(join(dir,'key-run-'))
  let lookups=0
  const http=createServer((req,res)=>{
    if(!ids.has(req.url.slice(1))) return res.writeHead(404).end()
    const doc=readFileSync(join(dir,req.url.slice(1)))
    lookups++
    res.setHeader('Content-Type','application/json')
    setTimeout(()=>res.end(doc),lag)
  })
  const relay=new WebSocketServer({server:http})
  http.listen(0,'127.0.0.1')
  await once(http,'listening')
  async function run(warm) {
    lookups=0
    const upstream=once(relay,'connection')
    const history=join(temp,warm?'second':'first')
    const proc=spawn('taskset',['-c',process.env.SERVER_CPUS || '8,10,12,14',bin,'serve',
      '--local',String(http.address().port),'--port','0','--verify','--key-cache',temp,
      '--archive',history,'--count',String(frames.length)],{timeout:30000})
    const done=once(proc,'close')
    const ready=Promise.withResolvers()
    let client,log=''
    proc.stderr.setEncoding('utf8').on('data',part=>{
      log+=part
      if (log.includes('\n')) ready.resolve(log.split('\n')[0])
    })
    try {
      const [url,[socket]]=await Promise.race([Promise.all([ready.promise,upstream]),
        done.then(()=>{throw Error('server exited during setup')})])
      assert.match(url,/^ws:\/\/127\.0\.0\.1:\d+\//)
      client=new WebSocket(url)
      let n=0,last
      client.on('message',(data,binary)=>{
        last=performance.now()
        assert(!binary && rows[n++]?.equals(data),'wrong payload on restart')
      })
      await once(client,'open')
      const closed=once(client,'close')
      const start=performance.now()
      frames.forEach(f=>socket.send(f))
      const [code]=await done
      assert.equal(code,0)
      assert.equal((await closed)[0],1000)
      assert.equal(n,rows.length)
      assert.equal(lookups,warm?0:ids.size)
      let saved=0
      for (const {row} of archiveRows(history)) assert(row.equals(rows[saved++]),'wrong archived payload on restart')
      assert.equal(saved,n)
      return {plc_lookups:lookups,elapsed_ms:last-start}
    } finally {
      if(proc.exitCode===null) proc.kill()
      client?.terminate()
      await done
    }
  }
  try { return {cold:await run(false),warm:await run(true)} }
  finally {
    for(const s of relay.clients) s.terminate()
    relay.close()
    http.closeAllConnections()
    http.close()
    rmSync(temp,{recursive:true,force:true})
  }
}
for(let i=0;i<3;i++) report.pairs.push(await pair())
console.log(JSON.stringify(report,null,2))
