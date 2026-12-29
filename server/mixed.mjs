// Exercise archive + delivery with real converted traffic. Run at the project
// root. Only aggregate measurements leave the private capture directory.
import {spawn,spawnSync} from 'node:child_process'
import {once} from 'node:events'
import {readFileSync,mkdtempSync,rmSync} from 'node:fs'
import {join,dirname} from 'node:path'
import {createHash} from 'node:crypto'
import assert from 'node:assert/strict'
import WebSocket from 'ws'

const file = process.argv[2]
const input = readFileSync(file)
const bin = process.env.BLOODSTREAM_BIN || 'target/bloodstream'
const dictionary = 'target/v2.zdict'
const id = readFileSync(dictionary).readUInt32LE(4)
const result = spawnSync(bin,['events'],{input,maxBuffer:128<<20})
assert.equal(result.status,0)
const lines = result.stdout.toString().trimEnd().split('\n')
// Repeat to exceed the stalled clients' socket buffers and 2 MiB queue.
const copies = 3
const full = [], posts = [], graph = []
for (let j=0;j<copies;j++) for (const line of lines) {
  const {payload:p} = JSON.parse(line)
  const row = Buffer.from(line.replace(/,"seq":\d+,/,`,"seq":${full.length+1},`))
  full.push(row)
  if (p.collection==='app.bsky.feed.post') posts.push(row)
  if (!p.collection || p.collection.startsWith('app.bsky.graph.')) graph.push(row)
}
assert(posts.length && graph.length)
const expectedBinary = Buffer.concat(full)
const report = {input_sha256:createHash('sha256').update(input).digest('hex'),copies,
  bloodstream_sha256:createHash('sha256').update(readFileSync(bin)).digest('hex'),
  per_reader:{all:full.length,posts:posts.length,graph:graph.length,compressed:full.length,replay:full.length},
  readers_per_group:4,paused:4,runs:[]}
async function trial() {
  const dir = mkdtempSync(join(dirname(file),'mixed-'))
  const child = spawn(bin,['fanout','--v2','--port','0','--dictionary',dictionary,
    '--archive',join(dir,'history')],{timeout:30000})
  const done = once(child,'close')
  const sockets = [], closes = [], compressed = []
  const started = Promise.withResolvers()
  const firstBatch = Promise.withResolvers()
  let log='', last=0, deliveries=0, bytes=0
  child.stderr.setEncoding('utf8').on('data',chunk=>{
    log+=chunk
    if (log.includes('\n')) started.resolve(log.split('\n')[0])
  })
  const stopped = done.then(()=>{ throw Error('early stop: '+log) })
  try {
    const url = await Promise.race([started.promise,stopped])
    assert.match(url,/^ws:\/\/127\.0\.0\.1:\d+\//)
    async function subscribe(query,want,binary=false) {
      const socket = new WebSocket(url+query,{perMessageDeflate:false})
      sockets.push(socket)
      const frames = []
      if (binary) compressed.push(frames)
      let n=0
      socket.on('message',(data,bin)=>{
        if (!want) return
        assert.equal(bin,binary)
        if (binary) frames.push(data)
        else assert(want[n]?.equals(data),`wrong message ${n+1} on ${query}`)
        n++
        if (query==='' && n===lines.length) firstBatch.resolve()
        deliveries++
        bytes+=data.length
        last=performance.now()
      })
      await once(socket,'open')
      if (!want) socket.pause()
      socket.on('close',code=>closes.push({code,n,expected:want?.length}))
    }
    for (let i=0;i<report.readers_per_group;i++) {
      await subscribe('',full)
      await subscribe('?collections=app.bsky.feed.post&kinds=commit',posts)
      await subscribe('?collections=app.bsky.graph.*',graph)
      await subscribe(`?zstdDictionary=${id}`,full,true)
      await subscribe('',null)
    }
    const start=performance.now()
    child.stdin.write(result.stdout)
    await Promise.race([firstBatch.promise,stopped])
    await Promise.all(Array.from({length:report.readers_per_group},()=>subscribe('?cursor=1',full)))
    for(let j=1;j<copies;j++) child.stdin.write(result.stdout)
    child.stdin.end()
    assert.equal((await done)[0],0,log)
    const elapsed=(last-start)/1000
    await Promise.all(sockets.map(async ws=>{
      if (ws.readyState===WebSocket.CLOSED) return
      const closed=once(ws,'close')
      ws.resume()
      await closed
    }))
    assert.equal(closes.length,sockets.length)
    for (const {code,n,expected} of closes) {
      if (expected===undefined) continue
      assert.equal(code,1000,log)
      assert.equal(n,expected,log)
    }
    assert.match(log,new RegExp(`events=${full.length} skipped=0 slow=${report.paused}\\b`))
    // Independently decompress each client's ordered stream outside timing.
    for (const frames of compressed) {
      const decoded=spawnSync('zstd',['-dc','-D',dictionary],{input:Buffer.concat(frames),maxBuffer:128<<20})
      assert(decoded.status===0 && decoded.stdout.equals(expectedBinary))
    }
    return {deliveries,bytes,seconds:elapsed,deliveries_s:Math.round(deliveries/elapsed),evicted:report.paused}
  } finally {
    for (const socket of sockets) socket.terminate()
    if (child.exitCode===null) child.kill()
    await done
    rmSync(dir,{recursive:true,force:true})
  }
}
for (let i=0;i<3;i++) report.runs.push(await trial())
console.log(JSON.stringify(report,null,2))
