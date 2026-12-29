// Linux. A single controlled relay plays the same signed frames to each
// production executable. Run from the project root, on a quiet host.
import { spawn, spawnSync, execFileSync } from 'node:child_process'
import { createServer } from 'node:http'
import { connect, createServer as portServer } from 'node:net'
import { once } from 'node:events'
import { isDeepStrictEqual } from 'node:util'
import { mkdtempSync, readFileSync, rmSync } from 'node:fs'
import { resolve } from 'node:path'
import { createHash } from 'node:crypto'
import { Worker } from 'node:worker_threads'
import { setTimeout as delay } from 'node:timers/promises'
import { decodeAll } from '@atproto/lex-cbor'
import { WebSocketServer } from 'ws'
import assert from 'node:assert/strict'
import { progress } from './progress.mjs'
import { readJournal } from './archive-check.mjs'
import { expectedEvents, expectedMessage } from '../oracle.mjs'

const [dir, names = 'bloodstream,jetstream,stream', clients = '1000', size = '1000', repeats = '3'] = process.argv.slice(2)
const n = Number(size)
const subscribers = Number(clients)
const perWorker = Number(process.env.CLIENTS_PER_WORKER ?? 125)
assert(Number.isSafeInteger(perWorker) && perWorker>0 && Math.ceil(subscribers/perWorker)<=64,
  'set CLIENTS_PER_WORKER for 1–64 load generator workers')
const rate = Number(process.env.COMMITS_PER_SECOND || 0)
const plcDelay = Number(process.env.PLC_DELAY_MS ?? 0)
assert(Number.isSafeInteger(plcDelay) && plcDelay>=0 && plcDelay<=500)
const filtered = process.env.MATCH_FILTER === '1'
const captured = process.env.CAPTURED === '1'
const lookupWorkers=Number(process.env.LOOKUP_WORKERS??0)
assert(Number.isSafeInteger(lookupWorkers) && lookupWorkers>=0 && lookupWorkers<=64)
const baselineWorkers=Number(process.env.BASELINE_LOOKUP_WORKERS??0)
assert(Number.isSafeInteger(baselineWorkers) && baselineWorkers>=0 && baselineWorkers<=64)
const diagnostics = process.env.LATENCY_DETAIL === '1'
const byteCheck = process.env.CHECK_BYTES === '1'
assert(Number.isSafeInteger(rate) && rate >= 0)
const order = names.split(',')
const modes = ['bloodstream','bloodstream-resume','bloodstream-baseline','bloodstream-no-archive','bloodstream-no-verify','jetstream','stream']
assert(order.every(name=>modes.includes(name)),`server list must be comma-delimited: ${modes.join(',')}`)
assert(!byteCheck || order.every(name=>name.startsWith('bloodstream')), 'CHECK_BYTES requires Bloodstream wire order and formatting')
assert(dir && Number.isInteger(subscribers) && subscribers > 0 && subscribers <= 4096 &&
  Number.isInteger(n) && n > 0 && n <= 10000 && Number.isInteger(+repeats) && +repeats > 0)
const input = readFileSync(resolve(dir, captured ? 'captured.frames' : 'signed.frames'))
const frames = []
let offset = 0
while (frames.length < n) {
  const end = offset + 4 + input.readUInt32BE(offset)
  assert(end <= input.length)
  frames.push(input.subarray(offset + 4, end))
  offset = end
}
const capture = input.subarray(0, offset)
const expected = spawnSync('target/sieve', ['events'], {input: capture, maxBuffer: 64 << 20})
assert.equal(expected.status, 0)
const keys = captured ? new Map() : null
// Before timing, independently decode the records and check the complete
// expected messages. Ordered-byte trials use these same serialized rows.
const oracle = captured ? expectedEvents(capture) : null
const cids = expected.stdout.toString().trim().split('\n').map((s,i) => {
  const message = JSON.parse(s)
  const p = message.payload
  if (captured) {
    const item = oracle.next()
    assert(!item.done && isDeepStrictEqual(message, expectedMessage(item.value,i+1)),
      `capture reference mismatch at event ${i+1}`)
    const key = JSON.stringify([p.did,p.rev,p.operation,p.collection,p.rkey])
    assert(!keys.has(key))
    keys.set(key,i)
  } else {
    assert.equal(p.operation,'create')
    assert.equal(p.rkey,`bs${String(i).padStart(8,'0')}`)
  }
  assert.equal(p.seq,i+1)
  return p.cid
})
if (oracle) assert(oracle.next().done, 'missing capture reference events')
// Optional client-cost experiment: keep validating every payload, but decode
// expected JSON just once before timing. Only Bloodstream preserves this order.
const reference = byteCheck ? new SharedArrayBuffer(expected.stdout.length) : null
if (reference) new Uint8Array(reference).set(expected.stdout)
const eventCount = cids.length
assert(eventCount>0 && eventCount*subscribers<=40960000)
const starts = [0]
const identities = new Set()
for (const [i, frame] of frames.entries()) {
  const [header, event] = decodeAll(frame)
  assert.equal(header.t,'#commit')
  // Keep revision-only commits in their original position. Such a frame
  // has no subscriber timestamp; both ends of the timed interval need one.
  assert(captured ? (event.ops.length>0 || (i>0 && i<n-1)) : event.ops.length===1)
  identities.add(event.repo)
  for (const [j,op] of event.ops.entries()) {
    const index = starts[i]+j
    if (captured) {
      assert(/^did:plc:[a-z2-7]{24}$/.test(event.repo))
      assert(keys.get(JSON.stringify([event.repo,event.rev,op.action,...op.path.split('/')]))===index)
    } else assert.equal(op.path, `app.bsky.feed.post/bs${String(i).padStart(8,'0')}`)
    assert(op.cid?.toString()===cids[index])
  }
  starts.push(starts[i]+event.ops.length)
}
assert.equal(starts.at(-1),eventCount)
const ticks = Number(execFileSync('getconf', ['CLK_TCK']))
const cores = process.env.SERVER_CPUS || '8,10,12,14'
const trialLimit = 45000 + (rate ? Math.ceil(1000*n/rate) : 0)
const path = '/xrpc/network.bsky.jetstream.subscribeEvents'
const report = {clients: subscribers, commits: n, events:eventCount, identities:identities.size,
  server_cpus: cores, tick_hz: ticks, node: process.version,
  client_workers:Math.ceil(subscribers/perWorker), clients_per_worker:perWorker,
  input_sha256: createHash('sha256').update(capture).digest('hex'), runs: []}
if (rate) report.target_commits_s = rate
if (plcDelay) report.plc_delay_ms = plcDelay
if (filtered) report.filter = captured ? 'kinds=commit' : 'collections=app.bsky.feed.post&kinds=commit'
if (captured) report.source = 'captured'
if (lookupWorkers) report.bloodstream_lookup_workers=lookupWorkers
if (byteCheck) report.client_validation = 'ordered-bytes'
const current = process.env.BLOODSTREAM_BIN || 'target/bloodstream'
const baseline = process.env.BLOODSTREAM_BASELINE
const digest = path => createHash('sha256').update(readFileSync(path)).digest('hex')
if (names.includes('bloodstream')) report.bloodstream_sha256 = digest(current)
if (names.includes('bloodstream-baseline')) {
  assert(baseline, 'set BLOODSTREAM_BASELINE to a previous executable')
  report.baseline_sha256 = digest(baseline)
  if (baselineWorkers) report.baseline_lookup_workers=baselineWorkers
}
function sample(pids, includeIO=false) {
  let rss = 0, cpu = 0
  const perProcess = []
  for (const pid of pids) {
    const raw = readFileSync(`/proc/${pid}/stat`, 'utf8')
    const stat = raw.slice(raw.lastIndexOf(')')+2).split(' ')
    const user = Number(stat[11]), system = Number(stat[12])
    assert(Number.isSafeInteger(user) && Number.isSafeInteger(system))
    cpu += user + system
    const counters={user,system}
    if(includeIO) {
      const io=readFileSync(`/proc/${pid}/io`,'utf8')
      counters.reads=Number(io.match(/^syscr:\s+(\d+)/m)[1])
      counters.writes=Number(io.match(/^syscw:\s+(\d+)/m)[1])
    }
    perProcess.push(counters)
    rss += Number(readFileSync(`/proc/${pid}/status`, 'utf8').match(/VmRSS:\s+(\d+)/)[1])
  }
  return {rss, cpu, perProcess}
}

// Compute after the last delivery. Keep the difference between upstream
// delay and the time to reach all subscribers visible for each event.
function detail(latency, before, after, requests, sent) {
  const ms = x => +x.toFixed(3)
  const events = Array.from({length:eventCount},(_,i)=>{
    const row = Float64Array.from({length:subscribers},(_,s)=>latency[s*eventCount+i]).sort()
    return {index:i, first:ms(row[0]), middle:ms(row[Math.floor(subscribers/2)]),
      last:ms(row.at(-1)), spread:ms(row.at(-1)-row[0])}
  })
  function summary(rows) {
    return Object.fromEntries(['first','middle','last','spread'].map(k=>{
      const a = rows.map(r=>r[k]).sort((a,b)=>a-b)
      return [k,[.5,.95,.99,1].map(q=>a[Math.floor((a.length-1)*q)])]
    }))
  }
  return {lookup_ms:requests.map(({start,end})=>[ms((start-sent[0])/1e6),end?ms((end-sent[0])/1e6):null]),
    process_cpu:after.perProcess.map(({user,system},i)=>({
    user_s:(user-before.perProcess[i].user)/ticks, system_s:(system-before.perProcess[i].system)/ticks})),
    // Linux syscr/syscw count reads/writes, including pipe and file I/O.
    // They exclude socket send(2) calls, so don't label these deliveries.
    process_io:after.perProcess.map(({reads,writes},i)=>({
      reads:reads-before.perProcess[i].reads,writes:writes-before.perProcess[i].writes})),
    event_summary_ms:summary(events), first_64_ms:summary(events.slice(0,64)),
    after_64_ms:eventCount>64?summary(events.slice(64)):null,
    latest_first_ms:events.toSorted((a,b)=>b.first-a.first).slice(0,5),
    latest_last_ms:events.toSorted((a,b)=>b.last-a.last).slice(0,5)}
}

// An upstream connection can arrive before the subscriber listener binds.
// Probe only during setup; never retry a benchmark subscriber or delivery.
async function waitForListener(addr) {
  const [host, port] = addr.split(':')
  for (let i = 0; i < 250; i++) {
    const probe = connect({host, port:Number(port)})
    try {
      await once(probe,'connect')
      return
    } catch (err) {
      if (err.code !== 'ECONNREFUSED') throw err
    } finally { probe.destroy() }
    await delay(20)
  }
  throw Error('subscriber listener did not start')
}
async function trial(name) {
  const tmp = mkdtempSync(resolve(dir, 'trial-'))
  const requests=[]
  let lookups = 0, pending=0, peakPending=0
  const fixture = createServer((req, res) => {
    const route = new URL(req.url, 'http://localhost').pathname
    res.setHeader('content-type', 'application/json')
    if (route.endsWith('listHosts')) return res.end('{"hosts":[]}')
    if (route.endsWith('listRepos')) return res.end('{"repos":[]}')
    if (/^\/did:plc:[a-z2-7]{24}$/.test(route)) {
      lookups++
      if (diagnostics) {
        const timing={start:Number(process.hrtime.bigint())}
        requests.push(timing)
        res.once('finish',()=>timing.end=Number(process.hrtime.bigint()))
      }
      peakPending=Math.max(peakPending,++pending)
      res.once('close',()=>pending--)
      const doc = readFileSync(resolve(dir, route.slice(1)))
      if (plcDelay) return setTimeout(()=>res.end(doc),plcDelay)
      return res.end(doc)
    }
    res.writeHead(404).end('{}')
  })
  const ws = new WebSocketServer({server: fixture, perMessageDeflate: false})
  const tmpSock = portServer()
  tmpSock.listen(0, '127.0.0.1')
  await once(tmpSock, 'listening')
  const addr = '127.0.0.1:' + tmpSock.address().port
  tmpSock.close()
  fixture.listen(0, '127.0.0.1')
  await once(fixture, 'listening')
  const port = String(fixture.address().port)
  const base = `http://127.0.0.1:${port}`
  const upstream = once(ws, 'connection')
  const blood = name.startsWith('bloodstream')
  const journal = name==='bloodstream-resume'
  const args = blood ? [name === 'bloodstream-baseline' ? baseline : current, 'serve', '--local', port,
    ...(lookupWorkers && (name==='bloodstream' || journal) ? ['--lookup-workers',String(lookupWorkers)] : []),
    ...(journal ? ['--init-resume'] : []),
    ...(baselineWorkers && name==='bloodstream-baseline' ? ['--lookup-workers',String(baselineWorkers)] : []),
    ...(name === 'bloodstream-no-verify' ? [] : ['--verify']), '--port', addr.split(':')[1],
    ...(name === 'bloodstream-no-archive' ? [] : ['--archive', tmp+'/history.bstream'])] :
    name === 'jetstream' ? ['comparison/.cache/jetstream', 'serve', '--addr='+addr, '--data-dir='+tmp,
    '--relay-url='+base, '--plc-url='+base, '--failed-repo-retry-interval=0s'] :
    [process.env.STREAM_BIN || 'comparison/.cache/stream/zig-out/bin/stream', '--addr='+addr, '--data-dir='+tmp,
      '--upstream=ws://127.0.0.1:'+port, '--plc='+base, '--relay-http='+base, '--retry-interval=0']
  const proc = spawn('taskset', ['-c', cores, ...args], {detached: true, env: {PATH: process.env.PATH,
    HOME: tmp, GOMAXPROCS:'4', RELAY: port, DATA: tmp, PORT:addr.split(':')[1]}})
  let log = '', timer, meter
  const workers = []
  const output = data => { log = (log + data.toString()).slice(-5000) }
  proc.stderr.on('data', output)
  proc.stdout.on('data', output)
  const exited = once(proc, 'exit')
  const failure = Promise.withResolvers()
  exited.then(([code]) => failure.reject(Error(`${name} exited ${code}`)))
  timer = setTimeout(() => failure.reject(Error(`${name}: deadline`)), trialLimit)
  async function measure() {
    // Go closes its bootstrap subscription when the empty backfill drains.
    let [socket] = await upstream
    if (name === 'jetstream') [socket] = await once(ws, 'connection')
    socket.on('close', () => failure.reject(Error('relay disconnected')))
    await waitForListener(addr)
    const sent = new Float64Array(new SharedArrayBuffer(eventCount*8))
    const latency = new Float64Array(new SharedArrayBuffer(eventCount*subscribers*8))
    const ready = [], done = []
    for (let i = 0; i < subscribers; i += perWorker) {
      const count = Math.min(subscribers - i, perWorker)
      const worker = new Worker(new URL('./load-client.mjs', import.meta.url), {workerData: {
        url: 'ws://'+addr+path+(filtered ? '?'+report.filter : ''), count, sent, cids, keys, reference,
        latency: latency.subarray(i*eventCount,(i+count)*eventCount)}})
      workers.push(worker)
      const ok = Promise.withResolvers(), result = Promise.withResolvers()
      worker.on('error', failure.reject)
      worker.on('message', msg => msg === 'ready' ? ok.resolve() : result.resolve(msg))
      ready.push(ok.promise)
      done.push(result.promise)
    }
    await Promise.all(ready)
    const pids = [proc.pid]
    if (blood) {
      const children = readFileSync(`/proc/${proc.pid}/task/${proc.pid}/children`, 'utf8').trim()
      assert.match(children, /^\d+$/)
      pids.push(Number(children))
    }
    const before = sample(pids,diagnostics)
    let peak = before.rss
    meter = setInterval(() => {
      try { peak = Math.max(peak, sample(pids).rss) } catch (e) { failure.reject(e) }
    }, 10)
    for (const [i, frame] of frames.entries()) {
      if (rate && i) {
        const remaining = (sent[0] + i*1e9/rate - Number(process.hrtime.bigint()))/1e6
        if (remaining > 0) await delay(remaining)
        if (socket.readyState !== socket.OPEN) throw Error('relay disconnected during paced run')
      }
      sent.fill(Number(process.hrtime.bigint()),starts[i],starts[i+1])
      socket.send(frame)
    }
    const results = await Promise.all(done)
    const after = sample(pids,diagnostics)
    clearInterval(meter)
    const elapsed = (Math.max(...results.map(r=>r.last)) - sent[0])/1e9
    if (journal) {
      // Post-timing: independently verify every transaction and row.
      const log=readJournal(tmp+'/history.bstream',`ws://127.0.0.1:${port}/xrpc/com.atproto.sync.subscribeRepos`)
      assert.equal(log.length,n)
      const lines=expected.stdout.toString().trimEnd().split('\n')
      for (const [i,tx] of log.entries()) {
        const [,b]=decodeAll(frames[i])
        assert.equal(tx.position,b.seq)
        assert(tx.commit.equals(b.commit.bytes))
        assert.equal(tx.events.length,b.ops.length)
        for (const [j,{row}] of tx.events.entries()) assert(row.equals(Buffer.from(lines[starts[i]+j])))
      }
    }
    const trace = diagnostics ? detail(latency,before,after,requests,sent) : undefined
    const delivery = progress(latency,sent)
    latency.sort()
    assert(latency[0] > 0 && Number.isFinite(latency.at(-1)))
    const quantile = q => +latency[Math.floor((latency.length-1)*q)].toFixed(3)
    const cpuSeconds = (after.cpu-before.cpu)/ticks
    return {name, trace, ...delivery, plc_lookups:lookups, peak_plc_requests:peakPending,
      deliveries: latency.length, bytes: results.reduce((a,r)=>a+r.bytes,0), seconds: elapsed,
      send_seconds:(sent.at(-1)-sent[0])/1e9,
      deliveries_s: Math.round(latency.length/elapsed), cpu_seconds:cpuSeconds, avg_cores:+(cpuSeconds/elapsed).toFixed(2),
      initial_rss_kib:before.rss, peak_rss_kib:Math.max(peak,after.rss), p50_ms:quantile(.5), p95_ms:quantile(.95), p99_ms:quantile(.99)}
  }
  try {
    return await Promise.race([measure(), failure.promise])
  } catch (e) {
    if (!captured) console.error(log)
    throw e
  } finally {
    clearTimeout(timer)
    clearInterval(meter)
    if (proc.exitCode === null && !proc.signalCode) process.kill(-proc.pid, 'SIGTERM')
    ws.clients.forEach(s => s.terminate())
    ws.close()
    fixture.closeAllConnections()
    fixture.close()
    await Promise.all(workers.map(w => w.terminate()))
    const kill = setTimeout(() => { if (proc.exitCode === null && !proc.signalCode) process.kill(-proc.pid, 'SIGKILL') }, 4000)
    await exited
    clearTimeout(kill)
    rmSync(tmp, {recursive:true,force:true})
  }
}
for (let i = 0; i < Number(repeats); i++) {
  for (const name of order) {
    const r = await trial(name)
    report.runs.push(r)
    console.error(name, r.deliveries_s, 'deliveries/s')
  }
  order.push(order.shift())
}
console.log(JSON.stringify(report, null, 2))
