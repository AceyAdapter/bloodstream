// Linux fanout only: measure the event-loop thread, then exercise every
// socket. Voluntary context switches are a proxy for returning to poll.
import assert from 'node:assert/strict'
import {execFileSync,spawn} from 'node:child_process'
import {createHash} from 'node:crypto'
import {once} from 'node:events'
import {readFileSync} from 'node:fs'
import {setTimeout as delay} from 'node:timers/promises'
import WebSocket from 'ws'

const current=process.env.BLOODSTREAM_BIN || 'target/bloodstream'
const baseline=process.env.BLOODSTREAM_BASELINE
const clients=Number(process.argv[2]??1000)
const duration=3000
const cpus=process.env.SERVER_CPUS || '8,10,12,14'
const hash=path=>createHash('sha256').update(readFileSync(path)).digest('hex')
assert(Number.isSafeInteger(clients) && clients>0 && clients<=4096)
const report={clients,duration_ms:duration,server_cpus:cpus,tick_hz:Number(execFileSync('getconf',['CLK_TCK'])),
  bloodstream_sha256:hash(current),baseline_sha256:baseline && hash(baseline),runs:[]}

function sample(pid) {
  const status=readFileSync(`/proc/${pid}/status`,'utf8')
  const raw=readFileSync(`/proc/${pid}/stat`,'utf8')
  const fields=raw.slice(raw.lastIndexOf(')')+2).split(' ')
  const switches=Number(status.match(/^voluntary_ctxt_switches:\s+(\d+)/m)?.[1])
  const rss=Number(status.match(/^VmRSS:\s+(\d+)/m)?.[1])
  const ticks=Number(fields[11])+Number(fields[12])
  assert(Number.isSafeInteger(switches) && rss>0 && Number.isSafeInteger(ticks))
  return {switches,rss,ticks}
}

async function trial(bin) {
  const proc=spawn('taskset',['-c',cpus,bin,'fanout','--port','0'],{timeout:20000})
  const done=once(proc,'close')
  const sockets=[]
  let log=''
  proc.stderr.setEncoding('utf8').on('data',s=>{log+=s})
  try {
    while (!log.includes('\n')) await Promise.race([once(proc.stderr,'data'),done.then(()=>{throw Error(log)})])
    const url=log.split('\n')[0]
    assert.match(url,/^ws:\/\/127\.0\.0\.1:\d+\/subscribe$/)
    for(let i=0;i<clients;i+=32) {
      const ready=[]
      for(let j=i;j<Math.min(i+32,clients);j++) {
        const ws=new WebSocket(url,{perMessageDeflate:false})
        sockets.push(ws)
        ready.push(once(ws,'open'))
      }
      await Promise.all(ready)
    }
    const before=sample(proc.pid)
    const start=performance.now()
    await delay(duration)
    const elapsed=performance.now()-start
    const after=sample(proc.pid)
    const data='{"kind":"identity","did":"did:plc:fixture"}'
    const delivered=Promise.all(sockets.map(async ws=>{
      const [message,binary]=await once(ws,'message')
      assert(!binary && message.toString()===data)
    }))
    const closed=Promise.all(sockets.map(ws=>once(ws,'close')))
    proc.stdin.write(data+'\n')
    await delivered
    proc.stdin.end()
    assert((await closed).every(([code])=>code===1000))
    assert.deepEqual(await done,[0,null],log)
    assert.match(log,/events=1 skipped=0 slow=0/)
    return {name:bin===baseline?'baseline':'bloodstream',elapsed_ms:+elapsed.toFixed(3),
      voluntary_switches:after.switches-before.switches,cpu_ticks:after.ticks-before.ticks,
      initial_rss_kib:before.rss,final_rss_kib:after.rss,deliveries:sockets.length}
  } finally {
    for (const ws of sockets) ws.terminate()
    if (proc.exitCode===null) proc.kill()
    await done
  }
}
const order=baseline?[baseline,current]:[current]
for(let i=0;i<3;i++) {
  for (const bin of order) report.runs.push(await trial(bin))
  order.reverse()
}
console.log(JSON.stringify(report,null,2))
