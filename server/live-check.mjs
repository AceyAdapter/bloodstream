// Short live smoke test. Compare every subscriber's ordered bytes with the
// synced archive, including anything committed before that socket connected.
import {Worker,workerData,parentPort} from 'node:worker_threads'
import {spawn} from 'node:child_process'
import {once} from 'node:events'
import {createHash} from 'node:crypto'
import {mkdtempSync,readFileSync,rmSync} from 'node:fs'
import {join} from 'node:path'
import assert from 'node:assert/strict'
import WebSocket from 'ws'
import {archiveRows} from './archive-check.mjs'

const hash = () => createHash('sha256')
async function client(url) {
  const ws = new WebSocket(url+'?cursor=1',{perMessageDeflate:false,handshakeTimeout:8000})
  const digest = hash()
  let n = 0
  ws.on('message',(data,binary)=>{
    assert(!binary)
    digest.update(data).update('\n')
    n++
  })
  const [code] = await once(ws,'close')
  assert.equal(code,1000)
  return {n,sha:digest.digest('hex')}
}
function archive(file) {
  const digest = hash()
  let n = 0
  for (const {row} of archiveRows(file)) {
    n++
    digest.update(row).update('\n')
  }
  return {n,sha:digest.digest('hex')}
}
async function run() {
  const [dir,clients,frames,mode='plain'] = process.argv.slice(2)
  assert(dir && /^\d+$/.test(clients) && +clients>0 && +clients<=4096)
  assert(/^\d+$/.test(frames) && +frames>0 && +frames<=10000)
  assert(mode==='plain' || mode==='verify')
  const temp=mkdtempSync(join(dir,'live-'))
  const file=join(temp,'archive')
  const workers=[]
  const start=performance.now()
  const bin=process.env.BLOODSTREAM_BIN || 'target/bloodstream'
  const proc=spawn('taskset',['-c',process.env.SERVER_CPUS || '8,10,12,14',bin,'serve',
    '--archive',file,'--count',frames,'--port','0','--reconnect',...(mode==='verify'?['--verify']:[])],{timeout:90000})
  const done=once(proc,'close')
  let log=''
  const ready=Promise.withResolvers()
  proc.stderr.setEncoding('utf8').on('data',part=>{
    log+=part
    if (log.includes('\n')) ready.resolve(log.split('\n')[0])
  })
  try {
    const url=await Promise.race([ready.promise,done.then(()=>{throw Error('no listener')})])
    assert.match(url,/^ws:\/\/127\.0\.0\.1:\d+\//)
    for(let i=0;i<+clients;i+=125) workers.push(new Worker(new URL(import.meta.url),
      {workerData:{url,count:Math.min(125,+clients-i)}}))
    const rows=(await Promise.all(workers.map(w=>once(w,'message')))).flat(2)
    const elapsed=(performance.now()-start)/1000
    assert.equal((await done)[0],0,log)
    const expected=archive(file)
    assert(expected.n>0 && rows.length===+clients)
    assert.match(log,new RegExp(`events=${expected.n} skipped=0 slow=0\\b`))
    assert(rows.every(r=>r.n===expected.n && r.sha===expected.sha))
    console.log(JSON.stringify({started_utc:new Date(performance.timeOrigin+start).toISOString(),
      bloodstream_sha256:hash().update(readFileSync(bin)).digest('hex'),
      reconnect_attempts:(log.match(/bloodstream: reconnect /g)??[]).length,
      clients:+clients,requested_frames:+frames,verified:mode==='verify',events:expected.n,
      deliveries:expected.n*rows.length,wall_s:elapsed,all_match_archive:true},null,2))
  } finally {
    if (proc.exitCode===null) proc.kill()
    await Promise.all(workers.map(w=>w.terminate()))
    await done
    rmSync(temp,{recursive:true,force:true})
  }
}
if (workerData) parentPort.postMessage(await Promise.all(Array.from({length:workerData.count},()=>client(workerData.url))))
else await run()
