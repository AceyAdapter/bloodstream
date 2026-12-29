// Run from the repository root, with the load generator pinned separately
// from SERVER_CPUS. Inputs are private; reports contain only aggregate data.
import {spawnSync} from 'node:child_process'
import {createHash} from 'node:crypto'
import {mkdirSync,readFileSync,writeFileSync,existsSync} from 'node:fs'
import {join,resolve} from 'node:path'
import assert from 'node:assert/strict'
import {decodeAll} from '@atproto/lex-cbor'

const [source,holdout,output,rounds='3',mode]=process.argv.slice(2)
assert(source && holdout && output && (mode===undefined || mode==='--matched') && process.argv.length<=7,
  'usage: node server/real-suite.mjs PRIMARY HOLDOUT NEW_REPORT_DIR [3|12] [--matched]')
assert(['3','12'].includes(rounds),'choose 3 or 12 rotations per server')
const rotations=Number(rounds)
const digest=path=>createHash('sha256').update(readFileSync(path)).digest('hex')
const current=process.env.BLOODSTREAM_BIN || 'target/bloodstream'
const binaries=()=>({bloodstream:digest(current),jetstream:digest('comparison/.cache/jetstream'),
  stream:digest(process.env.STREAM_BIN || 'comparison/.cache/stream/zig-out/bin/stream')})
const hashes=binaries()
const samples=[source,holdout].map(dir=>{
  const file=join(dir,'captured.frames')
  const frames=readFileSync(file)
  const ids=new Set()
  let at=0, last, events=0
  for (let i=0;i<256;i++) {
    const end=at+4+frames.readUInt32BE(at)
    const [header,body]=decodeAll(frames.subarray(at+4,end))
    assert(header.t==='#commit' && /^did:plc:[a-z2-7]{24}$/.test(body.repo))
    assert(last===undefined || body.seq===last+1,'requires a consecutive relay window')
    assert(body.ops.length)
    ids.add(body.repo)
    last=body.seq
    events+=body.ops.length
    at=end
  }
  assert.equal(at,frames.length)
  for (const id of ids) assert(existsSync(join(dir,id)))
  return {dir:resolve(dir),sha:digest(file),ids,events,first:last-255,last}
})
assert(samples[0].last<samples[1].first || samples[1].last<samples[0].first,'windows overlap')
mkdirSync(output,{mode:0o700})
// Keep these workloads fixed across optimizations. Each fresh server starts
// cold. Cache restart tests run separately in restart.mjs.
const scenarios=[]
for (const window of [0,1]) for (const delay of [0,10]) for (const clients of [64,1000])
  scenarios.push({window,clients,delay})
// The matched comparison repeats the four delayed bursts from both windows.
// Keep the same client validation and CPU affinity as the main suite.
const matched=mode==='--matched'
const paired=scenarios.filter(s=>s.delay===10)
for (const clients of [1,8,16,128,256,512]) scenarios.push({window:0,clients,delay:10})
for (const clients of [64,1000]) {
  scenarios.push({window:0,clients,delay:50})
  scenarios.push({window:0,clients,delay:10,rate:300})
  scenarios.push({window:0,clients,delay:10,filtered:true})
}
let failures=0
for (const {window,clients,delay,rate=0,filtered=false} of matched?paired:scenarios) {
  const {dir,sha,ids,events,first,last}=samples[window]
  const label=`${window?'holdout':'primary'}-${clients}-${delay}${filtered?'-filter':rate?'-paced':''}`
  console.error(label)
  const env={...process.env, CAPTURED:'1',PLC_DELAY_MS:String(delay),COMMITS_PER_SECOND:String(rate),
    MATCH_FILTER:filtered?'1':'0',CLIENTS_PER_WORKER:'125',CHECK_BYTES:'0',LATENCY_DETAIL:'0'}
  if (matched) env.LOOKUP_WORKERS='32'
  const run=spawnSync(process.execPath,['server/load.mjs',dir,'bloodstream,jetstream,stream',String(clients),'256',rounds],
    {env,encoding:'utf8',stdio:['ignore','pipe','inherit'],timeout:60000*rotations})
  if(run.status!==0) {
    console.error(`FAILED: ${label}`)
    failures++
    continue
  }
  const report=JSON.parse(run.stdout)
  assert.equal(report.input_sha256,sha)
  assert.equal(report.events,events)
  assert.equal(report.identities,ids.size)
  assert.equal(report.bloodstream_sha256,hashes.bloodstream)
  assert.equal(report.runs.length,3*rotations)
  for (const r of report.runs) {
    assert.equal(r.deliveries,clients*events)
    assert(r.plc_lookups>=ids.size,'unexpectedly few key requests')
  }
  const file=matched?`sweep-matched-${label}.json`:`traffic-${label}.json`
  writeFileSync(join(output,file),JSON.stringify({...report,first,last,hashes,rotations},null,2)+'\n',{flag:'wx'})
}
assert.deepEqual(binaries(),hashes,'one or more executables changed during the suite')
assert.equal(failures,0,'incomplete suite; retain and investigate any failed trials')
