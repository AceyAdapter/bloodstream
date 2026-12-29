// Validate the entire real-traffic comparison and render the same metrics
// for every row. A missing run must not silently disappear from the score.
import assert from 'node:assert/strict'
import {readFileSync,readdirSync} from 'node:fs'
import {basename,join} from 'node:path'
import {median,checkTiming,checkProgress} from './metrics.mjs'
const dir=process.argv[2] ?? 'benchmarks'
const format=process.argv[3]
assert([undefined,'--headline','--archive'].includes(format),'usage: real-report.mjs [DIRECTORY|ARCHIVE.json] [--headline|--archive]')
// A saved suite keeps its original report filenames as object keys.
const archive=dir.endsWith('.json') ? JSON.parse(readFileSync(dir)) : null
const reports=archive ?? Object.fromEntries(readdirSync(dir).filter(s=>/^traffic-.*\.json$/.test(s))
  .sort().map(file=>[file,JSON.parse(readFileSync(join(dir,file)))]))
const names=['bloodstream','jetstream','stream']
const fields=['deliveries_s','cpu_seconds','peak_rss_kib','p99_ms']
const milestones=['first_delivery_ms','all_started_ms','longest_gap_ms']
const expected=new Set()
for (const window of ['primary','holdout']) for (const lag of [0,10]) for (const n of [64,1000])
  expected.add(`${window}-${n}-${lag}`)
for (const n of [1,8,16,128,256,512]) expected.add(`primary-${n}-10`)
for (const n of [64,1000]) for (const condition of ['50','10-paced','10-filter']) expected.add(`primary-${n}-${condition}`)
const inputs = new Map()
const payloadBytes = new Map()
let build, hasProgress, rotations, deliveries=0, trials=0
const rows=[]
for (const [file,r] of Object.entries(reports)) {
  const window=file.startsWith('traffic-primary-')?'primary':'holdout'
  const lag=r.plc_delay_ms??0
  const label=`${window}-${r.clients}-${lag}${r.filter?'-filter':r.target_commits_s?'-paced':''}`
  assert.equal(file,`traffic-${label}.json`)
  assert(expected.delete(label),label)
  assert.equal(r.source,'captured')
  assert.equal(r.commits,256)
  assert(Number.isSafeInteger(r.clients) && r.clients>0)
  assert(Number.isSafeInteger(lag) && lag>=0 && (!('plc_delay_ms' in r) || r.plc_delay_ms===lag))
  if ('bloodstream_lookup_workers' in r) {
    assert(Number.isSafeInteger(r.bloodstream_lookup_workers) && r.bloodstream_lookup_workers>=1 && r.bloodstream_lookup_workers<=64)
  }
  assert.match(r.input_sha256,/^[a-f0-9]{64}$/)
  assert(Number.isSafeInteger(r.events) && r.events>=r.commits)
  assert(Number.isSafeInteger(r.identities) && r.identities>0 && r.identities<=r.commits)
  assert(Number.isSafeInteger(r.first) && r.first>0 && Number.isSafeInteger(r.last))
  assert.equal(r.last-r.first+1,r.commits)
  assert.equal(r.client_workers,Math.ceil(r.clients/125))
  assert.equal(r.clients_per_worker,125)
  assert(!r.client_validation)
  if (r.filter) assert.equal(r.filter,'kinds=commit')
  if (r.target_commits_s) assert.equal(r.target_commits_s,300)
  assert(!(r.filter && r.target_commits_s))
  // Reports created before the optional longer run always used three rotations.
  const rounds='rotations' in r?r.rotations:3
  assert([3,12].includes(rounds))
  rotations ??= rounds
  assert.equal(rounds,rotations)
  assert.equal(r.runs.length,rotations*names.length)
  assert(Number.isSafeInteger(r.tick_hz) && r.tick_hz>0 && r.node && r.server_cpus)
  const setup=[r.hashes,r.tick_hz,r.node,r.server_cpus,r.bloodstream_lookup_workers]
  build??=setup
  assert.deepEqual(setup,build)
  for (const name of names) assert.match(r.hashes[name],/^[a-f0-9]{64}$/)
  assert.equal(r.hashes.bloodstream,r.bloodstream_sha256)
  const input=[r.first,r.last,r.input_sha256,r.identities,r.events]
  if(!inputs.has(window)) inputs.set(window,input)
  assert.deepEqual(input,inputs.get(window))
  for (const [i,t] of r.runs.entries()) {
    assert.equal(t.name,names[(i+Math.floor(i/3))%3])
    assert.equal(t.deliveries,r.clients*r.events)
    checkTiming(t)
    // Each subscriber gets every operation, including in the filter test.
    // Servers differ in JSON metadata, so compare within a server and input.
    const key=`${window}/${t.name}`
    assert.equal(t.bytes%r.clients,0)
    if (!payloadBytes.has(key)) payloadBytes.set(key,t.bytes/r.clients)
    assert.equal(t.bytes/r.clients,payloadBytes.get(key),`${file}: inconsistent ${t.name} payload size`)
    assert(Number.isSafeInteger(t.plc_lookups) && Number.isSafeInteger(t.peak_plc_requests))
    assert(t.plc_lookups>=r.identities && t.peak_plc_requests>0 && t.peak_plc_requests<=t.plc_lookups)
    if (t.name==='bloodstream') assert(t.peak_plc_requests<=(r.bloodstream_lookup_workers || 32))
    assert(Number.isFinite(t.send_seconds) && t.seconds>=t.send_seconds && t.send_seconds>=0)
    hasProgress ??= 'first_delivery_ms' in t
    for(const key of milestones) assert.equal(key in t,hasProgress,`${file}: incomplete delivery timing`)
    if(hasProgress) checkProgress(t,r.events)
    deliveries+=t.deliveries
    trials++
  }
  const measures=hasProgress ? [...fields,...milestones] : fields
  const scores=Object.fromEntries(measures.map(f=>[f,names.map(n=>median(r.runs.filter(t=>t.name===n).map(t=>t[f])))]))
  rows.push({file,window,lag,n:r.clients,kind:r.filter?'filtered':r.target_commits_s?'300/s':'burst',scores})
}
assert.equal(expected.size,0,`missing: ${[...expected].join(', ')}`)
const [a,b]=[...inputs.values()]
assert(a[1]<b[0] || b[1]<a[0])
assert.notEqual(a[2],b[2])
const ranked=rows.toSorted((a,b)=>b.window.localeCompare(a.window) || a.kind.localeCompare(b.kind) || a.lag-b.lag || a.n-b.n)
const led=(scores,i)=>i===0 ? scores[fields[i]][0]>Math.max(...scores[fields[i]].slice(1)) :
  scores[fields[i]][0]<Math.min(...scores[fields[i]].slice(1))
const wins=fields.map((_,i)=>ranked.filter(({scores})=>led(scores,i)).length)
// Each rotation contains one run per server. Winning the medians need
// not mean winning each rotation or even the same rotations on all metrics.
function comparisons({file}) {
  const runs=reports[file].runs
  const counts=fields.map(()=>0)
  let all=0
  for (let start=0;start<runs.length;start+=3) {
    const group=runs.slice(start,start+3)
    const scores=Object.fromEntries(fields.map(key=>[key,names.map(name=>group.find(t=>t.name===name)[key])]))
    const leads=fields.map((_,i)=>led(scores,i))
    for (const i of fields.keys()) if (leads[i]) counts[i]++
    if (leads.every(Boolean)) all++
  }
  return {counts,all}
}
const variation=ranked.map(row=>({...row,...comparisons(row)}))
const large=variation.filter(row=>row.n===1000)
const tally=rows=>`${rows.reduce((sum,row)=>sum+row.all,0)} of ${rotations*rows.length}`
const detail=`Bloodstream led on all four metrics together in ${tally(variation)} rotations, including ${tally(large)} at 1,000 subscribers.`
// An even-sized sample can have a median halfway between two CPU ticks.
const cpuDigits=rotations===12?3:2
const formatted=(scores,i)=>scores[fields[i]].map(v=>i===0?v.toLocaleString('en-US'):(v/(i===2?1024:1)).toFixed(i===1?cpuDigits:1))
if (format==='--archive') {
  console.log(JSON.stringify(reports,null,2))
} else if (format==='--headline') {
  const select=label=>rows.find(r=>r.file===`traffic-${label}.json`).scores
  const burst=select('primary-1000-10')
  const paced=select('primary-1000-10-paced')
  const lines=[
    ['Burst deliveries/s',burst,0,''],['Burst CPU seconds',burst,1,''],
    ['Burst peak RSS',burst,2,' MiB'],['Burst p99 latency',burst,3,' ms'],
    ['Paced p99 latency',paced,3,' ms'],['Holdout burst deliveries/s',select('holdout-1000-10'),0,'']
  ]
  console.log('| Metric | Bloodstream (Blood) | [Jetstream v0.4.9 (Go)](https://github.com/bluesky-social/jetstream/tree/v0.4.9) | [Stream (Zig)](https://tangled.org/zat.dev/stream) |')
  console.log('| --- | ---: | ---: | ---: |')
  for(const [label,scores,i,unit] of lines) {
    const values=formatted(scores,i).map(v=>v+unit)
    if (led(scores,i)) values[0]=`**${values[0]}**`
    console.log(`| ${label} | ${values.join(' | ')} |`)
  }
  const report=rotations===3?'RESULTS':'REPLICATION'
  const scope=rotations===12?'12-rotation repeat':'original three-rotation run'
  const comparison=wins.every(n=>n===rows.length)
    ? `Bloodstream led on all four medians in all ${rows.length} conditions.`
    : `Bloodstream led ${wins[0]} of ${rows.length} conditions on median throughput, ${wins[1]} on CPU time, ${wins[2]} on peak RSS and ${wins[3]} on p99 latency.`
  console.log(`\nIn the [${scope}](benchmarks/${report}.md), ${comparison} All ${deliveries.toLocaleString('en-US')} expected deliveries passed validation.`)
  if (rotations===12) console.log(`\n${detail}`)
} else {
  const count=rotations===3?'three':'12'
  console.log(`# Verified replay of captured Bluesky commits${rotations===12?' — repeat study':''}\n`)
  console.log(`${trials} trials; ${deliveries.toLocaleString('en-US')} checked deliveries. Medians of ${count} rotations per server.`)
  const related=rotations===3 && !archive?' · [12-rotation repeat](REPLICATION.md)':''
  console.log(`\n[Method and reproduction](TRAFFIC.md) · [Runner](../server/real-suite.mjs) · [Validation](../server/real-report.mjs)${related}\n`)
  const source=archive?`The [raw archive](${basename(dir)}) includes all ${rotations*3} runs per condition.`:`Click a sample for all ${rotations===3?'nine':rotations*3} trials.`
  console.log(`Cold caches, local relay and PLC fixtures, Bloodstream lookup limit ${build[4]||32}. ${source} Burst latency includes time in the queue. At 300 commits/s, throughput is capped by the sender. Small differences can fall within run-to-run noise.`)
  if (rotations===12) {
    console.log('\n## Variation between rotations\n')
    console.log(`Each rotation runs Bloodstream, Go and Zig once. Counts below show how often Bloodstream strictly led both peers in the same rotation, out of 12. Ties do not count. The tables below this one compare medians, averaging the two middle values for each metric. CPU time is sampled at ${build[1]} Hz. The [original three-rotation suite](RESULTS.md) is separate.\n`)
    console.log(`${detail}\n`)
    console.log('| Sample | Clients | Workload | Added PLC delay | Deliveries/s | CPU | RSS | p99 | All four |')
    console.log('| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |')
    for (const {window,n,kind,lag,counts,all} of variation) {
      console.log(`| ${window} | ${n} | ${kind} | ${lag} ms | ${counts.join(' | ')} | ${all} |`)
    }
  }
  for (const i of fields.keys()) {
    console.log(`\n## ${['Deliveries/s','CPU seconds','Peak RSS (MiB)','p99 latency (ms)'][i]} — Bloodstream led ${wins[i]}/${rows.length}\n`)
    console.log('| Sample | Clients | Workload | Added PLC delay | Bloodstream | Go | Zig |')
    console.log('| --- | ---: | --- | ---: | ---: | ---: | ---: |')
    for (const {file,window,n,kind,lag,scores} of ranked) {
      const values=formatted(scores,i)
      const sample=archive ? window : `[${window}](${file})`
      console.log(`| ${sample} | ${n} | ${kind} | ${lag} ms | ${values.join(' | ')} |`)
    }
  }
  if (hasProgress) {
    console.log('\n## Time to first delivery and gaps between deliveries\n')
    console.log(`Milliseconds, in the order **Bloodstream / Go / Zig**. First measures time from the initial relay send until any reader receives an event. All started ends when every reader has received at least one event. Longest gap is the maximum time between consecutive receipts on any one connection, excluding startup. Each cell shows the median across ${count} trials per server. The subscriber process and its other sockets contribute to these times.\n`)
    console.log('| Sample | Clients | Workload | Added PLC delay | First | All started | Longest gap |')
    console.log('| --- | ---: | --- | ---: | ---: | ---: | ---: |')
    for (const {file,window,n,kind,lag,scores} of ranked) {
      const values=milestones.map(k=>scores[k].map(v=>v.toFixed(1)).join(' / '))
      const sample=archive ? window : `[${window}](${file})`
      console.log(`| ${sample} | ${n} | ${kind} | ${lag} ms | ${values.join(' | ')} |`)
    }
  }
}
