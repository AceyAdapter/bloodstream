// Offline checks for the comparison tables and the separate smoke tests.
// Replaying the signed inputs requires private captures and a Linux host.
import assert from 'node:assert/strict'
import {createHash} from 'node:crypto'
import {readFileSync} from 'node:fs'
import {execFileSync} from 'node:child_process'
import {progress} from './progress.mjs'
import {median,checkTiming,checkProgress} from './metrics.mjs'

// The second commit produces two events. One subscriber sees it first.
assert.deepEqual(progress([21,3,7,9,6,17],[1e7,2e7,2e7]),
  {first_delivery_ms:9,all_started_ms:13,longest_gap_ms:11})
assert.equal(progress([1,3],[1e7]).longest_gap_ms,null)
assert.throws(()=>progress([1,0],[1e7,2e7]))
assert.throws(()=>progress([1,NaN],[1e7,2e7]))
assert.throws(()=>progress([1],[1e7,2e7]))
assert.equal(median([8,2,3,1]),2.5)
assert.throws(()=>median([1,null,2]))
assert.throws(()=>median([]))

const read=name=>readFileSync(name,'utf8')
const report=name=>JSON.parse(read(`benchmarks/${name}.json`))
const render=(...args)=>execFileSync(process.execPath,['server/real-report.mjs',...args],{encoding:'utf8'})
const traffic=read('benchmarks/TRAFFIC.md')
const readme=read('README.md')
const overview=read('benchmarks/README.md')
const names=['bloodstream','jetstream','stream']
// Check hand-written follow-up tables against the linked trials, including
// even-sized samples where the two middle observations differ.
function checkRow(file,values) {
  assert(traffic.includes(`](${file}.json) | ${values.join(' | ')} |`),`stale table row: ${file}`)
}
const number=value=>value.toLocaleString('en-US')
const scores=(runs,k)=>names.map(n=>median(runs.filter(t=>t.name===n).map(t=>t[k])))
const metrics=['deliveries_s','cpu_seconds','peak_rss_kib','p99_ms']
function leads(runs,key) {
  const [blood,go,zig]=scores(runs,key)
  return key==='deliveries_s'?blood>Math.max(go,zig):blood<Math.min(go,zig)
}
function checkSummary(suite,link) {
  const rows=Object.values(suite)
  const runs=rows.flatMap(r=>r.runs)
  const totals=metrics.map(key=>`${rows.filter(r=>leads(r.runs,key)).length}/${rows.length}`)
  const text=[runs.length,number(runs.reduce((sum,t)=>sum+t.deliveries,0)),...totals].join(' | ')
  assert(traffic.includes(`](${link}) | ${text} |`),`stale trial summary: ${link}`)
}
const archive='benchmarks/replication.json'
const repeat=report('replication')
const originalSuite=JSON.parse(render('benchmarks','--archive'))
checkSummary(originalSuite,'RESULTS.md')
checkSummary(repeat,'replication.json')
assert.deepEqual(JSON.parse(render(archive,'--archive')),repeat)
assert.equal(render(),read('benchmarks/RESULTS.md'))
assert.equal(render(archive),read('benchmarks/REPLICATION.md'))
assert(overview.includes(render(archive,'--headline')),'historical comparison is stale')
assert(overview.includes(render('benchmarks','--headline').trim().split('\n').at(-1)),
  'original trial summary is stale')
const old=report('parallel-first')
const overlap=report('parallel-second')
render('benchmarks/parallel-first.json')
render('benchmarks/parallel-second.json')
const first=old['traffic-primary-1000-10.json']
const second=overlap['traffic-primary-1000-10.json']
const latest=originalSuite['traffic-primary-1000-10.json']
const burst=repeat['traffic-primary-1000-10.json']
const [blood,go,zig]=scores(burst.runs,'deliveries_s')
assert(overview.includes(`${Math.round(blood/1000)}k deliveries/s, ${(blood/go).toFixed(2)}× Go Jetstream and ${(blood/zig).toFixed(2)}× Zig Stream`))
assert.deepEqual(names.map(n=>Math.max(...burst.runs.filter(t=>t.name===n).map(t=>t.peak_plc_requests))),[63,32,32])
// A failed counter read must never win by being treated as zero.
const trial=latest.runs[0]
for (const key of ['seconds','cpu_seconds','p50_ms','p95_ms','p99_ms','peak_rss_kib','initial_rss_kib','bytes']) {
  assert.throws(()=>checkTiming({...trial,[key]:null}))
}
for (const key of ['first_delivery_ms','all_started_ms','longest_gap_ms']) {
  assert.throws(()=>checkProgress({...trial,[key]:null},latest.events))
}
assert.throws(()=>checkProgress({...trial,all_started_ms:trial.seconds*1000+1},latest.events))
assert.throws(()=>checkProgress({...trial,all_started_ms:trial.first_delivery_ms/2},latest.events))
assert.equal(new Set([first,second,latest].map(r=>r.bloodstream_sha256)).size,3)
for (const build of [first,second,latest]) assert(traffic.includes(build.bloodstream_sha256))
for (const [file,previous] of Object.entries(old)) {
  const current=originalSuite[file]
  const {runs,rotations,...setup}=repeat[file]
  const {runs:original,rotations:short=3,...reference}=current
  assert.equal(short,3)
  assert.equal(rotations,12)
  // Require an independent repeat of the same experiment, down to the
  // three binaries, generator layout and byte count for each server.
  assert.deepEqual(setup,reference,`${file}: comparison conditions changed`)
  const samples=new Set(original.map(t=>JSON.stringify(t)))
  for (const [i,t] of runs.entries()) {
    assert.equal(t.bytes,original[i%original.length].bytes)
    assert(!samples.has(JSON.stringify(t)),`${file}: duplicated trial`)
    samples.add(JSON.stringify(t))
    checkProgress(t,current.events)
  }
  for (const r of [previous,overlap[file],current,repeat[file]]) {
    for (const k of ['input_sha256','first','last','clients','server_cpus','tick_hz','node','client_workers','events',
      'identities','commits','plc_delay_ms','target_commits_s','filter','bloodstream_lookup_workers']) {
      assert.equal(r[k],previous[k],`${file}: changed ${k}`)
    }
    for (const name of ['jetstream','stream']) assert.equal(r.hashes[name],previous.hashes[name])
    assert(r.runs.every(t=>t.plc_lookups===r.identities))
  }
  assert.deepEqual(current.runs.map(t=>t.bytes),overlap[file].runs.map(t=>t.bytes))
  assert(current.runs.every(t=>Number.isFinite(t.first_delivery_ms)))
}
function comparison(name,base,clients,delay,limit,repeats=3,window='primary',rate=0,perWorker=125) {
  const r=report(`sweep-${name}`)
  const reference=old[`traffic-${window}-64-0.json`]
  assert.equal(r.bloodstream_sha256,base.bloodstream_sha256)
  for (const k of ['input_sha256','commits','identities','events','server_cpus','tick_hz','node','source']) assert.equal(r[k],reference[k])
  if (r.hashes) assert.deepEqual(r.hashes,base.hashes)
  assert.equal(r.clients,clients)
  assert.equal(r.clients_per_worker,perWorker)
  assert.equal(r.client_workers,Math.ceil(clients/perWorker))
  assert.equal(r.target_commits_s??0,rate)
  assert(!r.filter && !r.client_validation)
  assert.equal(r.plc_delay_ms??0,delay)
  assert.equal(r.bloodstream_lookup_workers??32,limit)
  assert.equal(r.runs.length,3*repeats)
  for (const [i,t] of r.runs.entries()) {
    assert.equal(t.name,names[(i+Math.floor(i/3))%3])
    assert.equal(t.plc_lookups,r.identities)
    assert.equal(t.deliveries,clients*r.events)
    const expected=reference.runs.find(u=>u.name===t.name)
    assert.equal(t.bytes/clients,expected.bytes/reference.clients)
    checkTiming(t)
    assert(Number.isFinite(t.send_seconds) && t.send_seconds>=0 && t.seconds>=t.send_seconds)
    const cap=t.name==='bloodstream'?limit:32
    if (limit===64 && delay) assert(t.peak_plc_requests>0 && t.peak_plc_requests<=cap)
    else assert.equal(t.peak_plc_requests,delay?cap:1)
    if (base===latest) checkProgress(t,r.events)
  }
  checkRow('sweep-'+name,[...scores(r.runs,'deliveries_s').map(number),...scores(r.runs,'p99_ms').map(v=>v.toFixed(1))])
  return r
}
let matchedDeliveries=0
for (const clients of [64,1000]) {
  comparison(`matched-${clients}`,first,clients,10,32)
  comparison(`equal-${clients}`,second,clients,10,32)
  comparison(`final-match-${clients}`,latest,clients,10,32)
  for (const window of ['primary','holdout']) {
    const label=`${window}-${clients}-10`
    const {runs,...settings}=comparison(`matched-${label}`,latest,clients,10,32,12,window)
    const {runs:other,...reference}=repeat[`traffic-${label}.json`]
    assert.deepEqual(settings,{...reference,bloodstream_lookup_workers:32})
    assert.deepEqual(runs.map(t=>t.bytes),other.map(t=>t.bytes))
    matchedDeliveries+=runs.reduce((sum,t)=>sum+t.deliveries,0)
    let wins=0
    for (let i=0;i<runs.length;i+=3) {
      if (metrics.every(key=>leads(runs.slice(i,i+3),key))) wins++
    }
    if (clients===1000) {
      assert.equal(wins,12)
      if (window==='primary') for (const v of scores(runs,'deliveries_s')) assert(overview.includes(`**${number(v)}/s**`))
    } else {
      assert.equal(wins,window==='primary'?6:8)
      assert(traffic.includes(`**${wins} of 12** ${window} rotations`))
    }
  }
}
assert(traffic.includes(`**${number(matchedDeliveries)} deliveries**`))

// Check the experimental executable separately. The two burst captures,
// competitor binaries, CPU layout, identity delay and client counts match
// the published 32-request trials. Each row must be a fresh measurement.
const experimental=read('benchmarks/EXPERIMENTAL.md')
const candidate=report('experimental-primary-1000-10')
const candidateHash=candidate.bloodstream_sha256
assert.match(candidateHash,/^[a-f0-9]{64}$/)
assert.notEqual(candidateHash,latest.bloodstream_sha256)
assert.deepEqual(candidate.hashes,{...latest.hashes,bloodstream:candidateHash})
for(const hash of Object.values(candidate.hashes)) assert(experimental.includes(hash))
const experimentalNames=['Bloodstream','Go','Zig']
function checkExperimentalRows(file,r) {
  const label=file.includes('primary')?'Primary':file.includes('holdout')?'Second':'Paced'
  assert.deepEqual(r.hashes,candidate.hashes)
  assert.equal(r.bloodstream_sha256,candidateHash)
  assert.equal(r.runs.length,r.rotations*3)
  assert.equal(new Set(r.runs.map(t=>JSON.stringify(t))).size,r.runs.length)
  for(const [i,t] of r.runs.entries()) {
    assert.equal(t.name,names[(i+Math.floor(i/3))%3])
    assert.equal(t.deliveries,r.clients*r.events)
    assert.equal(t.plc_lookups,r.identities)
    assert(t.peak_plc_requests>0 && t.peak_plc_requests<=32)
    assert(t.send_seconds>0 && t.send_seconds<=t.seconds)
    assert.equal(t.bytes,r.runs.find(u=>u.name===t.name).bytes)
    checkTiming(t)
    checkProgress(t,r.events)
  }
  const fields=['deliveries_s','cpu_seconds','peak_rss_kib','p50_ms','p99_ms','first_delivery_ms','longest_gap_ms']
  const columns=fields.map(k=>scores(r.runs,k).map(v=>k==='deliveries_s'?number(v):
    (v/(k==='peak_rss_kib'?1024:1)).toFixed(k==='cpu_seconds'?3:1)))
  for(const [i,name] of experimentalNames.entries()) {
    const values=columns.map(col=>col[i])
    const row=`| [${label}](${file}.json) | ${number(r.clients)} | ${name} | ${values.join(' | ')} |`
    assert(experimental.includes(row),`stale row: ${row}`)
  }
  return columns
}
let burstTotal=0,largeTotal=0,largeWins=0,shortGaps=0
for(const clients of [1000,64]) for(const window of ['primary','holdout']) {
  const label=`${window}-${clients}-10`
  const file=`experimental-${label}`
  const r=report(file)
  const {runs,...setup}=r
  const {runs:oldRuns,...prior}=report(`sweep-matched-${label}`)
  assert.deepEqual(setup,{...prior,hashes:candidate.hashes,bloodstream_sha256:candidateHash})
  const columns=checkExperimentalRows(file,r)
  for(const [i,t] of runs.entries()) {
    assert.equal(t.bytes,oldRuns[i].bytes)
    assert.equal(t.peak_plc_requests,32)
    assert.notDeepEqual(t,oldRuns[i])
    burstTotal+=t.deliveries
    if(clients===1000) largeTotal+=t.deliveries
  }
  let wins=0
  for(let i=0;i<runs.length;i+=3) {
    const group=runs.slice(i,i+3)
    if(metrics.every(k=>leads(group,k))) wins++
    if(clients===1000 && leads(group,'longest_gap_ms')) shortGaps++
  }
  if(clients===64) {
    assert.equal(wins,window==='primary'?6:10)
    if(window==='primary') for(const v of columns[0].slice(0,2)) assert(overview.includes(`${v}/s`))
    continue
  }
  largeWins+=wins
  const [b,g,z]=scores(runs,'deliveries_s')
  for(const peer of [g,z]) {
    assert(experimental.includes(`${(b/peer).toFixed(2)}×`))
    if(window==='primary') assert(readme.includes(`**${(b/peer).toFixed(1)}×**`))
  }
  if(window==='primary') {
    assert(readme.includes(`${r.events} events went to ${number(r.clients)} subscribers`))
    assert(readme.includes(`medians of ${r.rotations} runs each`))
    for(const seconds of scores(runs,'seconds')) {
      const time=`**${seconds.toFixed(2)} s**`
      assert(readme.includes(time) && overview.includes(time),`stale burst time: ${time}`)
    }
  }
}
assert.equal(burstTotal,matchedDeliveries)
assert(experimental.includes(`${number(burstTotal)} deliveries in 144 trials`))
assert(experimental.includes(`**${number(largeTotal)}** at 1,000 subscribers`))
assert(experimental.includes(`${largeWins} of 24 rotations`))
assert(experimental.includes(`${shortGaps} of those 24`))

// Paced replay uses the original, discontinuous relay sequences. The
// offered rate needs far fewer than 32 simultaneous identity requests.
const pacedSample=report('experimental-paced')
const {runs:pacedRuns,...pacedSetup}=pacedSample
const {runs:burstRuns,...burstSetup}=candidate
assert.deepEqual(pacedSetup,{...burstSetup,commits:2153,events:4493,identities:304,
  input_sha256:'3ba7e207ec7e7b51a21f8719284a2a462c04b4040a5af6af15eb14c8aab3b414',
  first:36975497547,last:36975640034,gaps:2101,empty_commits:1,rotations:3,target_commits_s:100})
const pacedColumns=checkExperimentalRows('experimental-paced',pacedSample)
for(const v of pacedColumns[0]) assert(overview.includes(`${v}/s`))
for(const t of pacedRuns) {
  assert.equal(t.peak_plc_requests,t.name==='jetstream'?1:2)
  assert(Math.abs(t.send_seconds-(pacedSample.commits-1)/pacedSample.target_commits_s)<0.01)
}
for(let i=0;i<pacedRuns.length;i+=3) {
  const [b,g,z]=scores(pacedRuns.slice(i,i+3),'first_delivery_ms')
  assert(g<Math.min(b,z))
}
for(const name of names) {
  const drain=median(pacedRuns.filter(t=>t.name===name).map(t=>1000*(t.seconds-t.send_seconds)))
  assert(experimental.includes(`${drain.toFixed(1)} ms`))
  const rates=burstRuns.filter(t=>t.name===name).map(t=>t.deliveries_s)
  assert(experimental.includes(`${number(Math.min(...rates))} to ${number(Math.max(...rates))}`))
}
const [pacedBlood, pacedGo]=scores(pacedRuns,'deliveries_s')
assert(experimental.includes(`${(100*(pacedBlood/pacedGo-1)).toFixed(1)}% more`))
const pacedTotal=pacedRuns.reduce((sum,t)=>sum+t.deliveries,0)
assert(experimental.includes(`${number(pacedTotal)} deliveries in nine trials`))
assert(experimental.includes(`${number(burstTotal+pacedTotal)} deliveries in 153 trials`))
assert(experimental.includes(`${number(pacedSample.gaps)} sequence gaps`))

// The live test used the same binaries but a different workload and CPU layout.
const manifest=read('benchmarks/live/SHA256SUMS').trim().split('\n')
const files=['METHOD.md','REPORT.md','aggregate.json','conversion.json','minutes.csv','pairs.json','structure.json']
assert.equal(manifest.length,files.length)
for (const [i,file] of files.entries()) {
  const hash=createHash('sha256').update(readFileSync(`benchmarks/live/${file}`)).digest('hex')
  assert.equal(manifest[i],`${hash}  ${file}`)
}
const live=report('live/aggregate')
const {audit}=report('live/structure')
const servers=['bloodstream','go','zig'].map(k=>live.servers[k])
assert.equal(live.intake_seconds,600)
assert.equal(live.connections,1)
assert.equal(live.public_sequence_gaps,0)
assert.equal(live.offered_events,7139)
assert.equal(live.servers.go.log_diagnostics.gap_warnings,live.sample_gaps)
assert.equal(live.all_validated,live.all_expected)
assert.equal(live.all_expected,3*live.offered_events*1000)
assert.equal(live.validation.sample_structural_check.status,0)
assert.equal(audit.input_sha256,live.input_sha256)
assert.deepEqual(audit.continuous_audit,live.validation.source_structural_check)
assert.equal(audit.continuous_audit.status,1)
assert.equal(audit.individual_fail,13)
assert.equal(audit.in_sample,0)
for(const [i,s] of servers.entries()) {
  assert.equal(s.sha256,candidate.hashes[names[i]])
  assert.equal(s.subscribers,1000)
  assert.equal(s.final_connections,s.subscribers)
  assert.equal(s.expected,live.offered_events*s.subscribers)
  assert.equal(s.validated,s.expected)
  assert.equal(s.observed,s.expected)
  assert.equal(s.by_cutoff+s.after_cutoff,s.expected)
  assert.deepEqual([s.client_errors,s.invalid_rows,s.final_pending],[0,0,0])
}
const plain=readme.replaceAll('**','').replace(/\[([^\]]+)\]\([^)]+\)/g,'$1')
for(const [i,name] of ['Bloodstream','Go Jetstream','Zig Stream'].entries()) {
  const s=servers[i]
  const row=`| ${name} | ${s.cpu_seconds.toFixed(1)} s | ${s.peak_rss_mib.toFixed(1)} MiB |`
  assert(plain.includes(row),`stale live comparison: ${row}`)
  const label=i===0?name:name.split(' ')[0]
  assert(plain.includes(`${number(Math.round(s.dispatch_ms.p99))} ms for ${label}`))
}
const [bloodMs,goMs]=servers.map(s=>s.dispatch_ms.p50)
assert(goMs<bloodMs && plain.includes(`${goMs} ms vs ${bloodMs} ms`))
const savings=field=>Math.round(100*(1-servers[0][field]/servers[1][field]))
assert(readme.includes(`**${savings('cpu_seconds')}% less CPU time**`))
assert(readme.includes(`**${savings('peak_rss_mib')}% less peak memory**`))
assert(readme.includes(`**${Math.round(100*servers[0].cpu_seconds/live.intake_seconds)}% of one CPU core**`))
assert(readme.includes(`${(100*live.offered_events/live.events).toFixed(2)}% of relay events`))

comparison('public-limit',second,1000,10,8)
comparison('final-public-1000',latest,1000,10,8)
comparison('final-repeat-128',latest,128,10,64,12)
comparison('final-repeat-64-paced',latest,64,10,64,12,'primary',300)
comparison('final-balanced-128',latest,128,10,64,12,'primary',0,64)
for (const window of ['primary','holdout']) {
  comparison(`${window}-confirm`,second,64,0,64,12,window)
  comparison(`final-repeat-${window}`,latest,64,0,64,12,window)
}
const idle=report('idle')
const finalIdle=report('final-idle')
assert.equal(finalIdle.bloodstream_sha256,latest.bloodstream_sha256)
for (const r of [idle,finalIdle]) {
  assert.equal(r.baseline_sha256,second.bloodstream_sha256)
  assert.equal(r.clients,1000)
  assert.equal(r.duration_ms,3000)
  assert.equal(r.tick_hz,latest.tick_hz)
  assert.equal(r.server_cpus,latest.server_cpus)
  assert.equal(r.runs.length,6)
  for (const [i,t] of r.runs.entries()) {
    assert.equal(t.name,[0,3,4].includes(i)?'baseline':'bloodstream')
    assert.equal(t.deliveries,r.clients)
    assert(t.elapsed_ms>=r.duration_ms-1)
    for (const key of ['voluntary_switches','cpu_ticks','initial_rss_kib','final_rss_kib']) {
      assert(Number.isSafeInteger(t[key]) && t[key]>=0)
    }
  }
  const switches=name=>median(r.runs.filter(t=>t.name===name).map(t=>t.voluntary_switches))
  assert(traffic.includes(`**${switches('baseline')} to ${switches('bloodstream')}**`))
}
for (const name of ['primary','holdout','delay','scale']) {
  const r=report('sweep-queues-'+name)
  const delay=name==='delay' || name==='scale'
  const reference=overlap[`traffic-${name==='holdout'?'holdout':'primary'}-64-0.json`]
  assert.equal(r.input_sha256,reference.input_sha256)
  assert.equal(r.clients,name==='scale'?1000:64)
  assert.equal(r.plc_delay_ms??0,delay?10:0)
  assert.equal(r.baseline_sha256,idle.baseline_sha256)
  assert.equal(r.bloodstream_sha256,idle.bloodstream_sha256)
  assert.equal(r.bloodstream_lookup_workers,64)
  assert.equal(r.baseline_lookup_workers,64)
  assert.equal(r.runs.length,delay?12:20)
  for (const [i,t] of r.runs.entries()) {
    assert.equal(t.name,[0,3].includes(i%4)?'bloodstream-baseline':'bloodstream')
    assert.equal(t.plc_lookups,reference.identities)
    assert.equal(t.deliveries,r.clients*reference.events)
    checkTiming(t)
    checkProgress(t,reference.events)
  }
  const pair=k=>['bloodstream-baseline','bloodstream'].map(n=>median(r.runs.filter(t=>t.name===n).map(t=>t[k])))
  checkRow('sweep-queues-'+name,[r.runs.length/2,...pair('deliveries_s').map(number),...pair('p99_ms').map(v=>v.toFixed(1))])
}
for (const [name,base] of [['real-cache',first],['final-restart',latest]]) {
  const cache=report(name)
  for (const k of ['input_sha256','bloodstream_sha256','commits','events','identities','plc_delay_ms']) assert.equal(cache[k],base[k])
  assert.equal(cache.pairs.length,3)
  for (const {cold,warm} of cache.pairs) {
    assert.equal(cold.plc_lookups,base.identities)
    assert.equal(warm.plc_lookups,0)
    assert(cold.elapsed_ms>0 && warm.elapsed_ms>0)
  }
  const time=phase=>median(cache.pairs.map(p=>p[phase].elapsed_ms)).toFixed(1)
  assert(traffic.includes(`**${time('cold')} ms cold and ${time('warm')} ms warm**`))
}
for (const [name,base,verified] of [['live-current',first,false],['live-concurrent',first,true],
    ['final-live-plain',latest,false],['final-live-verified',latest,true]]) {
  const r=report(name)
  assert.equal(r.bloodstream_sha256,base.bloodstream_sha256)
  assert.equal(r.verified,verified)
  assert.equal(r.clients,verified?64:1000)
  assert.equal(r.requested_frames,verified?30:5000)
  assert.equal(r.reconnect_attempts,0)
  assert(r.all_match_archive===true && r.wall_s>0 && r.events>0)
  assert.equal(r.deliveries,r.clients*r.events)
  checkRow(name,[verified?'Public PLC, 8 lookup slots':'Off',...[r.clients,r.requested_frames,r.events,r.deliveries].map(number),`${r.wall_s.toFixed(2)} s`])
}
const mixed=report('real-mixed')
for (const name of ['real-mixed','real-mixed-grouped','real-mixed-current','final-mixed']) {
  const r=report(name)
  if (name==='final-mixed') assert.equal(r.bloodstream_sha256,latest.bloodstream_sha256)
  for (const k of ['input_sha256','per_reader','copies','readers_per_group','paused']) assert.deepEqual(r[k],mixed[k])
  const expected=Object.values(r.per_reader).reduce((a,b)=>a+b,0)*r.readers_per_group
  assert.equal(r.runs.length,3)
  for (const t of r.runs) {
    assert.equal(t.deliveries,expected)
    assert.equal(t.bytes,mixed.runs[0].bytes)
    assert.equal(t.evicted,r.paused)
    assert.equal(t.deliveries_s,Math.round(t.deliveries/t.seconds))
  }
  assert(traffic.includes(number(median(r.runs.map(t=>t.deliveries_s)))))
}
console.log('Checked experimental and published comparisons, earlier builds, README, lookup limits, idle and active trials, restarts, live and mixed runs.')
