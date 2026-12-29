// Check trial counts, timing and byte consistency before printing medians.
import assert from 'node:assert/strict'
import {readFileSync} from 'node:fs'

const files = process.argv.slice(2)
assert(files.length, 'usage: node server/summary.mjs REPORT.json [...]')
const median = values => {
  const sorted = values.toSorted((a,b)=>a-b)
  return (sorted[Math.floor((values.length-1)/2)] + sorted[Math.floor(values.length/2)])/2
}
for (const file of files) {
  const {clients, commits, runs, target_commits_s, input_sha256, tick_hz, client_validation} = JSON.parse(readFileSync(file))
  assert(runs.length>0)
  assert(Number.isInteger(clients) && clients>0 && Number.isInteger(commits) && commits>0)
  assert.match(input_sha256,/^[a-f0-9]{64}$/)
  assert(Number.isInteger(tick_hz) && tick_hz>0)
  console.log(`${file}: ${clients} subscribers × ${commits} commits, ${target_commits_s ? target_commits_s+' commits/s' : 'burst'}, ${client_validation ?? 'parsed JSON'}`)
  const groups = Object.groupBy(runs,r=>r.name)
  const rows = []
  const count = runs.length / Object.keys(groups).length
  for (const [name, trials] of Object.entries(groups)) {
    assert.equal(trials.length,count, `unbalanced trial set in ${file}`)
    for (const t of trials) {
      assert.equal(t.deliveries, clients*commits)
      assert(Number.isSafeInteger(t.bytes) && t.bytes>0)
      assert.equal(t.bytes, trials[0].bytes)
      assert(Number.isFinite(t.seconds) && t.seconds>0 && t.cpu_seconds>=0)
      if (t.send_seconds !== undefined) assert(t.send_seconds>=0 && t.send_seconds<=t.seconds)
      assert.equal(t.deliveries_s, Math.round(t.deliveries/t.seconds))
      assert.equal(t.avg_cores, +(t.cpu_seconds/t.seconds).toFixed(2))
      assert(t.p50_ms>0 && t.p50_ms<=t.p95_ms && t.p95_ms<=t.p99_ms)
      assert(t.peak_rss_kib>=t.initial_rss_kib && t.initial_rss_kib>0)
    }
    const mid = (k,scale=1) => +(median(trials.map(t=>t[k]))/scale).toFixed(3)
    const row = {name, trials:trials.length, 'deliveries/s':mid('deliveries_s'),
      cpu_s:mid('cpu_seconds'), cores:mid('avg_cores'), peak_MiB:mid('peak_rss_kib',1024),
      p50_ms:mid('p50_ms'),p95_ms:mid('p95_ms'),p99_ms:mid('p99_ms')}
    if (trials.every(t=>t.send_seconds!==undefined)) {
      row.drain_ms = +median(trials.map(t=>(t.seconds-t.send_seconds)*1000)).toFixed(3)
    }
    if (trials.every(t=>t.trace)) {
      row.first_p99_ms = median(trials.map(t=>t.trace.event_summary_ms.first[2]))
      row.spread_p99_ms = median(trials.map(t=>t.trace.event_summary_ms.spread[2]))
    }
    rows.push(row)
  }
  console.table(rows)
}
