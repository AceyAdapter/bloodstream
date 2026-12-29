// Check trial counts, timing and byte consistency before printing medians.
import assert from 'node:assert/strict'
import {readFileSync} from 'node:fs'
import {median,checkTiming,checkProgress} from './metrics.mjs'

const files = process.argv.slice(2)
assert(files.length, 'usage: node server/summary.mjs REPORT.json [...]')
for (const file of files) {
  const {clients, commits, events=commits, runs, target_commits_s, input_sha256, tick_hz, client_validation,
    client_workers, clients_per_worker, plc_delay_ms, filter, source} = JSON.parse(readFileSync(file))
  assert(runs.length>0)
  assert(Number.isInteger(clients) && clients>0 && Number.isInteger(commits) && commits>0)
  assert(Number.isInteger(events) && events>=commits)
  assert.match(input_sha256,/^[a-f0-9]{64}$/)
  assert(Number.isInteger(tick_hz) && tick_hz>0)
  if (client_workers !== undefined || clients_per_worker !== undefined) {
    assert(Number.isSafeInteger(clients_per_worker) && clients_per_worker>0)
    assert.equal(client_workers,Math.ceil(clients/clients_per_worker))
    assert(client_workers<=64)
  }
  const workers = client_workers === undefined ? '' : `, ${client_workers} client worker${client_workers===1?'':'s'}`
  const scenario = [source, events!==commits && `${events} events`, filter, plc_delay_ms && `PLC +${plc_delay_ms} ms`].filter(Boolean)
  console.log(`${file}: ${clients} subscribers × ${commits} commits, ${target_commits_s ? target_commits_s+' commits/s' : 'burst'}, ${client_validation ?? 'parsed JSON'}${workers}`,scenario.join(', '))
  const groups = Object.groupBy(runs,r=>r.name)
  const progress = runs.some(row=>'first_delivery_ms' in row || 'all_started_ms' in row || 'longest_gap_ms' in row)
  const rows = []
  const count = runs.length / Object.keys(groups).length
  for (const [name, trials] of Object.entries(groups)) {
    assert.equal(trials.length,count, `unbalanced trial set in ${file}`)
    for (const t of trials) {
      assert.equal(t.deliveries, clients*events)
      if (t.peak_plc_requests!==undefined) assert(t.peak_plc_requests>=0 && t.peak_plc_requests<=t.plc_lookups)
      if (plc_delay_ms || source==='captured') assert(Number.isInteger(t.plc_lookups) && t.plc_lookups>0)
      checkTiming(t)
      assert.equal(t.bytes, trials[0].bytes)
      if (t.send_seconds !== undefined) assert(Number.isFinite(t.send_seconds) && t.send_seconds>=0 && t.send_seconds<=t.seconds)
      if (progress) checkProgress(t,events)
    }
    const mid = (k,scale=1) => +(median(trials.map(t=>t[k]))/scale).toFixed(3)
    const row = {name, trials:trials.length, 'deliveries/s':mid('deliveries_s'),
      cpu_s:mid('cpu_seconds'), cores:mid('avg_cores'), peak_MiB:mid('peak_rss_kib',1024),
      p50_ms:mid('p50_ms'),p95_ms:mid('p95_ms'),p99_ms:mid('p99_ms')}
    if (trials.every(t=>t.send_seconds!==undefined)) {
      row.drain_ms = +median(trials.map(t=>(t.seconds-t.send_seconds)*1000)).toFixed(3)
    }
    if (trials.every(t=>t.peak_plc_requests!==undefined)) row.peak_plc=mid('peak_plc_requests')
    if ('first_delivery_ms' in trials[0]) {
      row.first_ms=mid('first_delivery_ms')
      row.all_started_ms=mid('all_started_ms')
      row.max_gap_ms=events>1 ? mid('longest_gap_ms') : null
    }
    if (trials.every(t=>t.trace)) {
      row.first_p99_ms = median(trials.map(t=>t.trace.event_summary_ms.first[2]))
      row.spread_p99_ms = median(trials.map(t=>t.trace.event_summary_ms.spread[2]))
    }
    rows.push(row)
  }
  console.table(rows)
}
