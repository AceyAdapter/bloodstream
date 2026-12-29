// Shared by the offline reports. Never convert a missing sample to zero.
import assert from 'node:assert/strict'

export function median(values) {
  assert(values.length && values.every(Number.isFinite))
  const sorted=values.toSorted((a,b)=>a-b)
  return (sorted[Math.floor((sorted.length-1)/2)]+sorted[Math.floor(sorted.length/2)])/2
}

export function checkProgress(t,events) {
  for (const key of ['first_delivery_ms','all_started_ms']) {
    assert(Number.isFinite(t[key]) && t[key]>0 && t[key]<=t.seconds*1000+.001,`invalid ${key}`)
  }
  assert(t.first_delivery_ms<=t.all_started_ms)
  if (events===1) assert.equal(t.longest_gap_ms,null)
  else assert(Number.isFinite(t.longest_gap_ms) && t.longest_gap_ms>=0 && t.longest_gap_ms<=t.seconds*1000+.001)
}

export function checkTiming(t) {
  for (const key of ['seconds','cpu_seconds','p50_ms','p95_ms','p99_ms','peak_rss_kib','initial_rss_kib']) {
    assert(Number.isFinite(t[key]),`invalid ${key}`)
  }
  assert(t.seconds>0 && t.cpu_seconds>=0)
  assert(Number.isSafeInteger(t.bytes) && t.bytes>0)
  assert.equal(t.deliveries_s,Math.round(t.deliveries/t.seconds))
  assert.equal(t.avg_cores,+(t.cpu_seconds/t.seconds).toFixed(2))
  assert(t.p99_ms>=t.p95_ms && t.p95_ms>=t.p50_ms && t.p50_ms>0)
  assert(t.peak_rss_kib>=t.initial_rss_kib && t.initial_rss_kib>0)
}
