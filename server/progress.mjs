// Worker timings are in input order, but independent repositories can
// arrive out of order. Reconstruct receipt times after the measured run.
import assert from 'node:assert/strict'

export function progress(latency,sent) {
  const count=sent.length
  assert(count>0 && latency.length>0 && latency.length%count===0)
  const received=new Float64Array(count)
  let first=Infinity, all=0, gap=0
  for(let base=0; base<latency.length; base+=count) {
    for(let j=0; j<count; j++) {
      assert(sent[j]>0 && latency[base+j]>0)
      received[j]=latency[base+j]+(sent[j]-sent[0])/1e6
    }
    received.sort()
    first=Math.min(first,received[0])
    all=Math.max(all,received[0])
    for(let j=1; j<count; j++) gap=Math.max(gap,received[j]-received[j-1])
  }
  assert(Number.isFinite(all) && first>0 && Number.isFinite(gap))
  return {first_delivery_ms:+first.toFixed(3),all_started_ms:+all.toFixed(3),
    longest_gap_ms:count>1?+gap.toFixed(3):null}
}
