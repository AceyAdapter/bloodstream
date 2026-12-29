import assert from 'node:assert/strict'
import { decodeAll } from '@atproto/lex-cbor'
import { cpus } from 'node:os'
import { endpoint, sample } from './relay.mjs'
import { reference, run, verify } from './verify.mjs'

const collection = process.argv[3] ?? 'app.bsky.feed.post'
const count = Number(process.argv[2] ?? 20000)
const frames = []
let bytes = 0
const start = new Date().toISOString()
await sample(count, f => {
  bytes += f.length
  if (bytes > 192 * 1024 * 1024) throw Error('Sample over 192 MiB; use a smaller count')
  frames.push(f)
})
const end = new Date().toISOString()
const input = Buffer.concat(frames)
const oracle = reference(frames, collection)
verify(input, collection, oracle)

// A feed reader needs each matching operation, even within mixed commits.
// Decode entire envelopes, but avoid parsing any CAR blocks on both paths.
function consume(data) {
  let controls = 0, operations = 0, oversized = 0
  const prefix = collection + '/'
  for (let at = 0; at < data.length;) {
    const end = at + 4 + data.readUInt32BE(at)
    const [header, body] = decodeAll(data.subarray(at + 4, end))
    if (header.op !== 1 || header.t !== '#commit') controls++
    else if (body.tooBig) oversized++
    else for (const {path} of body.ops) {
      if (path.startsWith(prefix) && path.length > prefix.length) operations++
    }
    at = end
  }
  return {controls, operations, oversized}
}
const expected = consume(input)
assert.deepEqual(consume(oracle.output), expected)
const reader = {direct: [], filtered: []}
for (let pair = 0; pair < 8; pair++) {
  for (const mode of pair % 2 ? ['filtered', 'direct'] : ['direct', 'filtered']) {
    const before = process.hrtime.bigint()
    const got = consume(mode === 'direct' ? input : run(input, ['filter', collection]))
    const elapsed = Number(process.hrtime.bigint() - before)
    assert.deepEqual(got, expected)
    if (pair >= 2) reader[mode].push(elapsed)
  }
}

// Switch order each pair. Only warmed passes contribute to the replay result.
const timings = {full: [], optimized: []}
const pipes = {full: [], optimized: []}
let fastCount
for (let pair = 0; pair < 6; pair++) {
  for (const mode of pair % 2 ? ['optimized', 'full'] : ['full', 'optimized']) {
    const args = mode === 'full' ? [collection, '--full'] : [collection]
    const rows = run(input, ['bench', ...args]).toString().trim().split('\n').map(s => JSON.parse(s))
    assert.equal(rows.length, 12)
    for (const {specialized, ns, ...stats} of rows) {
      assert.deepEqual(stats, oracle.stats)
      if (mode === 'optimized') fastCount = specialized
    }
    timings[mode].push(...rows.slice(4).map(row => row.ns))
    const before = process.hrtime.bigint()
    const output = run(input, ['filter', ...args])
    pipes[mode].push(Number(process.hrtime.bigint() - before))
    assert(output.equals(oracle.output))
  }
}
function summarize(samples) {
  const sorted = samples.slice().sort((a, b) => a - b)
  const mid = sorted.length / 2
  const median = (sorted[mid - 1] + sorted[mid]) / 2
  return {passes: samples.length, median_ns: median, frames_per_sec: Math.round(1e9 * count / median),
    samples_ns: samples}
}
const results = data => ({full: summarize(data.full), optimized: summarize(data.optimized)})
console.log(JSON.stringify({endpoint, collection, start, end, node: process.version, cpu: cpus()[0].model,
  ...oracle.stats, specialized: fastCount, matched_reference: true,
  in_memory: results(timings), local_pipe: results(pipes),
  feed_reader: {...expected, direct: summarize(reader.direct), filtered: summarize(reader.filtered)}}, null, 2))
