// Linux: taskset pins each single-worker run to the same logical CPU.
import assert from 'node:assert/strict'
import { spawnSync } from 'node:child_process'
import { readFileSync } from 'node:fs'
import { cpus } from 'node:os'
import { isDeepStrictEqual } from 'node:util'
import { verifyReplay } from './oracle.mjs'

const [, , file, cpu = '8'] = process.argv
if (!file || !/^\d+$/.test(cpu)) throw Error('usage: node compare.mjs INPUT.frames [CPU]')
const input = readFileSync(file)
const capture = verifyReplay(input)
const results = {cpu: cpus()[Number(cpu)].model, logical_cpu: Number(cpu), capture,
  upstream: 'bluesky-social/jetstream v0.4.9', blood: '0.0.26', warmups: 2, passes: 7, pairs: 4}

function execute(args, stdin) {
  const p = spawnSync('taskset', ['-c', cpu, ...args], {input: stdin, maxBuffer: 268435456,
    env: {...process.env, GOMAXPROCS: '1'}, timeout: 120000})
  if (p.error) throw p.error
  assert.equal(p.status, 0, p.stderr.toString())
  return p
}

function summary(ns, events) {
  const sorted = ns.toSorted((a, b) => a - b)
  const mid = sorted.length / 2
  const median_ns = (sorted[mid] + sorted[mid - 1]) / 2
  return {median_ns, events_per_second: Math.round(events * 1e9 / median_ns), samples_ns: ns}
}

for (const schema of ['v2', 'v1']) {
  const options = schema === 'v2' ? [] : ['--legacy']
  const go = ['comparison/run', '-schema', schema, '-relay-time']
  const expected = execute([...go, '-warmup', '0', '-runs', '1', file, '-']).stdout
  const actual = execute(['target/sieve', 'events', ...options], input).stdout
  const a = expected.toString().trimEnd().split('\n')
  const b = actual.toString().trimEnd().split('\n')
  assert.equal(a.length, b.length)
  for (let i = 0; i < a.length; i++) {
    if (!isDeepStrictEqual(JSON.parse(a[i]), JSON.parse(b[i]))) throw Error(`${schema} differs at event ${i + 1}`)
  }
  const timings = {blood: [], go: []}
  for (let pair = 0; pair < results.pairs; pair++) {
    for (const name of pair % 2 ? ['go', 'blood'] : ['blood', 'go']) {
      if (name === 'go') {
        const stats = JSON.parse(execute([...go, file, '/dev/null']).stderr)
        assert.equal(stats.events, a.length)
        assert.equal(stats.output_bytes, expected.length)
        assert.equal(stats.frames, capture.frames)
        assert.equal(stats.invalid_rows + stats.invalid_frames + stats.dropped_ops, 0)
        assert.equal(stats.gomaxprocs, 1)
        assert.equal(stats.samples_ns.length, results.passes)
        results.go = stats.go
        timings.go.push(...stats.samples_ns)
      } else {
        const rows = execute(['target/sieve', 'measure', ...options], input).stdout.toString().trim().split('\n').map(JSON.parse)
        assert.equal(rows.length, results.passes + results.warmups)
        for (const row of rows) {
          assert.equal(row.events, b.length)
          assert.equal(row.bytes, actual.length)
          assert.equal(row.frames, capture.frames)
        }
        timings.blood.push(...rows.slice(results.warmups).map(row => row.ns))
      }
    }
  }
  const blood = summary(timings.blood, a.length)
  const jetstream = summary(timings.go, a.length)
  results[schema] = {matched_in_order: a.length, blood_bytes: actual.length, upstream_bytes: expected.length,
    speedup: jetstream.median_ns / blood.median_ns, blood, jetstream}
}
console.log(JSON.stringify(results, null, 2))
