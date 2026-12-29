// End-to-end check with real WebSockets. Compares each ordered message stream
// to precomputed expected bytes; the timing includes the Node client cost.
import { spawn, spawnSync } from 'node:child_process'
import { once } from 'node:events'
import { createHash } from 'node:crypto'
import { readFileSync } from 'node:fs'
import { resolve } from 'node:path'
import assert from 'node:assert/strict'
import WebSocket from 'ws'

const root = resolve(import.meta.dirname, '..')
const input = readFileSync(process.argv[2])
const json = spawnSync('./target/sieve', ['events'], {cwd: root, input, maxBuffer: 256 << 20})
assert.equal(json.status, 0, json.stderr.toString())
const lines = json.stdout.toString().trimEnd().split('\n')
const subsets = [
  ['', () => true],
  ['?collections=app.bsky.feed.post&kinds=commit', p => p.collection === 'app.bsky.feed.post'],
  ['?collections=app.bsky.graph.*', p => !p.collection || p.collection.startsWith('app.bsky.graph.')],
  ['?kinds=account&kinds=identity', p => ['account', 'identity'].includes(p.$type.split('#')[1])]
]
const expected = subsets.map(([query, include]) => {
  let n = 0
  const hash = createHash('sha256')
  for (const line of lines) {
    if (!include(JSON.parse(line).payload)) continue
    hash.update(line).update('\n')
    n++
  }
  return {query, n, digest: hash.digest('hex')}
})

async function trial(count) {
  const server = spawn('./server/target/fanout', ['--v2', '--port', '0'], {cwd: root, timeout: 20000})
  const finished = once(server, 'close')
  const sockets = []
  let converter
  try {
    let log = ''
    server.stderr.setEncoding('utf8').on('data', chunk => { log += chunk })
    const [ready] = await once(server.stderr, 'data')
    const url = ready.trim()
    const clients = await Promise.all(Array.from({length: count}, async (_, i) => {
      const want = expected[i % expected.length]
      const socket = new WebSocket(url + want.query, {perMessageDeflate: false})
      sockets.push(socket)
      const hash = createHash('sha256')
      let n = 0
      socket.on('message', data => {
        hash.update(data).update('\n')
        n++
      })
      await once(socket, 'open')
      const close = once(socket, 'close')
      return async () => {
        const [code] = await close
        assert.equal(code, 1000, `Client ${i} stopped at ${n}/${want.n}: ${log}`)
        assert.equal(n, want.n)
        assert.equal(hash.digest('hex'), want.digest)
        return n
      }
    }))
    const start = process.hrtime.bigint()
    converter = spawn('./target/sieve', ['events'], {cwd: root, stdio: ['pipe', 'pipe', 'inherit']})
    const converted = once(converter, 'close')
    converter.stdout.pipe(server.stdin)
    converter.stdin.end(input)
    const received = await Promise.all(clients.map(done => done()))
    const ns = Number(process.hrtime.bigint() - start)
    assert.equal((await converted)[0], 0)
    assert.equal((await finished)[0], 0)
    assert.match(log, new RegExp(`events=${lines.length} skipped=0 slow=0`))
    return {ns, deliveries: received.reduce((a, b) => a + b)}
  } finally {
    sockets.forEach(s => s.terminate())
    if (converter && converter.exitCode === null) converter.kill()
    if (server.exitCode === null) server.kill()
  }
}

const report = {events: lines.length, input_sha256: createHash('sha256').update(input).digest('hex'),
  subscriptions: expected.map(({query, n}) => ({query, messages: n})), results: []}
for (const count of [1, 8]) {
  const warmup = await trial(count)
  const samples = []
  for (let i = 0; i < 5; i++) samples.push((await trial(count)).ns)
  const median = samples.toSorted((a, b) => a - b)[2]
  report.results.push({clients: count, deliveries: warmup.deliveries, ordered_hashes_matched: true,
    samples_ns: samples, median_ns: median, deliveries_per_second: Math.round(warmup.deliveries * 1e9 / median)})
}
console.log(JSON.stringify(report, null, 2))
