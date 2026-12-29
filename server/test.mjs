import assert from 'node:assert/strict'
import { spawn, spawnSync } from 'node:child_process'
import { mkdtempSync, appendFileSync, readFileSync, writeFileSync, rmSync, existsSync, symlinkSync, statSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { dirname, join } from 'node:path'
import { once } from 'node:events'
import { createHash } from 'node:crypto'
import { connect } from 'node:net'
import { test } from 'node:test'
import WebSocket from 'ws'

const xrpc = '/xrpc/network.bsky.jetstream.subscribeEvents'
const alice = 'did:plc:alice'
const bob = 'did:plc:bob'
const post = 'app.bsky.feed.post'
const like = 'app.bsky.feed.like'

async function server(t, ...args) {
  const child = spawn('./target/fanout', ['--port', '0', ...args], { cwd: import.meta.dirname })
  t.after(() => { if (child.exitCode === null) child.kill() })
  const done = once(child, 'close')
  let log = ''
  child.stderr.setEncoding('utf8').on('data', part => { log += part })
  while (!log.includes('ws://') && child.exitCode === null) await once(child.stderr, 'data')
  const url = log.split('\n').find(s=>s.startsWith('ws://')) ?? ''
  assert.match(url, /^ws:\/\/127\.0\.0\.1:\d+\//)
  assert.equal(new URL(url).pathname, args.includes('--v2') ? xrpc : '/subscribe')
  return {
    url, stdin: child.stdin,
    async crash() {
      assert(child.kill('SIGKILL'))
      assert.deepEqual(await done,[null,'SIGKILL'],log)
    },
    async finish(last = '') {
      child.stdin.end(last)
      assert.deepEqual(await done, [0, null], log)
      return log
    }
  }
}

async function subscribe(t, url) {
  const ws = new WebSocket(url)
  t.after(() => ws.terminate())
  const messages = []
  ws.on('message', (payload, binary) => {
    assert.equal(binary, false)
    messages.push(payload.toString())
  })
  await once(ws, 'open')
  const closed = once(ws, 'close')
  return { ws, messages, closed }
}

function commit(did, collection, text = 'hello') {
  return {
    did, time_us: 123456, kind: 'commit',
    commit: {
      rev: 'r1', operation: 'create', collection, rkey: 'k', cid: 'c',
      record: { text, kind: 'identity', collection: post, did: alice }
    }
  }
}

test('idle listener wakes for handshake expiry, ping, new input and EOF', {timeout:10000}, async t => {
  const s = await server(t, '--wait')
  const feed = await subscribe(t, s.url)
  const partial = connect(Number(new URL(s.url).port),'127.0.0.1')
  t.after(()=>partial.destroy())
  const closed = once(partial,'close')
  await once(partial,'connect')
  const start = performance.now()
  partial.write('GET /subscribe HTTP/1.1\r\n')
  await closed
  assert(performance.now()-start >= 4500, 'partial handshake closed early')
  const pong = once(feed.ws,'pong')
  feed.ws.ping('awake')
  assert.equal((await pong)[0].toString(),'awake')
  const line = JSON.stringify(commit(alice,post))
  const delivered = once(feed.ws,'message')
  s.stdin.write(line+'\n')
  await delivered
  await s.finish()
  assert.equal((await feed.closed)[0],1000)
  assert.deepEqual(feed.messages,[line])
})

test('legacy fanout, repeated filters, escaped DID, exact and namespace boundaries, ping', { timeout: 8000 }, async t => {
  const s = await server(t)
  const all = await subscribe(t, s.url)
  const exact = await subscribe(t, `${s.url}?wantedCollections=${post}&wantedCollections=org.test.item&wantedDids=${encodeURIComponent(alice)}`)
  const prefix = await subscribe(t, `${s.url}?wantedCollections=app.bsky.feed.%2A&wantedDids=${alice}&wantedDids=${bob}`)
  all.ws.ping('alive')
  const [pong] = await once(all.ws, 'pong')
  assert.equal(pong.toString(), 'alive')
  const lines = [
    commit(alice, post, 'line\n "quoted" 🌊'),
    commit(bob, post),
    commit(alice, like),
    commit(alice, 'app.bsky.feed.postExtra'),
    commit(alice, 'app.bsky.feeds.post'),
    commit(alice, 'org.test.item'),
    { did: alice, kind: 'identity', identity: { handle: 'a.example' } },
    { did: bob, kind: 'account', account: { active: false } },
    { did: alice, kind: 'sync', sync: {} },
    commit('did:plc:other', like),
    commit(alice, post, 'x'.repeat(80000))
  ].map(e => JSON.stringify(e))
  const bytes = Buffer.from(lines.join('\r\n'))
  const split = bytes.indexOf('🌊') + 1
  s.stdin.write(bytes.subarray(0, split))
  const log = await s.finish(bytes.subarray(split))
  for (const c of [all, exact, prefix]) assert.equal((await c.closed)[0], 1000)
  assert.deepEqual(all.messages, lines)
  assert.deepEqual(exact.messages, [0, 5, 6, 8, 10].map(i => lines[i]))
  assert.deepEqual(prefix.messages, [0, 1, 2, 3, 6, 7, 8, 10].map(i => lines[i]))
  assert.match(log, /events=11 skipped=0 slow=0/)
})

test('v2 envelopes, kinds and shared filters, delete without record', { timeout: 8000 }, async t => {
  const s = await server(t, '--v2')
  const feed = await subscribe(t, `${s.url}?collections=app.bsky.feed.*&dids=${bob}`)
  const selected = await subscribe(t, `${s.url}?collections=${post}&kinds=commit&kinds=sync`)
  const only = await subscribe(t, `${s.url}?kinds=commit&dids=${alice}`)
  const lines = ['commit', 'identity', 'account', 'sync', 'commit', 'commit'].map((kind, seq) => {
    const payload = {
      $type: `network.bsky.jetstream.subscribeEvents#${kind}`,
      did: seq === 4 ? alice : bob, seq, time: '2026-08-13T06:47:43.959305Z'
    }
    if (kind === 'commit') Object.assign(payload, { operation: 'delete', collection: seq === 5 ? like : post, rkey: 'k', rev: 'r' })
    else payload[kind] = {}
    return JSON.stringify({ $type: 'message', payload })
  })
  await s.finish(lines.join('\n') + '\n')
  await Promise.all([feed.closed, selected.closed, only.closed])
  assert.deepEqual(feed.messages, [0, 1, 2, 3, 5].map(i => lines[i]))
  assert.deepEqual(selected.messages, [0, 3, 4].map(i => lines[i]))
  assert.deepEqual(only.messages, [lines[4]])
})

test('interleaved duplicate filters across multiple 64-group boundaries', { timeout: 15000 }, async t => {
  const s = await server(t, '--v2')
  const readers = []
  const collection = i => `org.test.item${i}`
  for (let i = 0; i < 130; i++) {
    const query = `?collections=${collection(i)}&dids=${alice}&kinds=commit`
    readers.push({client: await subscribe(t, s.url + query), i})
  }
  for (const i of [0, 1, 63, 64, 127, 128, 129]) {
    const query = `?kinds=commit&dids=${encodeURIComponent(alice)}&collections=${collection(i)}`
    readers.push({client: await subscribe(t, s.url + query), i})
  }
  const none = await subscribe(t, `${s.url}?collections=${collection(1)}&dids=${bob}&kinds=commit`)
  const wrongKind = await subscribe(t, `${s.url}?collections=${collection(1)}&dids=${alice}&kinds=sync`)
  const all = await subscribe(t, `${s.url}?collections=org.test.*`)
  const indices = [129, 64, 63, 1, 0, 1, 128, 127, 64, 63, 129, 0]
  const lines = indices.map((i, j) => row(j + 1, collection(i)))
  await s.finish(lines.join('\n') + '\n')
  await Promise.all([none.closed, wrongKind.closed, all.closed])
  assert.deepEqual(none.messages, [])
  assert.deepEqual(wrongKind.messages, [])
  assert.deepEqual(all.messages, lines)
  for (const {client, i} of readers) {
    assert.equal((await client.closed)[0], 1000)
    assert.deepEqual(client.messages, lines.filter((_, j) => indices[j] === i))
  }
})

test('WebSocket length boundaries and receive-only subscription', { timeout: 8000 }, async t => {
  const s = await server(t)
  const c = await subscribe(t, s.url)
  const other = await subscribe(t, s.url)
  other.ws.send('unsupported')
  assert.equal((await other.closed)[0], 1002)
  const line = JSON.stringify({ kind: 'account', did: alice })
  const lines = [125, 126, 65535, 65536, 1048576].map(n => line.padEnd(n))
  await s.finish(lines.join('\n'))
  await c.closed
  assert.deepEqual(c.messages.map(m => m.length), lines.map(m => m.length))
})

test('--wait preserves a preloaded stream; malformed and oversized lines resynchronize', { timeout: 8000 }, async t => {
  const s = await server(t, '--wait')
  const valid = ` ${JSON.stringify(commit(alice, post))} `
  s.stdin.write(valid + '\n')
  const c = await subscribe(t, s.url)
  const log = await s.finish(`\nnull\n{bad\n{"kind":"commit","did":"x"}\n${'x'.repeat(1100000)}\n${valid}`)
  await c.closed
  assert.deepEqual(c.messages, [valid, valid])
  assert.match(log, /events=2 skipped=4/)
})

test('invalid paths, filters, origin and overlong requests fail before upgrade', { timeout: 8000 }, async t => {
  const s = await server(t)
  for (const [url, status, options] of [
    [new URL(xrpc, s.url), 404],
    [`${s.url}?wantedCollections=bad*`, 400],
    [`${s.url}?wantedDids=%zz`, 400],
    [`${s.url}?cursor=10`, 400],
    [`${s.url}?${'wantedCollections=a.b.c&'.repeat(101)}`, 400],
    [`${s.url}?wantedDids=${'a'.repeat(17000)}`, 431],
    [s.url, 403, { origin: 'https://other.example' }]
  ]) {
    const ws = new WebSocket(url, options)
    const [error] = await once(ws, 'error')
    assert.match(error.message, new RegExp(`response: ${status}`))
  }
  const c = await subscribe(t, s.url)
  c.ws.close(1000, 'ok')
  const [code, reason] = await c.closed
  assert.equal(code, 1000)
  assert.equal(reason.toString(), 'ok')
  await s.finish()
})

test('stalled handshake times out while an active client receives events', { timeout: 9000 }, async t => {
  const s = await server(t)
  const socket = connect(Number(new URL(s.url).port), '127.0.0.1')
  t.after(() => socket.destroy())
  const closed = once(socket, 'close')
  socket.write('GET /subscribe HTTP/1.1\r\n')
  const c = await subscribe(t, s.url)
  const line = JSON.stringify(commit(bob, like))
  s.stdin.write(line + '\n')
  await once(c.ws, 'message')
  assert.deepEqual(c.messages, [line])
  await closed
  await s.finish()
  await c.closed
})

test('connection limit and slot reuse', { timeout: 8000 }, async t => {
  const s = await server(t, '--limit', '32')
  const clients = []
  for (let i = 0; i < 32; i++) clients.push(await subscribe(t, s.url))
  const extra = new WebSocket(s.url)
  const [error] = await once(extra, 'error')
  assert.match(error.message, /503|ECONNRESET|socket hang up/)
  clients[12].ws.close()
  await clients[12].closed
  const fresh = await subscribe(t, s.url)
  const line = JSON.stringify(commit(alice, post))
  await s.finish(line)
  await Promise.all([...clients, fresh].map(c => c.closed))
  for (const c of [...clients, fresh]) assert.deepEqual(c.messages, c === clients[12] ? [] : [line])
})

for (const filtered of [false, true]) {
  test(`paused consumer is evicted while a healthy reader receives every ${filtered ? 'matching ' : ''}message`, { timeout: 15000 }, async t => {
    const s = await server(t)
    const url = filtered ? `${s.url}?wantedCollections=${post}&wantedDids=${alice}` : s.url
    const slow = await subscribe(t, url)
    slow.ws.pause()
    const fast = await subscribe(t, url)
    const line = JSON.stringify(commit(alice, post, 'x'.repeat(48 * 1024)))
    const skip = filtered ? JSON.stringify(commit(alice, like)) + '\n' : ''
    for (let i = 0; i < 256; i++) {
      const next = once(fast.ws, 'message')
      s.stdin.write(skip + line + '\n')
      await next
    }
    const log = await s.finish()
    await fast.closed
    assert.equal(fast.messages.length, 256)
    assert(fast.messages.every(message => message === line))
    assert.match(log, filtered ? /events=512 skipped=0 slow=1/ : /events=256 skipped=0 slow=1/)
    slow.ws.resume()
    assert.equal((await slow.closed)[0], 1006)
  })
}

function history(t) {
  const dir = mkdtempSync(join(tmpdir(), 'bloodstream-'))
  t.after(() => rmSync(dir, {recursive:true,force:true}))
  return join(dir, 'history.bstream')
}
function row(seq, collection = post, extra = '') {
  return JSON.stringify({$type:'message',payload:{$type:'network.bsky.jetstream.subscribeEvents#commit',
    did: alice,seq,collection,operation:'create',record:{seq:999,text:extra}}})
}

test('shared live batches preserve order alongside filtered and temporarily paused readers', {timeout:15000}, async t => {
  const s = await server(t, '--v2', '--archive', history(t))
  const a = await subscribe(t, s.url)
  const b = await subscribe(t, s.url)
  const paused = await subscribe(t, s.url)
  const selected = await subscribe(t, `${s.url}?collections=${post}`)
  paused.ws.pause()
  const items = Array.from({length:96}, (_,i) => row(i+1, i%2 ? post : like, 'x'.repeat(32768)))
  const drained = new Promise(resolve => a.ws.on('message', () => {
    if (a.messages.length === items.length) resolve()
  }))
  s.stdin.write(items.join('\n')+'\n')
  await drained
  paused.ws.resume()
  const tail = [row(97),row(98,like)]
  await s.finish(tail.join('\n'))
  const expected = items.concat(tail)
  for (const c of [a,b,paused,selected]) {
    assert.equal((await c.closed)[0],1000)
    assert.deepEqual(c.messages,c === selected ? expected.filter(x=>JSON.parse(x).payload.collection===post) : expected)
  }
})

test('exclusive archive, torn tail, replay across restart, inclusive filter and live handoff', {timeout: 15000}, async t => {
  const file = history(t)
  const opts = ['--v2','--archive',file]
  const s = await server(t, ...opts)
  const run = () => spawnSync('./target/fanout', [...opts,'--port','0'], {cwd:import.meta.dirname,input:''})
  assert.equal(run().status, 1)
  const input = Array.from({length:320}, (_,i) => row(i+1,i%2 ? post : like))
  await s.finish(input.join('\n')+'\n')
  // Independently reconstruct the original record format. Reader and writer
  // changing in lockstep must not silently change existing archives.
  const bytes = [Buffer.from('BLDSTRM2')]
  for (const [i,line] of input.entries()) {
    const header = Buffer.alloc(16)
    const payload = Buffer.from(line)
    header.writeUInt32BE(payload.length,0)
    header.writeUInt32BE(0xffffffff-payload.length,4)
    header.writeBigUInt64BE(BigInt(i+1),8)
    bytes.push(header,payload,createHash('sha256').update(payload).digest())
  }
  assert(readFileSync(file).equals(Buffer.concat(bytes)))
  appendFileSync(file, Buffer.alloc(7))
  const second = await server(t,...opts)
  const c = await subscribe(t,`${second.url}?cursor=30&collections=${post}`)
  await second.finish(row(1))
  await c.closed
  assert.deepEqual(c.messages, [...input.filter((_,i)=>i>=29 && i%2),row(321)])
  // Simulate a crash after writing the header and payload, during the digest.
  const complete = readFileSync(file)
  writeFileSync(file,complete.subarray(0,-12))
  const third = await server(t,...opts)
  const resumed = await subscribe(t,`${third.url}?cursor=320`)
  const tail = await subscribe(t,`${third.url}?cursor=321`)
  for (const q of ['cursor=322','cursor=1&cursor=2','cursor=-1']) {
    const bad = new WebSocket(`${third.url}?${q}`)
    assert.match((await once(bad,'error'))[0].message,/400/)
  }
  await third.finish(row(1,post,'replacement')+'\n'+row(2))
  await Promise.all([resumed.closed,tail.closed])
  assert.deepEqual(tail.messages,[row(321,post,'replacement'),row(322)])
  assert.deepEqual(resumed.messages,[input[319],...tail.messages])
  const buf = readFileSync(file)
  buf[80] ^= 1
  writeFileSync(file, buf)
  assert.equal(run().status, 1)
  assert.deepEqual(readFileSync(file),buf)
})

test('relative archive creation, private permissions and unsafe path rejection', t => {
  const file = history(t)
  const run = path => spawnSync(join(import.meta.dirname,'target/fanout'),
    ['--v2','--port','0','--archive',path],{cwd:dirname(file),input:row(1),timeout:3000})
  const ok = run('history.bstream')
  assert.equal(ok.status,0,ok.stderr.toString())
  assert.equal(statSync(file).mode & 0o077,0)
  const previous = readFileSync(file)
  symlinkSync(file,file+'.link')
  for (const path of [file+'.link',file+'/',dirname(file),'/dev/null', 'missing/subdir/data']) {
    assert.equal(run(path).status,1,path)
  }
  assert.equal(run('').status,2)
  assert.deepEqual(readFileSync(file),previous)
})

test('the last observed live event survives abrupt process termination', {timeout:10000}, async t => {
  const file = history(t)
  const opts = ['--v2','--archive',file]
  const first = await server(t,...opts)
  const live = await subscribe(t,first.url)
  const url = `${first.url}?collections=${post}&kinds=commit`
  const selected = await subscribe(t,url)
  const twin = await subscribe(t,url)
  const observed = Promise.all([live, selected, twin].map(c => once(c.ws, 'message')))
  first.stdin.write(row(50)+'\n')
  await observed
  await first.crash()
  for (const c of [live, selected, twin]) {
    await c.closed
    assert.deepEqual(c.messages,[row(1)])
  }

  const second = await server(t,...opts)
  const replay = await subscribe(t,second.url+'?cursor=1')
  await second.finish(row(1,like))
  await replay.closed
  assert.deepEqual(replay.messages,[row(1),row(2,like)])
})

const dictionary = join(import.meta.dirname,'../target/v2.zdict')
test('dictionary download, unknown ID rejection, independent Zstd decode for live and replay',
  {timeout: 12000, skip:!existsSync(dictionary)}, async t => {
    const file = history(t)
    const d = readFileSync(dictionary)
    const id = d.readUInt32LE(4)
    const s = await server(t, '--v2','--archive',file,'--dictionary',dictionary)
    const url = new URL('/xrpc/network.bsky.jetstream.getZstdDictionary',s.url.replace('ws:', 'http:'))
    const res = await fetch(url)
    assert.equal(res.headers.get('x-zstd-dictionary-id'), String(id))
    assert.deepEqual(Buffer.from(await res.arrayBuffer()),d)
    const bad = new WebSocket(s.url+'?zstdDictionary=1')
    assert.match((await once(bad,'error'))[0].message,/400/)
    const all = await subscribe(t, s.url)
    const query = `?zstdDictionary=${id}`
    async function binary(q) {
      const ws = new WebSocket(s.url + q)
      const data = []
      ws.on('message',(bytes,isBinary)=>{ assert(isBinary); data.push(bytes) })
      await once(ws,'open')
      return {data, closed: once(ws,'close')}
    }
    const live = await binary(query)
    const posts = query + `&collections=${post}`
    const a = await binary(posts)
    const text = await subscribe(t, `${s.url}?collections=${post}`)
    const b = await binary(posts)
    s.stdin.write(row(100,post,'hello'.repeat(1000))+'\n')
    await once(all.ws,'message')
    const replay = await binary(query+'&cursor=1')
    const filteredReplay = await binary(posts+'&cursor=1')
    await s.finish([row(101,like),row(102),row(103,like),row(104)].join('\n')+'\n')
    await Promise.all([all,live,replay,a,b,text,filteredReplay].map(c=>c.closed))
    assert.deepEqual(live.data,replay.data)
    assert.equal(live.data.length,5)
    assert.deepEqual(text.messages,[0,2,4].map(i=>all.messages[i]))
    for (const c of [a,b,filteredReplay]) assert.deepEqual(c.data,[0,2,4].map(i=>live.data[i]))
    // libzstd is an independent test oracle; the server uses Blood's std.compress.zstd.
    for (const [i, frame] of live.data.entries()) {
      const result = spawnSync('zstd',['-dc','-D',dictionary],{input:frame})
      assert.equal(result.status,0,result.stderr.toString())
      assert.equal(result.stdout.toString(),all.messages[i])
    }
  })
