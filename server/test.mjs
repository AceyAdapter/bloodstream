import assert from 'node:assert/strict'
import { spawn, spawnSync } from 'node:child_process'
import { mkdtempSync, appendFileSync, readFileSync, writeFileSync, rmSync, existsSync, symlinkSync, statSync, openSync, closeSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { dirname, join } from 'node:path'
import { once } from 'node:events'
import { createHash } from 'node:crypto'
import { connect } from 'node:net'
import { test } from 'node:test'
import WebSocket from 'ws'
import { readJournal } from './archive-check.mjs'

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
  if (args.includes('--verified-source') || args.includes('--new-verified-source')) {
    // Stand in for the verifier accepting the tiny fixture's restored heads.
    child.stdout.resume()
    child.stdin.write(Buffer.of(1))
  }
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

const boundary = Date.UTC(2024, 1, 29) * 1000 + 123456
const stamp = us => new Date(Math.floor(us/1000)).toISOString().slice(0,-1) + String(us%1000).padStart(3,'0') + 'Z'

function witnessed(seq, witnessedAt, collection = post, rev = '3lzzzzzzzzzza') {
  // Both decoys would start replay too early.
  const time = '2025-01-01T00:00:00.000000Z'
  return JSON.stringify({$type:'message',payload:{$type:'network.bsky.jetstream.subscribeEvents#commit',
    did:alice,seq,time,witnessedAt,rev,collection,operation:'create',record:{witnessedAt:time}}})
}

test('timestamp cursor finds the first inclusive witness across ties, regressions and restart', {timeout:10000}, async t => {
  const opts = ['--v2','--archive',history(t)]
  const first = await server(t,...opts)
  const rows = Array.from({length:270}, (_,i) => witnessed(i+1, stamp(boundary-1)))
  const threshold = 1_000_000_000_000_000
  for (const [i,value] of [undefined,null,boundary,'2024-02-30T00:00:00Z',stamp(threshold-1),stamp(threshold)].entries()) {
    rows[i] = witnessed(i+1,value)
  }
  // The next whole block after the tie is older. A binary search over
  // unsorted block maxima or only the final row of each block can miss it.
  rows[63] = witnessed(64,stamp(boundary),like)
  rows[64] = witnessed(65,stamp(boundary),like)
  rows[65] = witnessed(66,undefined)
  rows[239] = witnessed(240,stamp(boundary))
  rows[254] = witnessed(255,'2024-02-29T01:00:00.123457999+01:00')
  rows[267] = witnessed(268,stamp(boundary+4))
  await first.finish(rows.join('\n'))

  const s = await server(t,...opts)
  const readers = []
  for (const [cursor,start] of [[0,1],[threshold,6],[boundary-1,7],[boundary,64],
    [boundary+1,255],[boundary+2,268],[boundary+4,268],[rows.length+1,271],['9223372036854775807',271]]) {
    readers.push([await subscribe(t,`${s.url}?cursor=${cursor}`),start])
  }
  const selected = await subscribe(t,`${s.url}?collections=${post}&cursor=${boundary}&kinds=commit&dids=${alice}`)
  const ahead = await subscribe(t,`${s.url}?cursor=${boundary+5}`)
  rows.push(witnessed(271,undefined))
  await s.finish(rows.at(-1))
  for (const [c,start] of [...readers,[selected,66],[ahead,272]]) {
    assert.equal((await c.closed)[0],1000)
    assert.deepEqual(c.messages,rows.slice(start-1))
  }
})

test('timestamp cursor waits at an empty or delayed tip, unlocks before filters and joins live delivery',
  {timeout:8000}, async t => {
    const s = await server(t,'--v2','--archive',history(t))
    const url = `${s.url}?cursor=${boundary}`
    const all = await subscribe(t,s.url)
    const early = await subscribe(t,url)
    const selected = await subscribe(t,url+`&collections=${post}`)
    const rows = [witnessed(1,stamp(boundary-1)),witnessed(2,undefined),
      witnessed(3,stamp(boundary),like),witnessed(4,stamp(boundary-20)),witnessed(5,null)]
    const observed = once(all.ws,'message')
    s.stdin.write(rows[0]+'\n')
    await observed
    const delayed = await subscribe(t,url)
    const reached = once(selected.ws,'message')
    s.stdin.write(rows.slice(1,4).join('\n')+'\n')
    await reached
    const replay = await subscribe(t,url)
    await s.finish(rows[4])
    for (const [c,start] of [[all,1],[early,3],[delayed,3],[replay,3],[selected,4]]) {
      assert.equal((await c.closed)[0],1000)
      assert.deepEqual(c.messages,rows.slice(start-1))
    }
  })

test('timestamp cursor recognizes a control event beyond the nanosecond clock range', {timeout:8000}, async t => {
  const opts = ['--v2','--archive',history(t)]
  const first = await server(t,...opts)
  const rows = [witnessed(1,'0000-01-01T00:00:00.000000Z'),witnessed(2,'2300-02-29T00:00:00Z'),
    JSON.stringify({$type:'message',payload:{$type:'network.bsky.jetstream.subscribeEvents#identity',
      did:bob,seq:3,witnessedAt:'9999-12-31T23:59:59.999999Z',identity:{}}}),
    witnessed(4,stamp(boundary-1))]
  await first.finish(rows.join('\n'))
  const s = await server(t,...opts)
  const url = `${s.url}?cursor=${boundary}`
  const all = await subscribe(t,url)
  const selected = await subscribe(t,url+`&kinds=commit&dids=${alice}`)
  await s.finish()
  await Promise.all([all.closed,selected.closed])
  assert.deepEqual(all.messages,rows.slice(2))
  assert.deepEqual(selected.messages,rows.slice(3))
})

test('timestamp cursor rejects malformed, repeated and overflowing cursors before upgrade', {timeout:8000}, async t => {
  const s = await server(t,'--v2','--archive',history(t))
  for (const value of ['', '-1', '1e15', '2', '999999999999999', '9223372036854775808', '18446744073709551616',
    `${boundary}&cursor=0`, `1&cursor=${boundary}`, `9223372036854775807&cursor=${boundary}`]) {
    const ws = new WebSocket(`${s.url}?cursor=${value}`)
    assert.match((await once(ws,'error'))[0].message,/response: 400/)
  }
  await s.finish()
  for (const opts of [[],['--v2']]) {
    const live = await server(t,...opts)
    const ws = new WebSocket(`${live.url}?cursor=${boundary}`)
    assert.match((await once(ws,'error'))[0].message,/response: 400/)
    await live.finish()
  }
})

test('timestamp cursor on BLDSTRM3 follows local rows across empty and multi-row transactions', {timeout:8000}, async t => {
  const file = history(t)
  const source = 'ws://127.0.0.1:1/xrpc/com.atproto.sync.subscribeRepos'
  const opts = ['--v2','--archive',file]
  const rows = []
  // Construct the verifier pipe protocol locally. Each relay frame has
  // one head update, and each operation within it shares the same witness.
  function packet(position,count,us) {
    const rev = `3lzzzzzzzzzz${'abcde'[position-100]}`
    const header = Buffer.alloc(21)
    const head = Buffer.concat([Buffer.from(alice+rev),Buffer.alloc(72)])
    const start = rows.length
    for (let i=0; i<count; i++) rows.push(witnessed(rows.length+1,stamp(us),post,rev))
    const lines = Buffer.from(rows.slice(start).map(line => line+'\n').join(''))
    header.writeUInt32BE(header.length+head.length+lines.length)
    header.writeUInt32BE(17+head.length,4)
    header.writeBigUInt64BE(BigInt(position),8)
    header.writeUInt32BE(count,16)
    header[20] = 1
    return Buffer.concat([header,head,lines])
  }
  const s = await server(t,...opts,'--new-verified-source',source)
  const waiting = await subscribe(t,`${s.url}?cursor=${boundary}`)
  await s.finish(Buffer.concat([packet(100,0),packet(101,63,boundary-1),packet(102,2,boundary),packet(103,1,boundary-2)]))
  assert.equal((await waiting.closed)[0],1000)
  assert.deepEqual(waiting.messages,rows.slice(63))
  const resumed = await server(t,...opts,'--verified-source',source)
  const replay = await subscribe(t,`${resumed.url}?cursor=${boundary}`)
  const tail = await subscribe(t,`${resumed.url}?cursor=${boundary+1}`)
  await resumed.finish(packet(104,1,boundary+1))
  assert.equal((await replay.closed)[0],1000)
  assert.equal((await tail.closed)[0],1000)
  assert.deepEqual(replay.messages,rows.slice(63))
  assert.deepEqual(tail.messages,[rows.at(-1)])
  assert.deepEqual(readJournal(file,source).flatMap(tx=>tx.events.map(e=>e.row.toString())),rows)
})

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

test('batched and direct archive writes preserve deep records and the valid prefix on bad input', {timeout:10000}, async t => {
  const file=history(t)
  const opts=['--v2','--archive',file]
  const leaf=Array.from({length:126}).reduce(v=>[v],{$bytes:'AQ'})
  const input=[row(1),row(2,post,leaf),row(3,post,'x'.repeat(65536)),row(4),row(5)]
  const failed=spawnSync('./target/fanout',[...opts,'--port','0'],{
    cwd:import.meta.dirname,input:input.join('\n')+'\n{invalid}\n'+row(6)+'\n',timeout:3000
  })
  assert.equal(failed.status,1,failed.stderr.toString())
  const resumed=await server(t,...opts)
  const reader=await subscribe(t,resumed.url+'?cursor=1')
  await resumed.finish(row(1))
  await reader.closed
  assert.deepEqual(reader.messages,[...input,row(6)])
  // Valid JSON can still have a missing or misplaced envelope sequence.
  // A regular file delivers both lines in one read, deterministically.
  const source=join(dirname(file),'lines')
  for(const invalid of [' '+row(8),row(8).replace('"seq":8,','')]) {
    const target=history(t)
    writeFileSync(source,row(1)+'\n'+invalid+'\n')
    const fd=openSync(source,'r')
    try {
      const error=spawnSync('./target/fanout',['--v2','--archive',target,'--port','0'],{
        cwd:import.meta.dirname,stdio:[fd,'pipe','pipe'],timeout:3000
      })
      assert.equal(error.status,1,error.stderr.toString())
      const saved=readFileSync(target)
      assert.equal(saved.length,8+48+Buffer.byteLength(row(1)))
      assert.equal(saved.subarray(24,-32).toString(),row(1))
    } finally { closeSync(fd) }
  }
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
    const first = JSON.parse(row(100,post,'hello'.repeat(1000)))
    first.payload.witnessedAt = stamp(boundary)
    s.stdin.write(JSON.stringify(first)+'\n')
    await once(all.ws,'message')
    const replay = await binary(query+'&cursor=1')
    const filteredReplay = await binary(posts+'&cursor=1')
    const timestampReplay = await binary(posts+`&cursor=${boundary}`)
    await s.finish([row(101,like),row(102),row(103,like),row(104)].join('\n')+'\n')
    await Promise.all([all,live,replay,a,b,text,filteredReplay,timestampReplay].map(c=>c.closed))
    assert.deepEqual(live.data,replay.data)
    assert.equal(live.data.length,5)
    assert.deepEqual(text.messages,[0,2,4].map(i=>all.messages[i]))
    for (const c of [a,b,filteredReplay,timestampReplay]) assert.deepEqual(c.data,[0,2,4].map(i=>live.data[i]))
    // libzstd is an independent test oracle; the server uses Blood's std.compress.zstd.
    for (const [i, frame] of live.data.entries()) {
      const result = spawnSync('zstd',['-dc','-D',dictionary],{input:frame})
      assert.equal(result.status,0,result.stderr.toString())
      assert.equal(result.stdout.toString(),all.messages[i])
    }
  })
