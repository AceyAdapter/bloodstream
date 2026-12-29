import { test } from 'node:test'
import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { once } from 'node:events'
import { setImmediate } from 'node:timers/promises'
import { encode, cidForLex } from '@atproto/lex-cbor'
import { frame } from './relay.mjs'
import { run, reference, verify } from './verify.mjs'

const post = 'app.bsky.feed.post', like = 'app.bsky.feed.like'
const cid = await cidForLex({test: true})
const op = (collection, action = 'create') => ({
  path: `${collection}/abc123`, action, cid: action === 'delete' ? null : cid
})
const message = (t, body) => frame(Buffer.concat([encode(t ? {op: 1, t} : {op: -1}), encode(body)]))
const seq = 36961116527
const commit = (ops, overrides) => message('#commit', {
  seq, ops, repo: 'did:plc:aaaaaaaaaaaaaaaaaaaaaaaa', since: '3lzzzzzzzzzza', rev: '3lzzzzzzzzzzb',
  blocks: new Uint8Array(4096), commit: cid, prevData: cid, blobs: [], rebase: false,
  tooBig: false, time: '2026-12-29T00:00:00.000Z', ...overrides
})
const args = ['filter', post]
const match = commit([op(post)])
const miss = commit([op(like)])

test('the common wire layout takes the specialized path, including misses', () => {
  const input = Buffer.concat([match, miss])
  assert.equal(JSON.parse(run(input, ['stats', post])).specialized, 2)
  assert(run(input, args).equals(match))
})

test('exact names, mixed commits, edge lengths, opaque CAR, passthrough and deletes', () => {
  const frames = [match, miss, commit([]), commit([op(post + 'script')]),
    commit([op(like), op(post, 'delete')]), commit([op(post, 'update')]),
    commit([op(like)], {blocks: match}), commit([], {tooBig: true}),
    commit([op(post)], {seq: 3, since: null}), commit([op(post)], {extra: ['forward', 1]}),
    commit(Array.from({length: 200}, () => op(post))), commit([op(post)], {blocks: new Uint8Array(2000000)}),
    message('#identity', {seq}), message('#sync', {seq}), message('#account', {seq}),
    message('#info', {name: 'OutdatedCursor'}), message('#future', {}), message(null, {error: 'FutureCursor'})]
  for (const collection of [post, like, 'app.bsky.feed', 'org.example.absent']) {
    verify(Buffer.concat(frames), collection, reference(frames, collection))
  }
})

test('short reads and coalesced frames preserve order and bytes', async () => {
  const child = spawn('./target/sieve', args)
  const done = once(child, 'close')
  const data = []
  child.stdout.on('data', chunk => data.push(chunk))
  const bytes = Buffer.concat([miss, match, miss, match])
  for (let at = 0; at < bytes.length; at += 37) {
    child.stdin.write(bytes.subarray(at, at + 37))
    await setImmediate()
  }
  child.stdin.end()
  assert.equal((await done)[0], 0)
  assert(Buffer.concat(data).equals(Buffer.concat([match, match])))
})

test('refuses bad framing, CBOR, routing fields and excessive operation counts', () => {
  const invalid = [Buffer.alloc(4), Buffer.alloc(4, 255), match.subarray(0, 2), match.subarray(0, -1),
    frame(match.subarray(4, -1)), frame(Buffer.concat([match.subarray(4), Buffer.from([0])])),
    frame(Buffer.from([0xff])), commit([{path: 5}]), commit([{}]), message('#commit', {seq}),
    commit(Array.from({length: 201}, () => op(post)))]
  for (const input of invalid) assert.equal(run(input, args, false).length, 0)
})
