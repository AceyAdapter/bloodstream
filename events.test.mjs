import { test } from 'node:test'
import assert from 'node:assert/strict'
import { CarBufferWriter } from '@ipld/car'
import { cidForLex, encode } from '@atproto/lex-cbor'
import { frame } from './relay.mjs'
import { run } from './verify.mjs'
import { verifyReplay } from './oracle.mjs'

const did = 'did:plc:aaaaaaaaaaaaaaaaaaaaaaaa'
const time = '2026-12-29T03:12:01.567890Z'
const rev = '3lzzzzzzzzzzb'
const post = 'app.bsky.feed.post'
const like = 'app.bsky.feed.like'
const record = {$type: post, text: 'hello 🌤️ "\n\\', nested: [{depth: -5, ok: true, empty: null}]}
const cid = await cidForLex(record)
const second = {$type: like, blob: {ref: cid, bytes: new Uint8Array([1, 2, 3, 4])}}
const other = await cidForLex(second)
const car = CarBufferWriter.createWriter(new ArrayBuffer(4096), {roots: [cid]})
car.write({cid: other, bytes: encode(second)})
car.write({cid, bytes: encode(record)})
const blocks = car.close()
const ops = [
  {action: 'create', path: `${post}/x`, cid},
  {action: 'update', path: `${like}/y`, cid: other},
  {action: 'delete', path: `${post}/z`, cid: null}
]
const message = (kind, data) => frame(Buffer.concat([encode({op: 1, t: `#${kind}`}), encode({time, seq: 42, ...data})]))
const commit = changes => message('commit', {repo: did, rev, blocks, ops, ...changes})

test('both schemas preserve record contents, sync semantics, deletes and controls', () => {
  const result = verifyReplay(Buffer.concat([commit({}), message('identity', {did, handle: 'test.example'}),
    message('account', {did, active: false}), message('sync', {did, rev, blocks})]))
  assert.equal(result.v2_matched, 6)
  assert.equal(result.legacy_matched, 5)
})

test('collection selection is per operation, before CAR lookup', () => {
  const output = run(commit({}), ['events', post]).toString().trim().split('\n').map(JSON.parse)
  assert.deepEqual(output.map(x => [x.payload.seq, x.payload.rkey]), [[1, 'x'], [3, 'z']])
  assert.equal(run(commit({blocks: new Uint8Array()}), ['events', 'other.example.type']).length, 0)
})

test('missing second record never publishes a partial commit; malformed lengths fail closed', () => {
  const missing = CarBufferWriter.createWriter(new ArrayBuffer(4096), {roots: [cid]})
  missing.write({cid, bytes: encode(record)})
  for (const bad of [missing.close(), blocks.subarray(0, -1), new Uint8Array([0xff, 0xff, 0xff, 0xff])]) {
    assert.equal(run(commit({blocks: bad}), ['events'], false).length, 0)
  }
  assert.equal(run(commit({tooBig: true}), ['events'], false).length, 0)
})

test('CID checks cover unreferenced blocks, including commits with only deletes', () => {
  const corrupt = blocks.slice()
  corrupt[corrupt.length - 1] ^= 1
  for (const action of [ops[1], ops[2]]) {
    assert.equal(run(commit({blocks: corrupt, ops: [action]}), ['events'], false).length, 0)
  }
})

test('invalid revision, collection or record key cannot become subscriber data', () => {
  for (const changes of [{rev: 'junk'}, ...['foo/key', 'a.b.-test/key', 'a.b.test/..', 'a.b.test/x/y']
    .map(path => ({ops: [{...ops[0], path}]}))]) {
    assert.equal(run(commit(changes), ['events'], false).length, 0)
  }
})
