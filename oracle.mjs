// Independent replay oracle: use the IPLD CAR reader and AT Protocol codecs.
// Fail without printing user records from the capture.
import { readFileSync } from 'node:fs'
import { isDeepStrictEqual } from 'node:util'
import { CarBufferReader } from '@ipld/car'
import { decode, decodeAll } from '@atproto/lex-cbor'
import { lexToJson } from '@atproto/lex-json'
import { createHash } from 'node:crypto'
import { run } from './verify.mjs'

export function *expectedEvents(input) {
  for (let at = 0; at < input.length;) {
    const end = at + 4 + input.readUInt32BE(at)
    if (end > input.length) throw Error(`Truncated input at ${at}`)
    const [header, body, extra] = decodeAll(input.subarray(at + 4, end))
    if (extra !== undefined || header.op !== 1) throw Error(`Unsupported message at ${at}`)
    const kind = header.t.slice(1)
    at = end
    const common = {kind, did: body.repo ?? body.did, time: body.time, relaySeq: body.seq}
    if (kind !== 'commit') {
      yield {...common, event: lexToJson(body)}
      continue
    }
    let reader
    for (const {action, path, cid} of body.ops) {
      const [collection, rkey] = path.split('/')
      const event = {rev: body.rev, operation: action, collection, rkey}
      if (action !== 'delete') {
        reader ??= CarBufferReader.fromBytes(body.blocks)
        const block = reader.get(cid)
        if (!block) throw Error(`Missing CAR block at seq ${body.seq}`)
        event.cid = cid.toString()
        event.record = lexToJson(decode(block.bytes))
      }
      yield {...common, event}
    }
  }
}

// Rebuild the complete v2 message from independent AT Protocol decoders.
// Callers supply the local event number, not the relay frame sequence.
export function expectedMessage({kind, did, time, event}, seq) {
  const micros = (time.match(/\.(\d+)/)?.[1] ?? '').padEnd(6, '0').slice(3, 6)
  const utc = new Date(time).toISOString().slice(0, -1) + micros + 'Z'
  const payload = {$type: `network.bsky.jetstream.subscribeEvents#${kind}`, seq, did, time: utc, witnessedAt: utc,
    ...(kind === 'commit' ? event : {[kind]: event})}
  return {$type: 'message', payload}
}

export function verifyReplay(input) {
  const current = run(input, ['events']).toString().trimEnd().split('\n')
  const legacy = run(input, ['events', '--legacy']).toString().trimEnd().split('\n')
  let n = 0, v1 = 0, first, last, frames = 0
  const counts = {}
  for (let i = 0; i < input.length; i += 4 + input.readUInt32BE(i)) frames++
  for (const item of expectedEvents(input)) {
    const {kind, did, time, event, relaySeq} = item
    const key = kind === 'commit' ? event.operation : kind
    counts[key] = (counts[key] ?? 0) + 1
    first ??= relaySeq
    last = relaySeq
    const actual = JSON.parse(current[n++])
    const micros = Number((time.match(/\.(\d+)/)?.[1] ?? '').padEnd(6, '0').slice(3, 6))
    if (!isDeepStrictEqual(actual, expectedMessage(item, n))) throw Error(`V2 mismatch at ${n}, ${kind}`)
    if (kind === 'sync') continue
    const time_us = Date.parse(time) * 1000 + micros
    if (!isDeepStrictEqual(JSON.parse(legacy[v1++]), {did, kind, time_us, cursor: n, [kind]: event})) {
      throw Error(`Legacy mismatch at ${v1}, ${kind}`)
    }
  }
  if (n !== current.length || v1 !== legacy.length) throw Error('Wrong event count')
  return {sha256: createHash('sha256').update(input).digest('hex'), bytes: input.length,
    first, last, frames, counts, v2_matched: n, legacy_matched: v1}
}

if (import.meta.main) console.log(JSON.stringify(verifyReplay(readFileSync(process.argv[2])), null, 2))
