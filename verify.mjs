import { spawnSync } from 'node:child_process'
import { decodeAll } from '@atproto/lex-cbor'
import assert from 'node:assert/strict'

export function run(input, args, success = true) {
  const { stdout, stderr, status, error } = spawnSync('./target/sieve', args, {
    input, maxBuffer: 256 * 1024 * 1024, timeout: 30000
  })
  if (error) throw error
  assert.equal(status, success ? 0 : 1, stderr.toString())
  return stdout
}

export function reference(frames, collection) {
  const selected = []
  let controls = 0, last_seq = 0
  const prefix = collection + '/'
  for (const framed of frames) {
    const [header, body, extra] = decodeAll(framed.subarray(4))
    assert.equal(extra, undefined)
    if (body.seq) last_seq = body.seq
    if (header.op !== 1 || header.t !== '#commit') controls++
    else if (!body.tooBig && !body.ops.some(({path}) => path.startsWith(prefix) && path.length > prefix.length)) continue
    selected.push(framed)
  }
  const output = Buffer.concat(selected)
  const stats = {frames: frames.length, bytes: frames.reduce((n, f) => n + f.length, 0),
    kept: selected.length, kept_bytes: output.length, controls, last_seq}
  return {output, stats}
}

export function verify(input, collection, {output, stats}) {
  for (const flags of [[], ['--full']]) {
    const args = [collection, ...flags]
    const result = run(input, ['filter', ...args])
    assert(result.equals(output), `Different frame bytes from reference: ${args.join(' ')}`)
    const {ns, specialized, ...got} = JSON.parse(run(input, ['stats', ...args]))
    assert.deepEqual(got, stats)
    if (flags.length) assert.equal(specialized, 0)
  }
}
