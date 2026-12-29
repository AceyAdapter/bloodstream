// Prepare a private replay directory for a short, consecutive relay sample.
// Fetch each public PLC document once, serially. No PDS requests or redirects.
import {readFileSync, writeFileSync, existsSync} from 'node:fs'
import {join} from 'node:path'
import {setTimeout as delay} from 'node:timers/promises'
import assert from 'node:assert/strict'
import {decodeAll} from '@atproto/lex-cbor'

const [dir, size='256'] = process.argv.slice(2)
const n = Number(size)
assert(dir && Number.isInteger(n) && n>=1 && n<=256, 'usage: node server/capture-keys.mjs PRIVATE_DIR [1-256]')
const input = readFileSync(join(dir,'live.frames'))
const ids = new Set()
let at = 0, last
for (let i=0; i<n; i++) {
  const end = at+4+input.readUInt32BE(at)
  assert(end<=input.length)
  const [header,body] = decodeAll(input.subarray(at+4,end))
  assert(header.t==='#commit' && /^did:plc:[a-z2-7]{24}$/.test(body.repo) &&
    body.ops?.length && Number.isSafeInteger(body.seq),`unsupported frame ${i+1}`)
  assert(last===undefined || body.seq===last+1,`sequence gap at frame ${i+1}`)
  last=body.seq
  ids.add(body.repo)
  at = end
}
for (const did of ids) {
  const file = join(dir,did)
  if (existsSync(file)) {
    assert(JSON.parse(readFileSync(file)).id===did)
    continue
  }
  await delay(250)
  const res = await fetch(`https://plc.directory/${did}`,{redirect:'error',signal:AbortSignal.timeout(10000)})
  assert(res.ok,`PLC HTTP ${res.status}`)
  const doc = await res.json()
  assert(doc.id===did)
  // Keep keys untouched, prevent replay servers from contacting real PDSes.
  doc.service = [{id:'#atproto_pds',type:'AtprotoPersonalDataServer',serviceEndpoint:'http://127.0.0.1:1'}]
  writeFileSync(file,JSON.stringify(doc),{mode:0o600,flag:'wx'})
}
writeFileSync(join(dir,'captured.frames'),input.subarray(0,at),{mode:0o600,flag:'wx'})
console.log(`${n} consecutive commits, ${ids.size} PLC documents`)
