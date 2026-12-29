// Independent reader for the integration checks. Include the raw bytes so
// tests can compare the persisted messages with what subscribers received.
import assert from 'node:assert/strict'
import {createHash} from 'node:crypto'
import {readFileSync} from 'node:fs'

export function* archiveRows(file) {
  const data=readFileSync(file)
  assert(data.subarray(0,8).equals(Buffer.from('BLDSTRM2')))
  let seq=0
  for (let i=8;i<data.length;) {
    assert(i+16<=data.length,'partial archive header')
    const len=data.readUInt32BE(i)
    assert(len>0 && len<=1048576 && i+len+48<=data.length,'invalid archive record length')
    assert.equal(len+data.readUInt32BE(i+4),0xffffffff)
    assert.equal(data.readBigUInt64BE(i+8),BigInt(++seq))
    const row=data.subarray(i+16,i+16+len)
    assert(createHash('sha256').update(row).digest().equals(data.subarray(i+16+len,i+48+len)))
    const {payload}=JSON.parse(row)
    assert.equal(payload.seq,seq)
    yield {row,payload}
    i+=len+48
  }
}
