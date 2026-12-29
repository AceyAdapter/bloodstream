// Independent reader for the integration checks. Include the raw bytes so
// tests can compare the persisted messages with what subscribers received.
import assert from 'node:assert/strict'
import {createHash} from 'node:crypto'
import {readFileSync} from 'node:fs'

export function* archiveRows(file) {
  const data=readFileSync(file)
  assert(data.subarray(0,8).equals(Buffer.from('BLDSTRM2')))
  yield* rows(data.subarray(8),0)
}

function* rows(data,seq) {
  for (let i=0;i<data.length;) {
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

const digest=(...parts)=>parts.reduce((hash,bytes)=>hash.update(bytes),createHash('sha256')).digest()

// Decode all transaction fields independently from the Blood reader. Only
// test archives go through this in-memory reader.
export function readJournal(file,source) {
  const data=readFileSync(file)
  assert.equal(data.subarray(0,8).toString(),'BLDSTRM3')
  assert(data.subarray(8,40).equals(digest(source)))
  let chain=digest(data.subarray(0,40)),seq=0,last=0
  const transactions=[]
  for(let i=40;i<data.length;) {
    const n=data.readUInt32BE(i)
    assert.equal(n+data.readUInt32BE(i+4),0xffffffff)
    assert(n>=66 && i+n<=data.length)
    const trailer=i+n-32
    chain=digest(chain,data.subarray(i,trailer))
    assert(chain.equals(data.subarray(trailer,i+n)))
    assert.equal(data.readBigUInt64BE(i+8),BigInt(seq+1))
    const end=i+16+data.readUInt32BE(i+16)
    assert(end>i+33 && end<=trailer)
    const position=Number(data.readBigUInt64BE(i+20))
    const count=data.readUInt32BE(i+28),kind=data[i+32]
    assert(Number.isSafeInteger(position) && position>0 && (kind===8?position===last:position>last))
    const repair=kind===6||kind===8
    assert(repair?count>=1 && count<=32768:kind===7?count===0:kind>=1 && kind<=5 && count<=200 && (kind===1 || count===1))
    const head=kind===1||repair
    const off=kind===7?end-49:head?end-85:end
    const did=data.subarray(i+33,kind===8?off-8:off).toString()
    const rev=off===end?null:data.subarray(off,off+13).toString()
    const root=head?data.subarray(end-72,end-36):null
    const commit=head||kind===7?data.subarray(end-36,end):null
    const events=[...rows(data.subarray(end,trailer),seq)]
    assert.equal(events.length,count)
    for(const [index,{payload:p}] of events.entries()) {
      assert.equal(p.did,did)
      assert.equal(p.$type.split('#').at(-1),repair?(index?'commit':'sync'):['','commit','identity','account','account','sync'][kind])
      if(head) assert.equal(repair&&!index?p.sync.rev:p.rev,rev)
      assert.deepEqual(p.bloodstreamBackfill,repair?{index,records:count-1}:undefined)
      if(repair&&index) assert.equal(p.operation,'create')
      if(kind===8&&!index) {
        assert.equal(p.bloodstreamRecovery,true)
        assert.equal(BigInt(p.sync.seq),data.readBigUInt64BE(off-8))
      }
    }
    transactions.push({start:i,end:i+n,position,kind,did,rev,root,commit,events})
    last=position
    seq+=count
    i+=n
  }
  return transactions
}
