// Load generation is separate from the servers. Each client checks unique
// signed-record keys, the expected CID and monotonically increasing local seq.
import { parentPort, workerData } from 'node:worker_threads'
import WebSocket from 'ws'
import { once } from 'node:events'
const {url, count, cids, sent, latency, reference, keys} = workerData
const rows = []
if (reference) {
  const buf = Buffer.from(reference)
  let start = 0
  for (let i=0; i<cids.length; i++) {
    const end = buf.indexOf(10,start)
    if (end<=start) throw Error('invalid reference frame')
    rows.push(buf.subarray(start,end))
    start = end+1
  }
  if (start!==buf.length) throw Error('extra reference data')
}
const sockets = []
let done = 0
let bytes = 0
let last = 0
let finished = false
async function connect(index) {
  const ws = new WebSocket(url, {perMessageDeflate: false, handshakeTimeout: 12000})
  sockets.push(ws)
  const seen = new Uint8Array(cids.length)
  let received = 0
  let prev = 0
  ws.on('message', (data,binary) => {
    const now = Number(process.hrtime.bigint())
    if (binary) throw Error('expected a text frame')
    let id = received
    if (reference) {
      if (!sent[id] || !data.equals(rows[id])) throw Error(`wrong payload at ${id}`)
    } else {
      const p = JSON.parse(data).payload
      if (keys) id = keys.get(JSON.stringify([p.did,p.rev,p.operation,p.collection,p.rkey]))
      else {
        id = Number(p.rkey.slice(2))
        if (p.operation !== 'create' || !/^bs\d{8}$/.test(p.rkey)) throw Error('unexpected simulator operation')
      }
      if (seen[id] !== 0 ||
          cids[id] !== p.cid || !(p.seq > prev) || !sent[id]) throw Error(`invalid event ${id} after ${received}`)
      seen[id] = 1
      prev = p.seq
    }
    latency[index * cids.length + id] = (now - sent[id]) / 1e6
    last = now
    bytes += data.length
    if (++received === cids.length && ++done === count) parentPort.postMessage({last, bytes})
  })
  ws.on('close', code => {
    if (!finished && received !== cids.length) throw Error(`close ${code}: ${received}/${cids.length}`)
  })
  await once(ws, 'open')
}
for (let i = 0; i < count; i += 20) {
  await Promise.all(Array.from({length: Math.min(20, count - i)}, (_, j) => connect(i + j)))
}
parentPort.on('message', () => {
  finished = true
  sockets.forEach(s => s.terminate())
  parentPort.close()
})
parentPort.postMessage('ready')
