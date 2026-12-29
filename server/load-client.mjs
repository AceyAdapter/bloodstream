// Load generation is separate from the servers. Each client checks unique
// signed-record keys, the expected CID and monotonically increasing local seq.
import { parentPort, workerData } from 'node:worker_threads'
import WebSocket from 'ws'
import { once } from 'node:events'
const {url, count, cids, sent, latency} = workerData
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
  ws.on('message', data => {
    const now = Number(process.hrtime.bigint())
    const p = JSON.parse(data).payload
    const id = Number(p.rkey.slice(2))
    if (p.operation !== 'create' || !/^bs\d{8}$/.test(p.rkey) || seen[id] !== 0 ||
        cids[id] !== p.cid || !(p.seq > prev) || !sent[id]) throw Error(`invalid event ${id} after ${received}`)
    seen[id] = 1
    prev = p.seq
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
