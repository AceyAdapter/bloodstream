import { once } from 'node:events'

export const endpoint = 'wss://bsky.network/xrpc/com.atproto.sync.subscribeRepos'

export function frame(payload) {
  if (!payload.length || payload.length > 4 * 1024 * 1024) throw Error('Invalid message size')
  const result = Buffer.allocUnsafe(4 + payload.length)
  result.writeUInt32BE(payload.length)
  result.set(payload, 4)
  return result
}

// Finite sample, one connection. Stop on slow output instead of dropping events.
export async function sample(count, receive) {
  if (!Number.isSafeInteger(count) || count < 1 || count > 100000) throw Error('Expected 1–100000 events')
  const socket = new WebSocket(endpoint)
  socket.binaryType = 'arraybuffer'
  try {
    await new Promise((resolve, reject) => {
      const timeout = setTimeout(() => finish(Error('Firehose timed out')), 120000)
      const finish = error => {
        clearTimeout(timeout)
        socket.onmessage = null
        if (error) reject(error)
        else resolve()
      }
      socket.onerror = e => finish(Error(e.message))
      socket.onclose = e => finish(Error(`Early close ${e.code}: ${count} events remaining`))
      socket.onmessage = ({data}) => {
        try {
          if (!(data instanceof ArrayBuffer)) throw Error('Expected binary message')
          receive(frame(Buffer.from(data)))
          if (--count === 0) finish()
        } catch (error) { finish(error) }
      }
    })
  } finally { socket.close() }
}

if (import.meta.main) {
  if (process.stdout.isTTY) throw Error('Pipe the binary output to target/sieve')
  await sample(Number(process.argv[2] ?? 2000), bytes => {
    if (process.stdout.writableLength > 8 * 1024 * 1024) throw Error('Output too slow')
    process.stdout.write(bytes)
  })
  if (process.stdout.writableNeedDrain) await once(process.stdout, 'drain')
}
