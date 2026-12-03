import { createCipheriv, createDecipheriv } from 'node:crypto'
import { connect } from 'node:net'
import type { Target } from './multiaddr.ts'
import { dialWebSocket, type Socket, type SocketEvents } from './websocket.ts'

const ALGORITHM = 'chacha20-poly1305'
const TAG_SIZE = 16

export function seal(key: Uint8Array, nonce: Uint8Array, ad: Uint8Array | undefined, plaintext: Uint8Array, output: Uint8Array): void {
  const cipher = createCipheriv(ALGORITHM, key, nonce, { authTagLength: TAG_SIZE })
  if (ad) {
    cipher.setAAD(ad, { plaintextLength: plaintext.length })
  }
  output.set(cipher.update(plaintext))
  cipher.final()
  output.set(cipher.getAuthTag(), plaintext.length)
}

export function open(key: Uint8Array, nonce: Uint8Array, ad: Uint8Array | undefined, ciphertext: Uint8Array, output: Uint8Array): void {
  const length = ciphertext.length - TAG_SIZE
  const decipher = createDecipheriv(ALGORITHM, key, nonce, { authTagLength: TAG_SIZE })
  decipher.setAuthTag(ciphertext.subarray(length))
  if (ad) {
    decipher.setAAD(ad, { plaintextLength: length })
  }
  output.set(decipher.update(ciphertext.subarray(0, length)))
  decipher.final()
}

export function dial(target: Target, events: SocketEvents): Socket {
  if (target.url) {
    return dialWebSocket(target.url, events)
  }
  const socket = connect({ host: target.host, port: target.port, family: target.family, noDelay: true })
  let failure: unknown
  socket.on('data', (chunk: Buffer) => events.onData(chunk))
  socket.on('error', error => (failure = error))
  socket.on('close', () => events.onClose(failure))
  return { send: data => socket.write(data), close: () => socket.destroy() }
}
