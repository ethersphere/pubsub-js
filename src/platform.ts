import { chacha20poly1305 } from '@noble/ciphers/chacha.js'
import type { Target } from './multiaddr.ts'
import { dialWebSocket, type Socket, type SocketEvents } from './websocket.ts'

export function seal(key: Uint8Array, nonce: Uint8Array, ad: Uint8Array | undefined, plaintext: Uint8Array, output: Uint8Array): void {
  chacha20poly1305(key, nonce, ad).encrypt(plaintext, output)
}

export function open(key: Uint8Array, nonce: Uint8Array, ad: Uint8Array | undefined, ciphertext: Uint8Array, output: Uint8Array): void {
  chacha20poly1305(key, nonce, ad).decrypt(ciphertext, output)
}

export function dial(target: Target, events: SocketEvents): Socket {
  if (!target.url) {
    throw new Error('browsers need a WebSocket address, ending in /ws or /tls/ws')
  }
  return dialWebSocket(target.url, events)
}
