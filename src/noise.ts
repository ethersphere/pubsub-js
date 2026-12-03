import { x25519 } from '@noble/curves/ed25519.js'
import { secp256k1 } from '@noble/curves/secp256k1.js'
import { hkdf } from '@noble/hashes/hkdf.js'
import { sha256 } from '@noble/hashes/sha2.js'
import { open, seal } from '#platform'
import type { Inbox } from './bytes.ts'
import type { Socket } from './websocket.ts'
import { concat, decodeMessage, encodeMessage, equal, utf8 } from './wire.ts'

const PROTOCOL_NAME = utf8('Noise_XX_25519_ChaChaPoly_SHA256')
const STATIC_KEY_PREFIX = utf8('noise-libp2p-static-key:')
const KEY_SIZE = 32
const TAG_SIZE = 16
const MAX_FRAME_SIZE = 65535
const MAX_INLINE_KEY_SIZE = 42
const ECDSA_KEY = 3n
const SECP256K1_KEY = 2
const EMPTY: Uint8Array = new Uint8Array(0)

export const MAX_PLAINTEXT_SIZE = MAX_FRAME_SIZE - TAG_SIZE

class Nonce {
  private readonly bytes = new Uint8Array(12)
  private readonly view = new DataView(this.bytes.buffer)
  private counter = 0

  next(): Uint8Array {
    this.view.setUint32(4, this.counter >>> 0, true)
    this.view.setUint32(8, Math.floor(this.counter / 0x100000000), true)
    this.counter++
    return this.bytes
  }
}

class SymmetricState {
  private chainingKey: Uint8Array
  private hash: Uint8Array
  private key: Uint8Array | undefined
  private nonce = new Nonce()

  constructor() {
    this.hash = PROTOCOL_NAME
    this.chainingKey = PROTOCOL_NAME
    this.mixHash(EMPTY)
  }

  mixHash(data: Uint8Array): void {
    this.hash = sha256(concat(this.hash, data))
  }

  mixKey(material: Uint8Array): void {
    const output = hkdf(sha256, material, this.chainingKey, undefined, KEY_SIZE * 2)
    this.chainingKey = output.subarray(0, KEY_SIZE)
    this.key = output.subarray(KEY_SIZE)
    this.nonce = new Nonce()
  }

  encryptAndHash(plaintext: Uint8Array): Uint8Array {
    let ciphertext = plaintext
    if (this.key) {
      ciphertext = new Uint8Array(plaintext.length + TAG_SIZE)
      seal(this.key, this.nonce.next(), this.hash, plaintext, ciphertext)
    }
    this.mixHash(ciphertext)
    return ciphertext
  }

  decryptAndHash(ciphertext: Uint8Array): Uint8Array {
    let plaintext = ciphertext
    if (this.key) {
      plaintext = new Uint8Array(ciphertext.length - TAG_SIZE)
      open(this.key, this.nonce.next(), this.hash, ciphertext, plaintext)
    }
    this.mixHash(ciphertext)
    return plaintext
  }

  split(): [Uint8Array, Uint8Array] {
    const output = hkdf(sha256, EMPTY, this.chainingKey, undefined, KEY_SIZE * 2)
    return [output.subarray(0, KEY_SIZE), output.subarray(KEY_SIZE)]
  }
}

export class SecureChannel {
  private readonly socket: Socket
  private readonly sendKey: Uint8Array
  private readonly receiveKey: Uint8Array
  private readonly sendNonce = new Nonce()
  private readonly receiveNonce = new Nonce()

  constructor(socket: Socket, sendKey: Uint8Array, receiveKey: Uint8Array) {
    this.socket = socket
    this.sendKey = sendKey
    this.receiveKey = receiveKey
  }

  write(header: Uint8Array, body: Uint8Array): void {
    const length = header.length + body.length
    const frame = new Uint8Array(2 + length + TAG_SIZE)
    frame[0] = (length + TAG_SIZE) >> 8
    frame[1] = (length + TAG_SIZE) & 255
    frame.set(header, 2)
    frame.set(body, 2 + header.length)
    seal(this.sendKey, this.sendNonce.next(), undefined, frame.subarray(2, 2 + length), frame.subarray(2))
    this.socket.send(frame)
  }

  read(encrypted: Inbox, plain: Inbox): void {
    while (encrypted.length >= 2) {
      const length = encrypted.uint16(0)
      if (encrypted.length < 2 + length) {
        return
      }
      if (length < TAG_SIZE) {
        throw new Error('truncated noise frame')
      }
      open(this.receiveKey, this.receiveNonce.next(), undefined, encrypted.subarray(2, 2 + length), plain.reserve(length - TAG_SIZE))
      encrypted.skip(2 + length)
      plain.commit(length - TAG_SIZE)
    }
  }
}

function frame(message: Uint8Array): Uint8Array<ArrayBuffer> {
  const result = new Uint8Array(2 + message.length)
  result[0] = message.length >> 8
  result[1] = message.length & 255
  result.set(message, 2)
  return result
}

async function readFrame(inbox: Inbox): Promise<Uint8Array> {
  if (!(await inbox.need(2)) || !(await inbox.need(2 + inbox.uint16(0)))) {
    throw new Error('the broker closed the connection during the noise handshake')
  }
  const length = inbox.uint16(0)
  inbox.skip(2)
  return inbox.take(length)
}

function peerId(publicKey: Uint8Array): Uint8Array {
  if (publicKey.length <= MAX_INLINE_KEY_SIZE) {
    return concat(Uint8Array.of(0, publicKey.length), publicKey)
  }
  return concat(Uint8Array.of(0x12, 32), sha256(publicKey))
}

function derToRaw(signature: Uint8Array): Uint8Array<ArrayBuffer> {
  const raw = new Uint8Array(64)
  let offset = 2
  for (let i = 1; i <= 2; i++) {
    if (signature[0] !== 0x30 || signature[offset] !== 2) {
      throw new Error('malformed broker signature')
    }
    const end = offset + 2 + signature[offset + 1]!
    const value = signature.subarray(Math.max(offset + 2, end - 32), end)
    raw.set(value, i * 32 - value.length)
    offset = end
  }
  return raw
}

async function verifyBroker(payload: Uint8Array, staticKey: Uint8Array, expectedPeer: Uint8Array | undefined): Promise<void> {
  let publicKey = EMPTY
  let signature = EMPTY
  decodeMessage(payload, (field, value) => {
    if (field === 1) {
      publicKey = value as Uint8Array
    } else if (field === 2) {
      signature = value as Uint8Array
    }
  })
  let type = 0n
  let spki = EMPTY
  decodeMessage(publicKey, (field, value) => {
    if (field === 1) {
      type = value as bigint
    } else if (field === 2) {
      spki = value as Uint8Array
    }
  })
  if (expectedPeer && !equal(peerId(publicKey), expectedPeer)) {
    throw new Error('the broker is not the peer named in the address')
  }
  if (type !== ECDSA_KEY) {
    throw new Error('the broker uses an unsupported key type')
  }
  const key = await crypto.subtle.importKey('spki', spki.slice(), { name: 'ECDSA', namedCurve: 'P-256' }, false, ['verify'])
  const data = concat(STATIC_KEY_PREFIX, staticKey)
  if (!(await crypto.subtle.verify({ name: 'ECDSA', hash: 'SHA-256' }, key, derToRaw(signature), data.slice()))) {
    throw new Error('the broker signed its noise key with a different identity')
  }
}

export async function secure(
  socket: Socket,
  inbox: Inbox,
  expectedPeer: Uint8Array | undefined,
): Promise<{ channel: SecureChannel; publicKey: Uint8Array }> {
  const identity = secp256k1.utils.randomSecretKey()
  const publicKey = encodeMessage([SECP256K1_KEY, secp256k1.getPublicKey(identity, true)])
  const state = new SymmetricState()
  const ephemeral = x25519.utils.randomSecretKey()
  const ephemeralPublic = x25519.getPublicKey(ephemeral)
  const staticKey = x25519.utils.randomSecretKey()
  state.mixHash(ephemeralPublic)
  state.mixHash(EMPTY)
  socket.send(frame(ephemeralPublic))

  const response = await readFrame(inbox)
  if (response.length < KEY_SIZE * 2 + TAG_SIZE * 2) {
    throw new Error('truncated noise handshake')
  }
  const remoteEphemeral = response.subarray(0, KEY_SIZE)
  state.mixHash(remoteEphemeral)
  state.mixKey(x25519.getSharedSecret(ephemeral, remoteEphemeral))
  const remoteStatic = state.decryptAndHash(response.subarray(KEY_SIZE, KEY_SIZE * 2 + TAG_SIZE))
  state.mixKey(x25519.getSharedSecret(ephemeral, remoteStatic))
  await verifyBroker(state.decryptAndHash(response.subarray(KEY_SIZE * 2 + TAG_SIZE)), remoteStatic, expectedPeer)

  const staticPublic = x25519.getPublicKey(staticKey)
  const encryptedStatic = state.encryptAndHash(staticPublic)
  state.mixKey(x25519.getSharedSecret(staticKey, remoteEphemeral))
  const digest = sha256(concat(STATIC_KEY_PREFIX, staticPublic))
  const signature = secp256k1.sign(digest, identity, { prehash: false, format: 'der' })
  const payload = state.encryptAndHash(encodeMessage([publicKey, signature]))
  socket.send(frame(concat(encryptedStatic, payload)))
  const [sendKey, receiveKey] = state.split()
  return { channel: new SecureChannel(socket, sendKey, receiveKey), publicKey }
}
