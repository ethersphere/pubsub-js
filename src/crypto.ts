import { secp256k1 } from '@noble/curves/secp256k1.js'
import { keccak_256 as keccak } from '@noble/hashes/sha3.js'
import { concat, utf8 } from './wire.ts'

export const Kind = { Data: 1, Auth: 2, Eos: 3, Roster: 4 } as const
export type Kind = (typeof Kind)[keyof typeof Kind]

const ADDRESS_SIZE = 20
const HASH_SIZE = 32
const SIGNATURE_SIZE = 65
const SPAN_SIZE = 8
const SPAN_OFFSET = HASH_SIZE + SIGNATURE_SIZE
const CHUNK_HEADER_SIZE = SPAN_OFFSET + SPAN_SIZE
const SEGMENT_PAIR_SIZE = HASH_SIZE * 2
const SERVICE_PREFIX = utf8('bps-service:v1')

export const MAX_PAYLOAD_SIZE = 4096

const bmtBuffer = new Uint8Array(MAX_PAYLOAD_SIZE)
const zeroHashes = [new Uint8Array(HASH_SIZE)]
for (let i = 1; i < 8; i++) {
  zeroHashes.push(keccak(concat(zeroHashes[i - 1]!, zeroHashes[i - 1]!)))
}

export { keccak }

export function randomBytes(length: number): Uint8Array {
  return globalThis.crypto.getRandomValues(new Uint8Array(length))
}

export function fromHex(value: string, length: number): Uint8Array {
  const hex = value.startsWith('0x') ? value.slice(2) : value
  if (hex.length !== length * 2 || !/^[0-9a-fA-F]*$/.test(hex)) {
    throw new Error(`expected ${length} bytes of hex, got "${value}"`)
  }
  const result = new Uint8Array(length)
  for (let i = 0; i < length; i++) {
    result[i] = parseInt(hex.slice(i * 2, i * 2 + 2), 16)
  }
  return result
}

export function toHex(bytes: Uint8Array): string {
  let result = ''
  for (let i = 0; i < bytes.length; i++) {
    result += bytes[i]!.toString(16).padStart(2, '0')
  }
  return result
}

export function addressOf(privateKey: Uint8Array): Uint8Array {
  const publicKey = secp256k1.getPublicKey(privateKey, false)
  return keccak(publicKey.subarray(1)).slice(-ADDRESS_SIZE)
}

function personalDigest(data: Uint8Array): Uint8Array {
  return keccak(concat(utf8(`\x19Ethereum Signed Message:\n${data.length}`), data))
}

export function personalSign(privateKey: Uint8Array, data: Uint8Array): Uint8Array {
  const recovered = secp256k1.sign(personalDigest(data), privateKey, { prehash: false, format: 'recovered' })
  const signature = new Uint8Array(SIGNATURE_SIZE)
  signature.set(recovered.subarray(1))
  signature[SIGNATURE_SIZE - 1] = recovered[0]! + 27
  return signature
}

function personalRecover(signature: Uint8Array, data: Uint8Array): Uint8Array {
  const recovered = new Uint8Array(SIGNATURE_SIZE)
  recovered[0] = signature[SIGNATURE_SIZE - 1]! - 27
  recovered.set(signature.subarray(0, SIGNATURE_SIZE - 1), 1)
  const signer = secp256k1.Signature.fromBytes(recovered, 'recovered').recoverPublicKey(personalDigest(data))
  const publicKey = signer.toBytes(false)
  return keccak(publicKey.subarray(1)).slice(-ADDRESS_SIZE)
}

function bmtRoot(payload: Uint8Array): Uint8Array {
  bmtBuffer.fill(0, 0, Math.min(MAX_PAYLOAD_SIZE, payload.length + SEGMENT_PAIR_SIZE))
  bmtBuffer.set(payload)
  let used = Math.max(1, Math.ceil(payload.length / HASH_SIZE))
  for (let level = 0; level < 7; level++) {
    if (used % 2 === 1) {
      bmtBuffer.set(zeroHashes[level]!, used * HASH_SIZE)
    }
    used = Math.ceil(used / 2)
    for (let i = 0; i < used; i++) {
      const start = i * SEGMENT_PAIR_SIZE
      bmtBuffer.set(keccak(bmtBuffer.subarray(start, start + SEGMENT_PAIR_SIZE)), i * HASH_SIZE)
    }
  }
  return bmtBuffer.slice(0, HASH_SIZE)
}

function chunkAddress(span: Uint8Array, payload: Uint8Array): Uint8Array {
  return keccak(concat(span, bmtRoot(payload)))
}

export function sessionTopic(kind: Kind, topic: Uint8Array, challenge: Uint8Array): Uint8Array {
  if (kind === Kind.Data) {
    return keccak(concat(topic, challenge))
  }
  return keccak(concat(SERVICE_PREFIX, Uint8Array.of(kind), topic, challenge))
}

function chunkId(kind: Kind, topic: Uint8Array, challenge: Uint8Array, index: bigint): Uint8Array {
  const data = new Uint8Array(HASH_SIZE + 8)
  data.set(sessionTopic(kind, topic, challenge))
  new DataView(data.buffer).setBigUint64(HASH_SIZE, index)
  return keccak(data)
}

export function makeChunk(
  kind: Kind,
  topic: Uint8Array,
  challenge: Uint8Array,
  index: bigint,
  privateKey: Uint8Array,
  payload: Uint8Array,
): Uint8Array {
  if (payload.length > MAX_PAYLOAD_SIZE) {
    throw new RangeError(`payload of ${payload.length} bytes exceeds the maximum of ${MAX_PAYLOAD_SIZE}`)
  }
  const id = chunkId(kind, topic, challenge, index)
  const chunk = new Uint8Array(CHUNK_HEADER_SIZE + payload.length)
  const span = chunk.subarray(SPAN_OFFSET, CHUNK_HEADER_SIZE)
  new DataView(span.buffer, span.byteOffset).setBigUint64(0, BigInt(payload.length), true)
  chunk.set(id)
  chunk.set(personalSign(privateKey, keccak(concat(id, chunkAddress(span, payload)))), HASH_SIZE)
  chunk.set(payload, CHUNK_HEADER_SIZE)
  return chunk
}

function equal(a: Uint8Array, b: Uint8Array): boolean {
  if (a.length !== b.length) {
    return false
  }
  for (let i = 0; i < a.length; i++) {
    if (a[i] !== b[i]) {
      return false
    }
  }
  return true
}

export function chunkPayload(chunk: Uint8Array): Uint8Array {
  return chunk.subarray(CHUNK_HEADER_SIZE)
}

export function recoverChunkOwner(
  kind: Kind,
  topic: Uint8Array,
  challenge: Uint8Array,
  index: bigint,
  chunk: Uint8Array,
): Uint8Array {
  if (chunk.length < CHUNK_HEADER_SIZE || chunk.length > CHUNK_HEADER_SIZE + MAX_PAYLOAD_SIZE) {
    throw new Error(`chunk size ${chunk.length} out of range`)
  }
  const id = chunk.subarray(0, HASH_SIZE)
  if (!equal(id, chunkId(kind, topic, challenge, index))) {
    throw new Error('chunk id is not derived from its frame')
  }
  const span = chunk.subarray(SPAN_OFFSET, CHUNK_HEADER_SIZE)
  const address = chunkAddress(span, chunkPayload(chunk))
  return personalRecover(chunk.subarray(HASH_SIZE, SPAN_OFFSET), keccak(concat(id, address)))
}
