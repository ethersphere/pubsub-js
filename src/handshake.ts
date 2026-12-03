import type { Connection } from '@libp2p/interface'
import type { Multiaddr } from '@multiformats/multiaddr'
import { addressOf, keccak, personalSign, randomBytes } from './crypto.ts'
import { FrameReader, write } from './stream.ts'
import { concat, decodeMessage, encodeMessage, utf8 } from './wire.ts'

const HANDSHAKE_PROTOCOL = '/swarm/handshake/15.0.0/handshake'
const SIGN_PREFIX = utf8('bee-handshake-')
const NONCE_SIZE = 32
const ZERO_CHEQUEBOOK = new Uint8Array(20)

function networkBytes(networkId: bigint, littleEndian: boolean): Uint8Array {
  const bytes = new Uint8Array(8)
  new DataView(bytes.buffer).setBigUint64(0, networkId, littleEndian)
  return bytes
}

function readObservedUnderlay(synAck: Uint8Array): Uint8Array {
  let observed: Uint8Array | undefined
  decodeMessage(synAck, (field, value) => {
    if (field === 1 && value instanceof Uint8Array) {
      decodeMessage(value, (synField, synValue) => {
        if (synField === 1 && synValue instanceof Uint8Array) {
          observed = synValue
        }
      })
    }
  })
  if (!observed) {
    throw new Error('broker did not report an observed address')
  }
  return observed
}

export async function handshake(connection: Connection, address: Multiaddr, networkId: bigint): Promise<void> {
  const stream = await connection.newStream(HANDSHAKE_PROTOCOL)
  const reader = new FrameReader(stream)
  try {
    await write(stream, encodeMessage([address.bytes]))
    const synAck = await reader.next()
    if (!synAck) {
      throw new Error('broker closed the handshake')
    }
    const underlay = readObservedUnderlay(synAck)
    const privateKey = randomBytes(32)
    const nonce = randomBytes(NONCE_SIZE)
    const timestamp = BigInt(Math.floor(Date.now() / 1000))
    const timestampBytes = new Uint8Array(8)
    new DataView(timestampBytes.buffer).setBigUint64(0, timestamp)
    const overlay = keccak(concat(addressOf(privateKey), networkBytes(networkId, true), nonce))
    const signature = personalSign(
      privateKey,
      concat(SIGN_PREFIX, underlay, overlay, networkBytes(networkId, false), nonce, timestampBytes, ZERO_CHEQUEBOOK),
    )
    await write(
      stream,
      encodeMessage([encodeMessage([underlay, signature, overlay, nonce, timestamp]), networkId, false]),
    )
    await reader.next()
    await stream.close()
  } catch (error) {
    stream.abort(error as Error)
    throw error
  }
}
