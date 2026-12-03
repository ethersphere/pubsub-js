import assert from 'node:assert/strict'
import { test } from 'node:test'
import { addressOf, chunkPayload, fromHex, Kind, makeChunk, recoverChunkOwner, toHex } from '../src/crypto.ts'
import { decodeMessage, encodeMessage, frame } from '../src/wire.ts'

const KEY = fromHex('11'.repeat(32), 32)
const TOPIC = fromHex('22'.repeat(32), 32)
const CHALLENGE = fromHex('33'.repeat(32), 32)
const INDEX = 1793558906000n

const VECTORS = [
  {
    name: 'empty auth chunk',
    kind: Kind.Auth,
    index: 0n,
    payload: new Uint8Array(0),
    header:
      'f3577381f36263d731eb152eb11d56c5f869fb6b32607a77810de42e0a8f7ae5' +
      '0bc84c8cf97fe1147e97bb74764d442cf879a453ef461c129bc25c38eeca8529' +
      '3549318d03bc2cc18a7d0c7f5f86dc2e809964fb688ce5e29c2c7d6c2d2223a6' +
      '1c0000000000000000',
  },
  {
    name: 'short payload',
    kind: Kind.Data,
    index: INDEX,
    payload: new TextEncoder().encode('hello swarm'),
    header:
      '2469ea821fb1d0c6ca148a189afef01a3d6e1cc5867fd6996d584d5450613252' +
      '3b895ecb036d5e8b091e46ab9f9ab6a60c8cd741542c0617c01548fd3c64e7dd' +
      '007e566de92084ffe0357d1bc728cc7442963795739015ceb1dd665a564fb5fb' +
      '1c0b00000000000000',
  },
  {
    name: 'one full segment',
    kind: Kind.Data,
    index: INDEX,
    payload: new Uint8Array(32).fill(9),
    header:
      '2469ea821fb1d0c6ca148a189afef01a3d6e1cc5867fd6996d584d5450613252' +
      '84f44bdf7c199b3b006adb4d322fcccfeb2908a44e4a631f7eb36cb837d6ebc8' +
      '453e0945cb9aa730f63743484b8ea6959c60e63e77ce29a4ca9753bfcda99dbe' +
      '1c2000000000000000',
  },
  {
    name: 'just over one segment',
    kind: Kind.Data,
    index: INDEX,
    payload: new Uint8Array(33).fill(9),
    header:
      '2469ea821fb1d0c6ca148a189afef01a3d6e1cc5867fd6996d584d5450613252' +
      '8d44aabdd7bc7b8f4a3a70935abe07a167f604348b27548d369170b9920ba9f6' +
      '689c54797b0504b068fa8e023e56052819a47c5e3380e9fa30a6154a0ba6927f' +
      '1b2100000000000000',
  },
  {
    name: 'full chunk',
    kind: Kind.Data,
    index: INDEX,
    payload: new Uint8Array(4096).fill(7),
    header:
      '2469ea821fb1d0c6ca148a189afef01a3d6e1cc5867fd6996d584d5450613252' +
      'f06ee73e867bdb16dc7441d0ee0f266568d3723b9755ac7bddb77b844a2704bb' +
      '70767353337ca0db942e9728fc232851944a68a3e3fcd125e06bdf3224f20fed' +
      '1b0010000000000000',
  },
]

for (const { name, kind, index, payload, header } of VECTORS) {
  test(`chunk matches the bee-js reference: ${name}`, () => {
    const chunk = makeChunk(kind, TOPIC, CHALLENGE, index, KEY, payload)
    assert.equal(toHex(chunk.subarray(0, 105)), header)
    assert.deepEqual(chunkPayload(chunk), payload)
  })

  test(`owner recovers from a signed chunk: ${name}`, () => {
    const chunk = makeChunk(kind, TOPIC, CHALLENGE, index, KEY, payload)
    assert.deepEqual(recoverChunkOwner(kind, TOPIC, CHALLENGE, index, chunk), addressOf(KEY))
  })
}

test('bmt state does not leak from a long chunk into a short one', () => {
  makeChunk(Kind.Data, TOPIC, CHALLENGE, INDEX, KEY, new Uint8Array(4096).fill(255))
  const { header, payload } = VECTORS[1]!
  assert.equal(toHex(makeChunk(Kind.Data, TOPIC, CHALLENGE, INDEX, KEY, payload).subarray(0, 105)), header)
})

test('a tampered payload does not recover the owner', () => {
  const chunk = makeChunk(Kind.Data, TOPIC, CHALLENGE, INDEX, KEY, new Uint8Array(40).fill(1))
  chunk[chunk.length - 1] = 2
  assert.notDeepEqual(recoverChunkOwner(Kind.Data, TOPIC, CHALLENGE, INDEX, chunk), addressOf(KEY))
})

test('a chunk moved to another index is refused', () => {
  const chunk = makeChunk(Kind.Data, TOPIC, CHALLENGE, INDEX, KEY, new Uint8Array(1))
  assert.throws(() => recoverChunkOwner(Kind.Data, TOPIC, CHALLENGE, INDEX + 1n, chunk), /not derived/)
})

test('oversized payloads are refused', () => {
  assert.throws(() => makeChunk(Kind.Data, TOPIC, CHALLENGE, 0n, KEY, new Uint8Array(4097)), RangeError)
})

test('protobuf round trip omits defaults and keeps large indexes', () => {
  const bytes = encodeMessage([new Uint8Array(0), 0, new Uint8Array([1, 2]), 2n ** 63n])
  const fields = new Map<number, Uint8Array | bigint>()
  decodeMessage(bytes, (field, value) => fields.set(field, value))
  assert.equal(fields.has(1), false)
  assert.equal(fields.has(2), false)
  assert.deepEqual(fields.get(3), new Uint8Array([1, 2]))
  assert.equal(fields.get(4), 2n ** 63n)
})

test('frames are prefixed with a varint length', () => {
  assert.deepEqual(frame(new Uint8Array(300)).subarray(0, 2), new Uint8Array([0xac, 0x02]))
})
