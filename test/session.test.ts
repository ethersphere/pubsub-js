import assert from 'node:assert/strict'
import { test } from 'node:test'
import type { Stream } from '@libp2p/interface'
import { addressOf, fromHex, Kind, makeChunk, toHex } from '../src/crypto.ts'
import { PublisherSession, SubscriptionSession } from '../src/client.ts'
import type { Message } from '../src/index.ts'
import { FrameReader } from '../src/stream.ts'
import { encodeMessage, encodeRepeated, frame } from '../src/wire.ts'

const OWNER_KEY = fromHex('11'.repeat(32), 32)
const SEAT_KEY = fromHex('44'.repeat(32), 32)
const OWNER = toHex(addressOf(OWNER_KEY))
const SEAT = addressOf(SEAT_KEY)
const TOPIC = fromHex('22'.repeat(32), 32)
const CHALLENGE = fromHex('33'.repeat(32), 32)

class FakeStream {
  readonly sent: Uint8Array[] = []
  aborted: Error | undefined
  private readonly queue: Uint8Array[] = []
  private wake: (() => void) | undefined
  private ended = false

  push(data: Uint8Array): void {
    this.queue.push(data)
    this.wake?.()
  }

  finish(): void {
    this.ended = true
    this.wake?.()
  }

  send(data: Uint8Array): boolean {
    this.sent.push(data)
    return true
  }

  abort(error: Error): void {
    this.aborted = error
    this.finish()
  }

  [Symbol.asyncIterator](): AsyncIterator<Uint8Array> {
    return {
      next: async () => {
        while (this.queue.length === 0 && !this.ended) {
          await new Promise<void>(resolve => (this.wake = resolve))
        }
        const value = this.queue.shift()
        return value ? { done: false, value } : { done: true, value: undefined }
      },
    }
  }
}

function delivery(kind: Kind, key: Uint8Array, index: bigint, payload: Uint8Array = new Uint8Array(0)): Uint8Array {
  const chunk = makeChunk(kind, TOPIC, CHALLENGE, index, key, payload)
  return frame(encodeMessage([chunk, kind, CHALLENGE, index]))
}

function subscribe() {
  const stream = new FakeStream()
  const messages: Message[] = []
  const rosters: string[][] = []
  const subscription = new SubscriptionSession(
    stream as unknown as Stream,
    new FrameReader(stream as unknown as Stream),
    CHALLENGE,
    TOPIC,
    OWNER,
    '',
    { onMessage: message => messages.push(message), onRoster: roster => rosters.push(roster) },
  )
  return { stream, messages, rosters, subscription }
}

test('delivers the owner and drops indexes below the cursor', async () => {
  const { stream, messages, subscription } = subscribe()
  stream.push(delivery(Kind.Data, OWNER_KEY, 5n, new TextEncoder().encode('first')))
  stream.push(delivery(Kind.Data, OWNER_KEY, 5n, new TextEncoder().encode('retransmit')))
  stream.push(delivery(Kind.Data, OWNER_KEY, 3n, new TextEncoder().encode('stale')))
  stream.push(delivery(Kind.Data, OWNER_KEY, 6n, new TextEncoder().encode('second')))
  stream.finish()
  assert.deepEqual(await subscription.closed, { ended: false })
  assert.deepEqual(messages.map(message => message.text()), ['first', 'second'])
  assert.equal(subscription.position.cursors.get(OWNER), 7n)
})

test('a handler that throws does not close the channel', async t => {
  const logged = t.mock.method(console, 'error', () => {})
  const stream = new FakeStream()
  const seen: string[] = []
  const subscription = new SubscriptionSession(
    stream as unknown as Stream,
    new FrameReader(stream as unknown as Stream),
    CHALLENGE,
    TOPIC,
    OWNER,
    '',
    {
      onMessage: message => {
        seen.push(message.text())
        throw new Error('bad input')
      },
    },
  )
  stream.push(delivery(Kind.Data, OWNER_KEY, 1n, new TextEncoder().encode('first')))
  stream.push(delivery(Kind.Data, OWNER_KEY, 2n, new TextEncoder().encode('second')))
  stream.finish()
  assert.deepEqual(await subscription.closed, { ended: false })
  assert.deepEqual(seen, ['first', 'second'])
  assert.equal(stream.aborted, undefined)
  assert.equal(logged.mock.callCount(), 2)
})

test('a frame split across reads is reassembled', async () => {
  const { stream, messages, subscription } = subscribe()
  const data = delivery(Kind.Data, OWNER_KEY, 1n, new Uint8Array(300).fill(1))
  stream.push(data.subarray(0, 1))
  stream.push(data.subarray(1, 50))
  stream.push(data.subarray(50))
  stream.finish()
  await subscription.closed
  assert.equal(messages[0]?.payload.length, 300)
})

test('a publisher who is not on the roster is dropped', async () => {
  const { stream, messages, subscription } = subscribe()
  stream.push(delivery(Kind.Data, SEAT_KEY, 1n, new Uint8Array(1)))
  stream.push(delivery(Kind.Data, OWNER_KEY, 1n, new Uint8Array(1)))
  stream.finish()
  assert.deepEqual(await subscription.closed, { ended: false })
  assert.equal(stream.aborted, undefined)
  assert.deepEqual(messages.map(message => message.publisher), [OWNER])
})

test('a roster not signed by the owner is treated as a forged delivery', async () => {
  const { stream, rosters, subscription } = subscribe()
  stream.push(delivery(Kind.Roster, SEAT_KEY, 1n, encodeRepeated(1, [SEAT])))
  const event = await subscription.closed
  assert.match(event.error?.message ?? '', /not signed by the channel owner/)
  assert.equal(rosters.length, 0)
})

test('a seat on the roster is delivered, and an older roster changes nothing', async () => {
  const { stream, messages, rosters, subscription } = subscribe()
  stream.push(delivery(Kind.Roster, OWNER_KEY, 2n, encodeRepeated(1, [SEAT])))
  stream.push(delivery(Kind.Roster, OWNER_KEY, 1n, new Uint8Array(0)))
  stream.push(delivery(Kind.Data, SEAT_KEY, 1n, new Uint8Array(1)))
  stream.finish()
  await subscription.closed
  assert.deepEqual(rosters, [[toHex(SEAT)]])
  assert.equal(messages.length, 1)
})

test('an end of stream from the owner ends the channel', async () => {
  const { stream, subscription } = subscribe()
  stream.push(delivery(Kind.Eos, OWNER_KEY, 0n))
  assert.deepEqual(await subscription.closed, { ended: true })
  assert.equal(subscription.position.ended, true)
})

test('concurrent sends use distinct indexes', async () => {
  const stream = new FakeStream()
  const publisher = new PublisherSession(
    stream as unknown as Stream,
    new FrameReader(stream as unknown as Stream),
    CHALLENGE,
    TOPIC,
    OWNER,
    OWNER_KEY,
    { index: 10n },
  )
  const indexes = await Promise.all([publisher.send('a'), publisher.send('b'), publisher.send('c')])
  assert.deepEqual(indexes, [10n, 11n, 12n])
  publisher.close()
})

test('only the owner may manage a channel', async () => {
  const stream = new FakeStream()
  const seat = new PublisherSession(
    stream as unknown as Stream,
    new FrameReader(stream as unknown as Stream),
    CHALLENGE,
    TOPIC,
    OWNER,
    SEAT_KEY,
    {},
  )
  await assert.rejects(seat.setRoster([]), /only the channel owner/)
  await assert.rejects(seat.end(), /only the channel owner/)
  seat.close()
})
