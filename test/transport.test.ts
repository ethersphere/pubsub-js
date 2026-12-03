import assert from 'node:assert/strict'
import { test } from 'node:test'
import { Inbox } from '../src/bytes.ts'
import { parseMultiaddr } from '../src/multiaddr.ts'
import { MAX_PLAINTEXT_SIZE, SecureChannel } from '../src/noise.ts'
import { frame } from '../src/wire.ts'
import { Muxer, type MuxedStream } from '../src/yamux.ts'

const hex = (bytes: Uint8Array) => Buffer.from(bytes).toString('hex')
const KEY_A = new Uint8Array(32).fill(1)
const KEY_B = new Uint8Array(32).fill(2)

test('encodes multiaddrs like @multiformats/multiaddr', () => {
  const broker = parseMultiaddr(
    '/dns4/broker.hiveway.xyz/tcp/443/tls/ws/p2p/QmUgerWFMatCRrThTqm2EwRRKhb3kprgfMWDXrLx9EefZ5',
  )
  assert.equal(
    hex(broker.bytes),
    '361262726f6b65722e686976657761792e78797a0601bbc003dd03a5032212205e45e6c67f867bddd0b490f7e38207c4f990fe6862b80ec2039804bcdd060d74',
  )
  assert.equal(broker.url, 'wss://broker.hiveway.xyz:443')
  assert.equal(hex(broker.peer!), '12205e45e6c67f867bddd0b490f7e38207c4f990fe6862b80ec2039804bcdd060d74')

  const tcp = parseMultiaddr('/ip4/65.109.80.9/tcp/1636/p2p/QmUgerWFMatCRrThTqm2EwRRKhb3kprgfMWDXrLx9EefZ5')
  assert.equal(hex(tcp.bytes), '04416d5009060664a5032212205e45e6c67f867bddd0b490f7e38207c4f990fe6862b80ec2039804bcdd060d74')
  assert.equal(tcp.url, undefined)
  assert.deepEqual([tcp.host, tcp.port, tcp.family], ['65.109.80.9', 1636, 4])

  const ip6 = parseMultiaddr('/ip6/2001:db8::1/tcp/8080/ws')
  assert.equal(hex(ip6.bytes), '2920010db8000000000000000000000001061f90dd03')
  assert.equal(ip6.url, 'ws://[2001:db8::1]:8080')

  const ed25519 = parseMultiaddr('/dns6/example.com/tcp/80/ws/p2p/12D3KooWD3eckifWpRn9wQpMG9R9hX3sD158z7EqHWmweQAJU5SA')
  assert.equal(
    hex(ed25519.bytes),
    '370b6578616d706c652e636f6d060050dd03a503260024080112202ffa35a99d3a3cfbb17bb7c1dc5561b18a8dcca4df38dc613ea859c37eb1336b',
  )

  const autoTls = parseMultiaddr(
    '/ip4/139.59.23.17/tcp/1635/tls/sni/139-59-23-17.k2k4r8l1lzt7icjpkj3c6iaky497u7cf9ox1wdnj2glmcspocacoj8y5.libp2p.direct/ws/p2p/QmSjaR7gK8jmVvU6kfH5n2vDj9yjDkN9rXCddtBcDdm844',
  )
  assert.equal(
    hex(autoTls.bytes),
    '048b3b1711060663c003c103533133392d35392d32332d31372e6b326b3472386c316c7a743769636a706b6a33633669616b7934393775376366396f783177646e6a32676c6d6373706f6361636f6a3879352e6c69627032702e646972656374dd03a503221220414e4094a46c052a96b9ece7ce70d2ab8dbe62da25f2242118de7ec9f2f21c0d',
  )
  assert.equal(
    autoTls.url,
    'wss://139-59-23-17.k2k4r8l1lzt7icjpkj3c6iaky497u7cf9ox1wdnj2glmcspocacoj8y5.libp2p.direct:1635',
  )
})

test('rejects multiaddrs it cannot dial', () => {
  assert.throws(() => parseMultiaddr('/ip4/1.2.3.4/udp/1/quic'), /unsupported multiaddr protocol "udp"/)
  assert.throws(() => parseMultiaddr('/ip4/1.2.3.4'), /expected a host and a TCP port/)
  assert.throws(() => parseMultiaddr('/ip4/1.2.3.400/tcp/1'), /invalid IPv4/)
  assert.throws(() => parseMultiaddr('/ip6/1::2::3/tcp/1'), /invalid IPv6/)
  assert.throws(() => parseMultiaddr('/ip4/1.2.3.4/tcp/1/p2p/0OIl'), /invalid peer id/)
  assert.throws(() => parseMultiaddr('/constructor/1.2.3.4/tcp/1'), /unsupported multiaddr protocol "constructor"/)
  assert.throws(() => parseMultiaddr('/ip4/1.2.3.4/tcp/1/tls'), /"tls" is only supported before "ws"/)
  assert.throws(() => parseMultiaddr('/ip4/1.2.3.4/tcp/1/sni/example.com/ws'), /"sni" is only supported after "tls"/)
})

test('reassembles length-prefixed frames across chunks and growth', async () => {
  const inbox = new Inbox()
  const large = new Uint8Array(5000).fill(7)
  const bytes = new Uint8Array([...frame(Uint8Array.of(1, 2)), ...frame(large), ...frame(new Uint8Array(0))])
  for (let i = 0; i < bytes.length; i += 333) {
    inbox.push(bytes.subarray(i, i + 333))
  }
  inbox.close()
  assert.deepEqual(await inbox.next(), Uint8Array.of(1, 2))
  assert.deepEqual(await inbox.next(), large)
  assert.deepEqual(await inbox.next(), new Uint8Array(0))
  assert.equal(await inbox.next(), null)
})

test('a failed inbox rejects waiting readers', async () => {
  const inbox = new Inbox()
  const reading = inbox.next()
  inbox.close(new Error('gone'))
  await assert.rejects(reading, /gone/)
})

test('noise transport frames round-trip and reject tampering', () => {
  const sent: Uint8Array[] = []
  const socket = { send: (data: Uint8Array) => sent.push(data), close() {} }
  const sender = new SecureChannel(socket, KEY_A, KEY_B)
  const receiver = new SecureChannel(socket, KEY_B, KEY_A)
  sender.write(Uint8Array.of(9, 9), Uint8Array.of(1, 2, 3))
  sender.write(new Uint8Array(0), new Uint8Array(MAX_PLAINTEXT_SIZE).fill(5))
  const encrypted = new Inbox()
  const plain = new Inbox()
  encrypted.push(sent[0]!)
  encrypted.push(sent[1]!.subarray(0, 100))
  receiver.read(encrypted, plain)
  assert.deepEqual(plain.take(plain.length), Uint8Array.of(9, 9, 1, 2, 3))
  encrypted.push(sent[1]!.subarray(100))
  receiver.read(encrypted, plain)
  assert.equal(plain.length, MAX_PLAINTEXT_SIZE)

  sender.write(new Uint8Array(0), Uint8Array.of(1))
  const tampered = sent[2]!.slice()
  tampered[2]! ^= 1
  encrypted.push(tampered)
  assert.throws(() => receiver.read(encrypted, plain))
})

function yamuxFrame(type: number, flags: number, id: number, length: number, body = new Uint8Array(0)): Uint8Array {
  const result = new Uint8Array(12 + body.length)
  const view = new DataView(result.buffer)
  result[1] = type
  view.setUint16(2, flags)
  view.setUint32(4, id)
  view.setUint32(8, length)
  result.set(body, 12)
  return result
}

function muxer() {
  const written: { type: number; flags: number; id: number; length: number; body: Uint8Array }[] = []
  const channel = {
    write(header: Uint8Array, body: Uint8Array) {
      const view = new DataView(header.buffer, header.byteOffset)
      written.push({ type: header[1]!, flags: view.getUint16(2), id: view.getUint32(4), length: view.getUint32(8), body: body.slice() })
    },
  }
  const accepted: MuxedStream[] = []
  const instance = new Muxer(channel as unknown as SecureChannel, stream => accepted.push(stream))
  const plain = new Inbox()
  const deliver = (bytes: Uint8Array) => {
    plain.push(bytes)
    instance.read(plain)
  }
  const open = () => (instance as unknown as { streams: Map<number, MuxedStream> }).streams.size
  return { instance, written, accepted, deliver, open }
}

test('yamux answers pings and goes away on GoAway', () => {
  const { written, deliver } = muxer()
  deliver(yamuxFrame(2, 1, 0, 0xdeadbeef))
  assert.deepEqual(written[0], { type: 2, flags: 2, id: 0, length: 0xdeadbeef, body: new Uint8Array(0) })
  assert.throws(() => deliver(yamuxFrame(3, 0, 0, 0)), /closed the connection/)
})

test('yamux rejects unknown frame types and data beyond the receive window', () => {
  assert.throws(() => muxer().deliver(yamuxFrame(4, 0, 0, 0)), /unsupported yamux frame type 4/)
  assert.throws(() => muxer().deliver(yamuxFrame(0, 1, 2, 16 * 1024 * 1024 + 1)), /overran the receive window/)
})

test('yamux opens streams with SYN and a large window, and respects the send window', async () => {
  const { instance, written, deliver } = muxer()
  const stream = instance.open()
  assert.deepEqual(written[0], { type: 1, flags: 1, id: 1, length: 16 * 1024 * 1024 - 256 * 1024, body: new Uint8Array(0) })
  assert.equal(stream.send(new Uint8Array(300 * 1024)), false)
  const sent = () => written.filter(frame => frame.type === 0).reduce((sum, frame) => sum + frame.length, 0)
  assert.ok(written.slice(1).every(frame => frame.flags === 0))
  assert.equal(sent(), 256 * 1024)
  assert.ok(written.every(frame => frame.type !== 0 || frame.length <= MAX_PLAINTEXT_SIZE - 12))
  const drained = stream.drained()
  deliver(yamuxFrame(1, 2, 1, 64 * 1024))
  await drained
  assert.equal(sent(), 300 * 1024)
})

test('yamux accepts inbound streams, grants window and ends on FIN or RST', async () => {
  const { written, accepted, deliver, open } = muxer()
  deliver(yamuxFrame(0, 1, 2, 3, Uint8Array.of(2, 7, 7)))
  assert.equal(accepted.length, 1)
  assert.deepEqual(await accepted[0]!.next(), Uint8Array.of(7, 7))
  assert.deepEqual([written[0]!.type, written[0]!.flags, written[0]!.id], [1, 2, 2])
  deliver(yamuxFrame(0, 4, 2, 0))
  assert.equal(await accepted[0]!.next(), null)

  deliver(yamuxFrame(1, 1, 4, 0))
  const big = new Uint8Array(4 * 1024 * 1024)
  for (let i = 0; i < 2; i++) {
    deliver(yamuxFrame(0, 0, 4, big.length, big))
  }
  assert.deepEqual(written.at(-1), { type: 1, flags: 0, id: 4, length: 8 * 1024 * 1024, body: new Uint8Array(0) })
  deliver(yamuxFrame(1, 1, 6, 0))
  const reading = accepted[2]!.next()
  deliver(yamuxFrame(1, 8, 6, 0))
  await assert.rejects(reading, /reset the stream/)
  assert.equal(open(), 2)
})
