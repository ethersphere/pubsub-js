import { tcp } from '@libp2p/tcp'
import { addressFromPrivateKey, connect, generatePrivateKey, type Message } from '../src/index.ts'

const BROKER = process.env.BROKER ?? '/dns4/broker.hiveway.xyz/tcp/443/tls/ws/p2p/QmUgerWFMatCRrThTqm2EwRRKhb3kprgfMWDXrLx9EefZ5'
const transports = BROKER.includes('/ws') ? undefined : [tcp()]
const options = transports ? { transports } : {}

function sleep(millis: number): Promise<void> {
  return new Promise(resolve => setTimeout(resolve, millis))
}

async function until(condition: () => boolean, what: string): Promise<void> {
  const deadline = Date.now() + 15_000
  while (!condition()) {
    if (Date.now() > deadline) {
      throw new Error(`timed out waiting for ${what}`)
    }
    await sleep(50)
  }
  console.log(`ok: ${what}`)
}

const ownerKey = generatePrivateKey()
const seatKey = generatePrivateKey()
const owner = addressFromPrivateKey(ownerKey)
const seat = addressFromPrivateKey(seatKey)
const topic = `swarm-pubsub-live-${Date.now()}`
const received: string[] = []
const seen = (message: Message) => received.push(`${message.publisher.slice(0, 6)}:${message.text()}`)
let roster: string[] = []

const started = Date.now()
const ownerBroker = await connect(BROKER, options)
console.log(`ok: handshake in ${Date.now() - started} ms`)
const publisher = await ownerBroker.publish(topic, ownerKey)
console.log('ok: owner authenticated')

const subscriberBroker = await connect(BROKER, options)
let closed: { ended: boolean; error?: Error } | undefined
const subscription = await subscriberBroker.subscribe(owner, topic, {
  onMessage: seen,
  onRoster: value => (roster = value),
  onClose: event => (closed = event),
})
console.log('ok: subscriber joined')
await sleep(300)

await publisher.send('hello swarm')
await until(() => received.includes(`${owner.slice(0, 6)}:hello swarm`), 'subscriber received owner message')

const seatBroker = await connect(BROKER, options)
const seatPublisher = seatBroker.publish(topic, seatKey, { owner })
await sleep(300)
await publisher.setRoster([seat])
await until(() => roster.includes(seat), 'subscriber received roster')
const seated = await seatPublisher
console.log('ok: seat authenticated')
await seated.send('hi from a seat')
await until(() => received.includes(`${seat.slice(0, 6)}:hi from a seat`), 'subscriber received seat message')

await publisher.send(new Uint8Array(4096).fill(7))
await until(() => received.length === 3, 'subscriber received a full 4096 byte chunk')

const beforeDrop = received.length
;(subscriberBroker as unknown as { connection: { abort(error: Error): void } }).connection.abort(new Error('simulated drop'))
await until(() => closed !== undefined && !closed.ended, 'subscriber saw the connection drop')
await publisher.send('sent while disconnected')
closed = undefined
const resumedBroker = await connect(BROKER, options)
const resumed = await resumedBroker.subscribe(owner, topic, {
  onMessage: seen,
  onClose: event => (closed = event),
  position: subscription.position,
})
await publisher.send('after reconnecting')
await seated.send('seat after reconnecting')
await until(
  () => received.includes(`${owner.slice(0, 6)}:after reconnecting`) && received.includes(`${seat.slice(0, 6)}:seat after reconnecting`),
  'resumed subscriber received owner and seat',
)
if (received.length !== beforeDrop + 2) {
  throw new Error(`expected exactly 2 new messages, got ${received.length - beforeDrop}`)
}

await publisher.end()
await until(() => closed?.ended === true, 'subscriber saw the owner end the channel')
console.log('position ended:', resumed.position.ended, 'cursors:', resumed.position.cursors.size)

await Promise.all([ownerBroker.close(), subscriberBroker.close(), seatBroker.close(), resumedBroker.close()])
console.log('PASS')
process.exit(0)
