import { noise } from '@chainsafe/libp2p-noise'
import { yamux } from '@chainsafe/libp2p-yamux'
import { identify } from '@libp2p/identify'
import type { Connection, Libp2p, Stream } from '@libp2p/interface'
import { webSockets } from '@libp2p/websockets'
import { multiaddr } from '@multiformats/multiaddr'
import { createLibp2p } from 'libp2p'
import {
  addressOf,
  chunkPayload,
  fromHex,
  Kind,
  keccak,
  makeChunk,
  randomBytes,
  recoverChunkOwner,
  toHex,
} from './crypto.ts'
import { handshake } from './handshake.ts'
import type {
  Broker,
  CloseEvent,
  ConnectOptions,
  Handlers,
  Position,
  Publisher,
  PublishOptions,
  SubscribeOptions,
  Subscription,
  Topic,
} from './index.ts'
import { answerHeaders, exchangeHeaders, FrameReader, write } from './stream.ts'
import { decodeMessage, encodeMessage, encodeRepeated, utf8 } from './wire.ts'

const BPS_PROTOCOL = '/swarm/bps/1.0.0/bps'
const REQUIRED_PROTOCOLS = ['/swarm/pricing/1.0.0/pricing', '/swarm/hive/2.0.0/peers']
const UNREACHABLE_ADDRESS = '/dns4/client.swarm-pubsub/tcp/1'
const MAINNET = 1n
const STATUS_OK = 1n
const FEED_TOPIC = 1n
const CHALLENGE_SIZE = 32
const ADDRESS_SIZE = 20
const HEARTBEAT_MILLIS = 60_000
const EMPTY: Uint8Array = new Uint8Array(0)
const JOIN_STATUS: Record<string, string> = { '2': 'the broker is at capacity', '3': 'the broker rejected the join' }

const textDecoder = new TextDecoder()

export function generatePrivateKey(): string {
  return toHex(randomBytes(32))
}

export function addressFromPrivateKey(privateKey: string): string {
  return toHex(addressOf(fromHex(privateKey, 32)))
}

function topicBytes(topic: Topic): Uint8Array {
  return typeof topic === 'string' ? keccak(utf8(topic)) : topic
}

function normalizeAddress(address: string): string {
  return toHex(fromHex(address, ADDRESS_SIZE))
}

function toPayload(data: string | Uint8Array): Uint8Array {
  return typeof data === 'string' ? utf8(data) : data
}

function decodeRoster(payload: Uint8Array): string[] | null {
  const roster: string[] = []
  try {
    decodeMessage(payload, (field, value) => {
      if (field === 1 && value instanceof Uint8Array && value.length === ADDRESS_SIZE) {
        roster.push(toHex(value))
      } else {
        throw new Error('invalid roster')
      }
    })
  } catch {
    return null
  }
  return roster
}

function notify<T>(handler: ((value: T) => void) | undefined, value: T): void {
  try {
    handler?.(value)
  } catch (error) {
    console.error('swarm-pubsub: a handler threw', error)
  }
}

function broadcast(kind: Kind, chunk: Uint8Array, challenge: Uint8Array, index: bigint): Uint8Array {
  return encodeMessage([chunk, kind, challenge, index])
}

export class Session {
  readonly position: Position
  protected readonly topic: Uint8Array
  protected readonly challenge: Uint8Array
  protected readonly stream: Stream
  protected readonly owner: string
  private readonly identity: string
  private readonly handlers: Handlers
  private readonly reader: FrameReader
  private readonly roster: Set<string>
  private readonly closedResolvers: ((event: CloseEvent) => void)[] = []
  private closeEvent: CloseEvent | undefined
  private grant: (() => void) | undefined
  private rejectGrant: ((error: Error) => void) | undefined
  private granted: boolean

  constructor(
    stream: Stream,
    reader: FrameReader,
    challenge: Uint8Array,
    topic: Uint8Array,
    owner: string,
    identity: string,
    handlers: Handlers,
    position?: Position,
  ) {
    this.stream = stream
    this.reader = reader
    this.challenge = challenge
    this.topic = topic
    this.owner = owner
    this.identity = identity
    this.handlers = handlers
    this.position = position ?? { cursors: new Map(), roster: [], rosterCursor: 0n, ended: false }
    this.roster = new Set(this.position.roster)
    this.granted = identity === owner
    void this.run()
  }

  get closed(): Promise<CloseEvent> {
    if (this.closeEvent) {
      return Promise.resolve(this.closeEvent)
    }
    return new Promise(resolve => this.closedResolvers.push(resolve))
  }

  close(): void {
    this.finish({ ended: false })
    this.stream.abort(new Error('closed by the client'))
  }

  protected waitForGrant(signal?: AbortSignal): Promise<void> {
    if (this.granted) {
      return Promise.resolve()
    }
    if (this.closeEvent) {
      return Promise.reject(this.closeEvent.error ?? new Error('channel closed before a seat was granted'))
    }
    return new Promise((resolve, reject) => {
      this.grant = resolve
      this.rejectGrant = reject
      signal?.addEventListener('abort', () => this.close(), { once: true })
    })
  }

  private async run(): Promise<void> {
    const event: CloseEvent = { ended: false }
    try {
      for (;;) {
        const frame = await this.reader.next()
        if (!frame) {
          break
        }
        if (this.receive(frame)) {
          event.ended = true
          break
        }
      }
    } catch (error) {
      event.error = error as Error
      this.stream.abort(event.error)
    }
    this.finish(event)
  }

  private finish(event: CloseEvent): void {
    if (this.closeEvent) {
      return
    }
    this.closeEvent = event
    this.rejectGrant?.(event.error ?? new Error('channel closed before a seat was granted'))
    this.onFinish()
    for (const resolve of this.closedResolvers) {
      resolve(event)
    }
    this.handlers.onClose?.(event)
  }

  protected onFinish(): void {}

  private receive(frame: Uint8Array): boolean {
    let chunk = EMPTY
    let kind: number = 0
    let challenge = EMPTY
    let index = 0n
    decodeMessage(frame, (field, value) => {
      if (field === 1) {
        chunk = value as Uint8Array
      } else if (field === 2) {
        kind = Number(value)
      } else if (field === 3) {
        challenge = value as Uint8Array
      } else if (field === 4) {
        index = value as bigint
      }
    })
    if (kind === Kind.Data) {
      this.receiveData(toHex(recoverChunkOwner(kind, this.topic, challenge, index, chunk)), index, chunk)
    } else if (kind === Kind.Roster) {
      this.requireOwner(kind, challenge, index, chunk)
      this.receiveRoster(index, chunk)
    } else if (kind === Kind.Eos) {
      this.requireOwner(kind, challenge, index, chunk)
      this.position.ended = true
      return true
    }
    return false
  }

  private requireOwner(kind: Kind, challenge: Uint8Array, index: bigint, chunk: Uint8Array): void {
    if (toHex(recoverChunkOwner(kind, this.topic, challenge, index, chunk)) !== this.owner) {
      throw new Error('forged delivery: service message not signed by the channel owner')
    }
  }

  private receiveData(publisher: string, index: bigint, chunk: Uint8Array): void {
    if (publisher !== this.owner && !this.roster.has(publisher)) {
      return
    }
    if (index < (this.position.cursors.get(publisher) ?? 0n)) {
      return
    }
    this.position.cursors.set(publisher, index + 1n)
    const payload = chunkPayload(chunk)
    notify(this.handlers.onMessage, { publisher, index, payload, text: () => textDecoder.decode(payload) })
  }

  private receiveRoster(index: bigint, chunk: Uint8Array): void {
    const roster = decodeRoster(chunkPayload(chunk))
    if (!roster) {
      return
    }
    const latest = index >= this.position.rosterCursor
    if (latest) {
      this.position.rosterCursor = index + 1n
      this.position.roster = roster
      this.roster.clear()
      for (const address of roster) {
        this.roster.add(address)
      }
    }
    if (this.roster.has(this.identity) && roster.includes(this.identity)) {
      this.granted = true
      this.grant?.()
    }
    if (latest) {
      notify(this.handlers.onRoster, roster)
    }
  }
}

export class SubscriptionSession extends Session implements Subscription {}

export class PublisherSession extends Session implements Publisher {
  readonly address: string
  private readonly privateKey: Uint8Array
  private nextIndex: bigint
  private nextRosterIndex: bigint
  private heartbeat: ReturnType<typeof setInterval> | undefined

  constructor(
    stream: Stream,
    reader: FrameReader,
    challenge: Uint8Array,
    topic: Uint8Array,
    owner: string,
    privateKey: Uint8Array,
    options: PublishOptions,
  ) {
    const address = toHex(addressOf(privateKey))
    super(stream, reader, challenge, topic, owner, address, options)
    this.address = address
    this.privateKey = privateKey
    const now = BigInt(Date.now())
    this.nextIndex = options.index ?? now
    this.nextRosterIndex = options.rosterIndex ?? now
  }

  async authenticate(options: PublishOptions): Promise<void> {
    await this.waitForGrant(options.signal)
    const auth = this.frame(Kind.Auth, 0n, EMPTY)
    await write(this.stream, auth)
    this.heartbeat = setInterval(
      () => write(this.stream, auth).catch(() => this.close()),
      options.heartbeatMillis ?? HEARTBEAT_MILLIS,
    )
  }

  async send(data: string | Uint8Array): Promise<bigint> {
    const index = this.nextIndex++
    await write(this.stream, this.frame(Kind.Data, index, toPayload(data)))
    return index
  }

  async setRoster(addresses: string[]): Promise<bigint> {
    this.requireOwnership('set the roster')
    const payload = encodeRepeated(1, addresses.map(address => fromHex(address, ADDRESS_SIZE)))
    const index = this.nextRosterIndex++
    await write(this.stream, this.frame(Kind.Roster, index, payload))
    return index
  }

  async end(): Promise<void> {
    this.requireOwnership('end the channel')
    await write(this.stream, this.frame(Kind.Eos, 0n, EMPTY))
  }

  protected override onFinish(): void {
    clearInterval(this.heartbeat)
  }

  private requireOwnership(action: string): void {
    if (this.address !== this.owner) {
      throw new Error(`only the channel owner can ${action}`)
    }
  }

  private frame(kind: Kind, index: bigint, payload: Uint8Array): Uint8Array {
    const chunk = makeChunk(kind, this.topic, this.challenge, index, this.privateKey, payload)
    return broadcast(kind, chunk, this.challenge, index)
  }
}

export class BrokerConnection implements Broker {
  private readonly node: Libp2p
  private readonly connection: Connection

  constructor(node: Libp2p, connection: Connection) {
    this.node = node
    this.connection = connection
  }

  async subscribe(owner: string, topic: Topic, options: SubscribeOptions = {}): Promise<SubscriptionSession> {
    const address = normalizeAddress(owner)
    const bytes = topicBytes(topic)
    const { stream, reader, challenge } = await this.join(bytes, address, EMPTY)
    return new SubscriptionSession(stream, reader, challenge, bytes, address, '', options, options.position)
  }

  async publish(topic: Topic, privateKey: string, options: PublishOptions = {}): Promise<PublisherSession> {
    const key = fromHex(privateKey, 32)
    const identity = addressOf(key)
    const owner = options.owner ? normalizeAddress(options.owner) : toHex(identity)
    const bytes = topicBytes(topic)
    const { stream, reader, challenge } = await this.join(bytes, owner, identity)
    const publisher = new PublisherSession(stream, reader, challenge, bytes, owner, key, options)
    await publisher.authenticate(options)
    return publisher
  }

  async close(): Promise<void> {
    await this.node.stop()
  }

  private async join(topic: Uint8Array, owner: string, identity: Uint8Array) {
    const stream = await this.connection.newStream(BPS_PROTOCOL)
    const reader = new FrameReader(stream)
    try {
      await exchangeHeaders(stream, reader)
      const cohort = encodeMessage([topic, FEED_TOPIC, fromHex(owner, ADDRESS_SIZE)])
      await write(stream, encodeMessage([cohort, identity]))
      const ack = await reader.next()
      if (!ack) {
        throw new Error('the broker closed the stream during the join')
      }
      let status = 0n
      let challenge = EMPTY
      decodeMessage(ack, (field, value) => {
        if (field === 1) {
          status = value as bigint
        } else if (field === 2) {
          challenge = value as Uint8Array
        }
      })
      if (status !== STATUS_OK || challenge.length !== CHALLENGE_SIZE) {
        throw new Error(JOIN_STATUS[status.toString()] ?? 'the broker sent an invalid join response')
      }
      return { stream, reader, challenge }
    } catch (error) {
      stream.abort(error as Error)
      throw error
    }
  }
}

async function acceptAndDiscard(stream: Stream): Promise<void> {
  const reader = new FrameReader(stream)
  try {
    await answerHeaders(stream, reader)
    await reader.next()
    await stream.close()
  } catch (error) {
    stream.abort(error as Error)
  }
}

export async function connectToBroker(address: string, options: ConnectOptions): Promise<Broker> {
  const target = multiaddr(address)
  const node = await createLibp2p({
    transports: (options.transports as never) ?? [webSockets()],
    connectionEncrypters: [noise()],
    streamMuxers: [yamux()],
    addresses: { announce: [UNREACHABLE_ADDRESS] },
    connectionGater: { denyDialMultiaddr: () => false },
    services: { identify: identify() },
  })
  await node.handle(REQUIRED_PROTOCOLS, stream => acceptAndDiscard(stream))
  try {
    const connection = await node.dial(target).catch((cause: unknown) => {
      throw new Error(`could not reach the broker at ${address}`, { cause })
    })
    await handshake(connection, target, options.networkId ?? MAINNET)
    return new BrokerConnection(node, connection)
  } catch (error) {
    await node.stop()
    throw error
  }
}
