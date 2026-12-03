import { dial } from '#platform'
import { Inbox } from './bytes.ts'
import { parseMultiaddr, type Target } from './multiaddr.ts'
import { secure, type SecureChannel } from './noise.ts'
import { answerHeaders, type Stream } from './stream.ts'
import type { Socket, SocketEvents } from './websocket.ts'
import { concat, encodeMessage, encodeRepeated, frame, utf8 } from './wire.ts'
import { Muxer, type MuxedStream } from './yamux.ts'

const MULTISTREAM = '/multistream/1.0.0'
const NOISE = '/noise'
const YAMUX = '/yamux/1.0.0'
const IDENTIFY = '/ipfs/id/1.0.0'
const DISCARDED = ['/swarm/pricing/1.0.0/pricing', '/swarm/hive/2.0.0/peers']
const ANNOUNCED_ADDRESS = parseMultiaddr('/dns4/client.swarm-pubsub/tcp/1').bytes
const PROTOCOL_VERSION = utf8('ipfs/0.1.0')
const AGENT_VERSION = utf8('swarm-pubsub')
const TIMEOUT_MILLIS = 10_000
const EMPTY: Uint8Array = new Uint8Array(0)

const textDecoder = new TextDecoder()

function line(text: string): Uint8Array {
  return frame(utf8(`${text}\n`))
}

const MULTISTREAM_LINE = line(MULTISTREAM)
const NA_LINE = line('na')

async function expectProtocol(source: { next(): Promise<Uint8Array | null> }, protocol: string): Promise<void> {
  const header = await source.next()
  if (!header || textDecoder.decode(header) !== `${MULTISTREAM}\n`) {
    throw new Error('the broker did not answer with multistream-select')
  }
  const answer = await source.next()
  if (!answer || textDecoder.decode(answer) !== `${protocol}\n`) {
    throw new Error(`the broker does not support ${protocol}`)
  }
}

function identifyMessage(publicKey: Uint8Array): Uint8Array {
  return concat(
    encodeMessage([publicKey, ANNOUNCED_ADDRESS, undefined, undefined, PROTOCOL_VERSION, AGENT_VERSION]),
    encodeRepeated(3, [IDENTIFY, ...DISCARDED].map(utf8)),
  )
}

export class Connection implements SocketEvents {
  private readonly encrypted = new Inbox()
  private readonly plain = new Inbox()
  private readonly socket: Socket
  private channel: SecureChannel | undefined
  private muxer: Muxer | undefined
  private identify = EMPTY
  private closed = false
  private failure: Error | undefined

  constructor(target: Target) {
    this.socket = dial(target, this)
  }

  async upgrade(target: Target): Promise<void> {
    this.socket.send(concat(MULTISTREAM_LINE, line(NOISE)))
    await expectProtocol(this.encrypted, NOISE)
    const { channel, publicKey } = await secure(this.socket, this.encrypted, target.peer)
    this.channel = channel
    this.identify = identifyMessage(publicKey)
    channel.write(EMPTY, concat(MULTISTREAM_LINE, line(YAMUX)))
    this.pump()
    await expectProtocol(this.plain, YAMUX)
    this.muxer = new Muxer(channel, stream => void this.accept(stream))
    this.pump()
  }

  async newStream(protocol: string): Promise<Stream> {
    if (this.closed || !this.muxer) {
      throw this.failure ?? new Error('the connection is closed')
    }
    const stream = this.muxer.open()
    const timer = setTimeout(
      () => stream.abort(new Error(`the broker did not accept ${protocol} within ${TIMEOUT_MILLIS / 1000} seconds`)),
      TIMEOUT_MILLIS,
    )
    try {
      stream.send(concat(MULTISTREAM_LINE, line(protocol)))
      await expectProtocol(stream, protocol)
      return stream
    } catch (error) {
      stream.abort(error as Error)
      throw error
    } finally {
      clearTimeout(timer)
    }
  }

  close(): void {
    this.shutdown(undefined)
    this.socket.close()
  }

  abort(error: Error): void {
    this.shutdown(error)
    this.socket.close()
  }

  onData(chunk: Uint8Array): void {
    this.encrypted.push(chunk)
    this.pump()
  }

  onClose(cause?: unknown): void {
    this.shutdown(new Error('the connection to the broker closed', { cause }))
  }

  private pump(): void {
    try {
      this.channel?.read(this.encrypted, this.plain)
      this.muxer?.read(this.plain)
    } catch (error) {
      this.abort(error as Error)
    }
  }

  private shutdown(failure: Error | undefined): void {
    if (this.closed) {
      return
    }
    this.closed = true
    this.failure = failure
    this.encrypted.close(failure)
    this.plain.close(failure)
    this.muxer?.end(failure)
  }

  private async accept(stream: MuxedStream): Promise<void> {
    try {
      const header = await stream.next()
      if (!header || textDecoder.decode(header) !== `${MULTISTREAM}\n`) {
        throw new Error('expected multistream-select')
      }
      stream.send(MULTISTREAM_LINE)
      for (let proposal = await stream.next(); proposal; proposal = await stream.next()) {
        const protocol = textDecoder.decode(proposal.subarray(0, -1))
        if (protocol === IDENTIFY) {
          stream.send(concat(frame(proposal), frame(this.identify)))
          await stream.close()
          return
        }
        if (DISCARDED.includes(protocol)) {
          stream.send(frame(proposal))
          await answerHeaders(stream)
          await stream.next()
          await stream.close()
          return
        }
        stream.send(NA_LINE)
      }
      await stream.close()
    } catch (error) {
      stream.abort(error as Error)
    }
  }
}

export async function openConnection(target: Target): Promise<Connection> {
  const connection = new Connection(target)
  const timer = setTimeout(
    () => connection.abort(new Error(`no answer within ${TIMEOUT_MILLIS / 1000} seconds`)),
    TIMEOUT_MILLIS,
  )
  try {
    await connection.upgrade(target)
    return connection
  } catch (error) {
    connection.abort(error as Error)
    throw error
  } finally {
    clearTimeout(timer)
  }
}
