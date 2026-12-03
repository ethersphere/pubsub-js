import { Inbox } from './bytes.ts'
import { MAX_PLAINTEXT_SIZE, type SecureChannel } from './noise.ts'
import type { Stream } from './stream.ts'

const HEADER_SIZE = 12
const INITIAL_WINDOW_SIZE = 256 * 1024
const RECEIVE_WINDOW_SIZE = 16 * 1024 * 1024
const MAX_DATA_SIZE = MAX_PLAINTEXT_SIZE - HEADER_SIZE
const EMPTY: Uint8Array = new Uint8Array(0)

const DATA = 0
const WINDOW_UPDATE = 1
const PING = 2
const GO_AWAY = 3

const SYN = 1
const ACK = 2
const FIN = 4
const RST = 8

export class Muxer {
  private readonly channel: SecureChannel
  private readonly accept: (stream: MuxedStream) => void
  private readonly streams = new Map<number, MuxedStream>()
  private readonly header = new Uint8Array(HEADER_SIZE)
  private readonly headerView = new DataView(this.header.buffer)
  private nextId = 1

  constructor(channel: SecureChannel, accept: (stream: MuxedStream) => void) {
    this.channel = channel
    this.accept = accept
  }

  open(): MuxedStream {
    const stream = this.create(this.nextId, SYN)
    this.nextId += 2
    return stream
  }

  write(type: number, flags: number, id: number, length: number, body: Uint8Array = EMPTY): void {
    this.header[1] = type
    this.headerView.setUint16(2, flags)
    this.headerView.setUint32(4, id)
    this.headerView.setUint32(8, length)
    this.channel.write(this.header, body)
  }

  read(plain: Inbox): void {
    while (plain.length >= HEADER_SIZE) {
      if (plain.byte(0) !== 0) {
        throw new Error('unsupported yamux version')
      }
      const type = plain.byte(1)
      const flags = plain.uint16(2)
      const id = plain.uint32(4)
      const length = plain.uint32(8)
      if (type > GO_AWAY) {
        throw new Error(`unsupported yamux frame type ${type}`)
      }
      if (type === DATA && length > RECEIVE_WINDOW_SIZE) {
        throw new Error('the broker overran the receive window')
      }
      const size = type === DATA ? HEADER_SIZE + length : HEADER_SIZE
      if (plain.length < size) {
        return
      }
      if (type === PING) {
        if (flags & SYN) {
          this.write(PING, ACK, 0, length)
        }
      } else if (type === GO_AWAY) {
        throw new Error('the broker closed the connection')
      } else {
        this.receive(type, flags, id, length, plain)
      }
      plain.skip(size)
    }
  }

  forget(id: number): void {
    this.streams.delete(id)
  }

  end(failure: Error | undefined): void {
    for (const stream of this.streams.values()) {
      stream.end(failure)
    }
    this.streams.clear()
  }

  private create(id: number, flags: number): MuxedStream {
    const stream = new MuxedStream(this, id)
    this.streams.set(id, stream)
    this.write(WINDOW_UPDATE, flags, id, RECEIVE_WINDOW_SIZE - INITIAL_WINDOW_SIZE)
    return stream
  }

  private receive(type: number, flags: number, id: number, length: number, plain: Inbox): void {
    let stream = this.streams.get(id)
    if (flags & SYN && !stream) {
      stream = this.create(id, ACK)
      this.accept(stream)
    }
    if (!stream) {
      return
    }
    if (type === DATA) {
      stream.receive(plain.subarray(HEADER_SIZE, HEADER_SIZE + length))
    } else {
      stream.grow(length)
    }
    if (flags & RST) {
      stream.end(new Error('the broker reset the stream'))
      this.streams.delete(id)
    } else if (flags & FIN) {
      stream.finish()
    }
  }
}

export class MuxedStream implements Stream {
  private readonly muxer: Muxer
  private readonly id: number
  private readonly inbox = new Inbox()
  private readonly pending: Uint8Array[] = []
  private sendWindow = INITIAL_WINDOW_SIZE
  private unacknowledged = 0
  private localClosed = false
  private remoteClosed = false
  private failure: Error | undefined
  private drain: Promise<void> | undefined
  private settleDrain: ((error?: Error) => void) | undefined

  constructor(muxer: Muxer, id: number) {
    this.muxer = muxer
    this.id = id
  }

  next(): Promise<Uint8Array | null> {
    return this.inbox.next()
  }

  send(data: Uint8Array): boolean {
    if (this.localClosed || this.failure) {
      throw this.failure ?? new Error('the stream is closed')
    }
    this.pending.push(data)
    this.flush()
    return this.pending.length === 0
  }

  drained(): Promise<void> {
    if (this.pending.length === 0) {
      return Promise.resolve()
    }
    this.drain ??= new Promise((resolve, reject) => {
      this.settleDrain = error => (error ? reject(error) : resolve())
    })
    return this.drain
  }

  async close(): Promise<void> {
    await this.drained()
    if (this.localClosed || this.failure) {
      return
    }
    this.localClosed = true
    this.muxer.write(WINDOW_UPDATE, FIN, this.id, 0)
    if (this.remoteClosed) {
      this.muxer.forget(this.id)
    }
  }

  abort(error: Error): void {
    if (!this.failure && !(this.localClosed && this.remoteClosed)) {
      this.muxer.write(WINDOW_UPDATE, RST, this.id, 0)
    }
    this.end(error)
    this.muxer.forget(this.id)
  }

  receive(data: Uint8Array): void {
    this.inbox.push(data)
    this.unacknowledged += data.length
    if (this.unacknowledged >= RECEIVE_WINDOW_SIZE / 2 && !this.failure) {
      this.muxer.write(WINDOW_UPDATE, 0, this.id, this.unacknowledged)
      this.unacknowledged = 0
    }
  }

  grow(delta: number): void {
    this.sendWindow += delta
    this.flush()
  }

  finish(): void {
    this.remoteClosed = true
    this.inbox.close()
    if (this.localClosed) {
      this.muxer.forget(this.id)
    }
  }

  end(failure: Error | undefined): void {
    this.failure ??= failure
    this.localClosed = true
    this.remoteClosed = true
    this.inbox.close(failure)
    this.settle(failure)
  }

  private flush(): void {
    while (this.pending.length > 0 && this.sendWindow > 0) {
      const data = this.pending[0]!
      const size = Math.min(data.length, this.sendWindow, MAX_DATA_SIZE)
      this.muxer.write(DATA, 0, this.id, size, data.subarray(0, size))
      this.sendWindow -= size
      if (size === data.length) {
        this.pending.shift()
      } else {
        this.pending[0] = data.subarray(size)
      }
    }
    if (this.pending.length === 0) {
      this.settle(undefined)
    }
  }

  private settle(error: Error | undefined): void {
    const settle = this.settleDrain
    this.drain = undefined
    this.settleDrain = undefined
    settle?.(error ?? (this.pending.length > 0 ? new Error('the stream closed before its data was sent') : undefined))
  }
}
