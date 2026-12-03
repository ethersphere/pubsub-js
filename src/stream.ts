import type { Stream } from '@libp2p/interface'
import { Uint8ArrayList } from 'uint8arraylist'
import { frame } from './wire.ts'

const MAX_FRAME_SIZE = 128 * 1024
const EMPTY_FRAME = Uint8Array.of(0)

export class FrameReader {
  private readonly buffer = new Uint8ArrayList()
  private readonly source: AsyncIterator<Uint8Array | Uint8ArrayList>

  constructor(stream: Stream) {
    this.source = stream[Symbol.asyncIterator]()
  }

  async next(): Promise<Uint8Array | null> {
    for (;;) {
      let length = 0
      let shift = 0
      for (let i = 0; i < this.buffer.byteLength; i++) {
        const byte = this.buffer.get(i)
        length |= (byte & 127) << shift
        shift += 7
        if (byte < 128) {
          const start = i + 1
          if (length > MAX_FRAME_SIZE) {
            throw new Error(`frame of ${length} bytes is too large`)
          }
          if (this.buffer.byteLength < start + length) {
            break
          }
          const message = this.buffer.slice(start, start + length)
          this.buffer.consume(start + length)
          return message
        }
        if (shift > 21) {
          throw new Error('malformed frame length')
        }
      }
      const { done, value } = await this.source.next()
      if (done) {
        return null
      }
      this.buffer.append(value)
    }
  }
}

export async function write(stream: Stream, message: Uint8Array): Promise<void> {
  if (!stream.send(frame(message))) {
    await stream.onDrain()
  }
}

export async function exchangeHeaders(stream: Stream, reader: FrameReader): Promise<void> {
  stream.send(EMPTY_FRAME)
  if (!(await reader.next())) {
    throw new Error('stream closed during header exchange')
  }
}

export async function answerHeaders(stream: Stream, reader: FrameReader): Promise<void> {
  if (!(await reader.next())) {
    throw new Error('stream closed during header exchange')
  }
  stream.send(EMPTY_FRAME)
}
