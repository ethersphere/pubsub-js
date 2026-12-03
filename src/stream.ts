import { frame } from './wire.ts'

const EMPTY_FRAME = Uint8Array.of(0)

export interface Stream {
  next(): Promise<Uint8Array | null>
  send(data: Uint8Array): boolean
  drained(): Promise<void>
  close(): Promise<void>
  abort(error: Error): void
}

export async function write(stream: Stream, message: Uint8Array): Promise<void> {
  if (!stream.send(frame(message))) {
    await stream.drained()
  }
}

export async function exchangeHeaders(stream: Stream): Promise<void> {
  stream.send(EMPTY_FRAME)
  if (!(await stream.next())) {
    throw new Error('stream closed during header exchange')
  }
}

export async function answerHeaders(stream: Stream): Promise<void> {
  if (!(await stream.next())) {
    throw new Error('stream closed during header exchange')
  }
  stream.send(EMPTY_FRAME)
}
