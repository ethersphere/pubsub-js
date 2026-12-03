const MAX_FRAME_SIZE = 128 * 1024
const INITIAL_CAPACITY = 1024

export class Inbox {
  private data = new Uint8Array(INITIAL_CAPACITY)
  private start = 0
  private end = 0
  private wake: (() => void) | undefined
  private ended = false
  private failure: Error | undefined

  get length(): number {
    return this.end - this.start
  }

  byte(offset: number): number {
    return this.data[this.start + offset]!
  }

  uint16(offset: number): number {
    return (this.byte(offset) << 8) | this.byte(offset + 1)
  }

  uint32(offset: number): number {
    return this.uint16(offset) * 65536 + this.uint16(offset + 2)
  }

  subarray(from: number, to: number): Uint8Array {
    return this.data.subarray(this.start + from, this.start + to)
  }

  skip(length: number): void {
    this.start += length
    if (this.start === this.end) {
      this.start = 0
      this.end = 0
    }
  }

  take(length: number): Uint8Array {
    const result = this.data.slice(this.start, this.start + length)
    this.skip(length)
    return result
  }

  push(chunk: Uint8Array): void {
    this.reserve(chunk.length).set(chunk)
    this.commit(chunk.length)
  }

  reserve(length: number): Uint8Array {
    if (this.end + length > this.data.length) {
      const used = this.length
      const target = used + length > this.data.length ? new Uint8Array(Math.max(used + length, this.data.length * 2)) : this.data
      target.set(this.data.subarray(this.start, this.end))
      this.data = target
      this.start = 0
      this.end = used
    }
    return this.data.subarray(this.end, this.end + length)
  }

  commit(length: number): void {
    this.end += length
    this.notify()
  }

  close(failure?: Error): void {
    if (this.ended) {
      return
    }
    this.ended = true
    this.failure = failure
    this.notify()
  }

  async need(length: number): Promise<boolean> {
    while (this.length < length) {
      if (this.failure) {
        throw this.failure
      }
      if (this.ended) {
        return false
      }
      await new Promise<void>(resolve => (this.wake = resolve))
    }
    return true
  }

  async next(): Promise<Uint8Array | null> {
    for (;;) {
      let length = 0
      let shift = 0
      for (let i = 0; i < this.length; i++) {
        const byte = this.byte(i)
        length |= (byte & 127) << shift
        if (byte < 128) {
          if (length > MAX_FRAME_SIZE) {
            throw new Error(`frame of ${length} bytes is too large`)
          }
          if (this.length < i + 1 + length) {
            break
          }
          this.skip(i + 1)
          return this.take(length)
        }
        shift += 7
        if (shift > 21) {
          throw new Error('malformed frame length')
        }
      }
      if (!(await this.need(this.length + 1))) {
        return null
      }
    }
  }

  private notify(): void {
    const wake = this.wake
    this.wake = undefined
    wake?.()
  }
}
