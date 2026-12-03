export type Field = Uint8Array | bigint | number | boolean | undefined

const textEncoder = new TextEncoder()

export function utf8(value: string): Uint8Array {
  return textEncoder.encode(value)
}

export function concat(...parts: Uint8Array[]): Uint8Array<ArrayBuffer> {
  let length = 0
  for (const part of parts) {
    length += part.length
  }
  const result = new Uint8Array(length)
  let offset = 0
  for (const part of parts) {
    result.set(part, offset)
    offset += part.length
  }
  return result
}

export function equal(a: Uint8Array, b: Uint8Array): boolean {
  if (a.length !== b.length) {
    return false
  }
  for (let i = 0; i < a.length; i++) {
    if (a[i] !== b[i]) {
      return false
    }
  }
  return true
}

function varintSize(value: bigint): number {
  let size = 1
  while (value >= 128n) {
    value >>= 7n
    size++
  }
  return size
}

function writeVarint(target: Uint8Array, offset: number, value: bigint): number {
  while (value >= 128n) {
    target[offset++] = Number(value & 127n) | 128
    value >>= 7n
  }
  target[offset++] = Number(value)
  return offset
}

export function encodeMessage(fields: Field[]): Uint8Array {
  let size = 0
  for (let i = 0; i < fields.length; i++) {
    const value = fields[i]
    if (value instanceof Uint8Array) {
      if (value.length > 0) {
        size += varintSize(BigInt((i + 1) << 3)) + varintSize(BigInt(value.length)) + value.length
      }
    } else if (value) {
      size += varintSize(BigInt((i + 1) << 3)) + varintSize(BigInt(value))
    }
  }
  const result = new Uint8Array(size)
  let offset = 0
  for (let i = 0; i < fields.length; i++) {
    const value = fields[i]
    if (value instanceof Uint8Array) {
      if (value.length > 0) {
        offset = writeVarint(result, offset, BigInt(((i + 1) << 3) | 2))
        offset = writeVarint(result, offset, BigInt(value.length))
        result.set(value, offset)
        offset += value.length
      }
    } else if (value) {
      offset = writeVarint(result, offset, BigInt((i + 1) << 3))
      offset = writeVarint(result, offset, BigInt(value))
    }
  }
  return result
}

export function encodeRepeated(field: number, values: Uint8Array[]): Uint8Array {
  const parts: Uint8Array[] = []
  for (const value of values) {
    const fields: Field[] = []
    fields[field - 1] = value
    parts.push(encodeMessage(fields))
  }
  return concat(...parts)
}

export function frame(message: Uint8Array): Uint8Array<ArrayBuffer> {
  const length = BigInt(message.length)
  const result = new Uint8Array(varintSize(length) + message.length)
  result.set(message, writeVarint(result, 0, length))
  return result
}

export function readVarint(data: Uint8Array, position: { offset: number }): bigint {
  let result = 0n
  let shift = 0n
  while (position.offset < data.length) {
    const byte = data[position.offset++]!
    result |= BigInt(byte & 127) << shift
    if (byte < 128) {
      return result
    }
    shift += 7n
    if (shift > 63n) {
      break
    }
  }
  throw new Error('malformed varint')
}

export function decodeMessage(data: Uint8Array, onField: (field: number, value: Uint8Array | bigint) => void): void {
  const position = { offset: 0 }
  while (position.offset < data.length) {
    const tag = Number(readVarint(data, position))
    const wireType = tag & 7
    if (wireType === 0) {
      onField(tag >>> 3, readVarint(data, position))
    } else if (wireType === 2) {
      const length = Number(readVarint(data, position))
      const end = position.offset + length
      if (end > data.length) {
        throw new Error('truncated field')
      }
      onField(tag >>> 3, data.subarray(position.offset, end))
      position.offset = end
    } else {
      throw new Error(`unsupported wire type ${wireType}`)
    }
  }
}
