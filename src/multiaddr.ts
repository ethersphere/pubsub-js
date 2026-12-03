import { utf8 } from './wire.ts'

export interface Target {
  bytes: Uint8Array
  host: string
  port: number
  family: 0 | 4 | 6
  url: string | undefined
  peer: Uint8Array | undefined
}

const CODES = new Map([
  ['ip4', 4],
  ['tcp', 6],
  ['ip6', 41],
  ['dns', 53],
  ['dns4', 54],
  ['dns6', 55],
  ['p2p', 421],
  ['tls', 448],
  ['sni', 449],
  ['ws', 477],
  ['wss', 478],
])
const BASE58 = '123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz'

function pushVarint(target: number[], value: number): void {
  while (value >= 128) {
    target.push((value & 127) | 128)
    value >>>= 7
  }
  target.push(value)
}

function pushBytes(target: number[], bytes: Uint8Array): void {
  pushVarint(target, bytes.length)
  for (const byte of bytes) {
    target.push(byte)
  }
}

function ip4(text: string): number[] {
  const parts = text.split('.')
  if (parts.length !== 4 || parts.some(part => !/^\d{1,3}$/.test(part) || Number(part) > 255)) {
    throw new Error(`invalid IPv4 address "${text}"`)
  }
  return parts.map(Number)
}

function ip6(text: string): number[] {
  const halves = text.split('::')
  const head = halves[0] ? halves[0].split(':') : []
  const tail = halves[1] ? halves[1].split(':') : []
  const zeros = 8 - head.length - tail.length
  if (halves.length > 2 || zeros < 0 || (halves.length === 1) !== (zeros === 0)) {
    throw new Error(`invalid IPv6 address "${text}"`)
  }
  const bytes: number[] = []
  for (const group of [...head, ...Array<string>(zeros).fill('0'), ...tail]) {
    if (!/^[0-9a-fA-F]{1,4}$/.test(group)) {
      throw new Error(`invalid IPv6 address "${text}"`)
    }
    const value = parseInt(group, 16)
    bytes.push(value >> 8, value & 255)
  }
  return bytes
}

function base58(text: string): Uint8Array {
  let value = 0n
  for (const char of text) {
    const digit = BASE58.indexOf(char)
    if (digit < 0) {
      throw new Error(`invalid peer id "${text}"`)
    }
    value = value * 58n + BigInt(digit)
  }
  const bytes: number[] = []
  while (value > 0n) {
    bytes.unshift(Number(value & 255n))
    value >>= 8n
  }
  for (let i = 0; i < text.length && text[i] === '1'; i++) {
    bytes.unshift(0)
  }
  return Uint8Array.from(bytes)
}

export function parseMultiaddr(address: string): Target {
  const parts = address.split('/')
  const bytes: number[] = []
  let host = ''
  let port = 0
  let family: 0 | 4 | 6 = 0
  let scheme: string | undefined
  let tls = false
  let sni: string | undefined
  let peer: Uint8Array | undefined
  if (parts[0] !== '') {
    throw new Error(`a multiaddr starts with "/", got "${address}"`)
  }
  for (let i = 1; i < parts.length; i++) {
    const name = parts[i]!
    const code = CODES.get(name)
    if (code === undefined) {
      throw new Error(`unsupported multiaddr protocol "${name}" in ${address}`)
    }
    pushVarint(bytes, code)
    if (name === 'tls') {
      tls = true
      continue
    }
    if (name === 'ws' || name === 'wss') {
      scheme = name === 'wss' || tls ? 'wss' : 'ws'
      continue
    }
    const value = parts[++i]
    if (!value) {
      throw new Error(`missing value for "${name}" in ${address}`)
    }
    if (name === 'tcp') {
      port = Number(value)
      if (!/^\d+$/.test(value) || port > 65535) {
        throw new Error(`invalid port "${value}" in ${address}`)
      }
      bytes.push(port >> 8, port & 255)
    } else if (name === 'sni') {
      if (!tls) {
        throw new Error(`"sni" is only supported after "tls" in ${address}`)
      }
      sni = value
      pushBytes(bytes, utf8(value))
    } else if (name === 'p2p') {
      peer = base58(value)
      pushBytes(bytes, peer)
    } else {
      host = value
      family = name === 'ip4' || name === 'dns4' ? 4 : name === 'ip6' || name === 'dns6' ? 6 : 0
      if (name === 'ip4') {
        bytes.push(...ip4(value))
      } else if (name === 'ip6') {
        bytes.push(...ip6(value))
      } else {
        pushBytes(bytes, utf8(value))
      }
    }
  }
  if (!host || !port) {
    throw new Error(`expected a host and a TCP port in ${address}`)
  }
  if (tls && !scheme) {
    throw new Error(`"tls" is only supported before "ws" in ${address}`)
  }
  const urlHost = sni ?? (host.includes(':') ? `[${host}]` : host)
  const url = scheme && `${scheme}://${urlHost}:${port}`
  return { bytes: Uint8Array.from(bytes), host, port, family, url, peer }
}
