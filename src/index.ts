import { MAX_PAYLOAD_SIZE as PAYLOAD_LIMIT } from './crypto.ts'
import {
  addressFromPrivateKey as deriveAddress,
  connectToBroker,
  generatePrivateKey as createPrivateKey,
} from './client.ts'

export const MAX_PAYLOAD_SIZE: number = PAYLOAD_LIMIT

export interface Message {
  publisher: string
  index: bigint
  payload: Uint8Array
  text(): string
}

export interface CloseEvent {
  ended: boolean
  error?: Error
}

export interface Handlers {
  onMessage?: (message: Message) => void
  onRoster?: (roster: string[]) => void
  onClose?: (event: CloseEvent) => void
}

export interface Position {
  cursors: Map<string, bigint>
  roster: string[]
  rosterCursor: bigint
  ended: boolean
}

export interface SubscribeOptions extends Handlers {
  position?: Position
}

export interface PublishOptions extends Handlers {
  owner?: string
  index?: bigint
  rosterIndex?: bigint
  heartbeatMillis?: number
  signal?: AbortSignal
}

export interface ConnectOptions {
  networkId?: bigint
  transports?: ((components: any) => unknown)[]
}

export type Topic = string | Uint8Array

export interface Subscription {
  readonly position: Position
  readonly closed: Promise<CloseEvent>
  close(): void
}

export interface Publisher extends Subscription {
  readonly address: string
  send(data: string | Uint8Array): Promise<bigint>
  setRoster(addresses: string[]): Promise<bigint>
  end(): Promise<void>
}

export interface Broker {
  subscribe(owner: string, topic: Topic, options?: SubscribeOptions): Promise<Subscription>
  publish(topic: Topic, privateKey: string, options?: PublishOptions): Promise<Publisher>
  close(): Promise<void>
}

export function connect(address: string, options: ConnectOptions = {}): Promise<Broker> {
  return connectToBroker(address, options)
}

export function generatePrivateKey(): string {
  return createPrivateKey()
}

export function addressFromPrivateKey(privateKey: string): string {
  return deriveAddress(privateKey)
}
