import { addressFromPrivateKey, connect, generatePrivateKey } from '../../src/index.ts'
import type { Broker, CloseEvent, Handlers, Message, Position, Publisher, Subscription } from '../../src/index.ts'

const DEFAULT_BROKER = '/dns4/broker.hiveway.xyz/tcp/443/tls/ws/p2p/QmUgerWFMatCRrThTqm2EwRRKhb3kprgfMWDXrLx9EefZ5'
const RECONNECT_MILLIS = 3000

function element<T extends HTMLElement>(id: string): T {
  return document.getElementById(id) as T
}

const parameters = new URLSearchParams(location.search)
const log = element<HTMLDivElement>('log')
const joinForm = element<HTMLFormElement>('join')
const chatForm = element<HTMLFormElement>('chat')
const brokerInput = element<HTMLInputElement>('broker')
const roomInput = element<HTMLInputElement>('room')
const ownerInput = element<HTMLInputElement>('owner')
const messageInput = element<HTMLInputElement>('message')

const privateKey = parameters.get('key') ?? localStorage.getItem('privateKey') ?? generatePrivateKey()
localStorage.setItem('privateKey', privateKey)
const address = addressFromPrivateKey(privateKey)

element('address').textContent = address
brokerInput.value = parameters.get('broker') ?? import.meta.env.VITE_BROKER ?? DEFAULT_BROKER

let broker: Broker | undefined
let publisher: Publisher | undefined
let subscription: Subscription | undefined
let leaving = false

function print(line: string): void {
  const entry = document.createElement('div')
  entry.textContent = line
  log.append(entry)
  log.scrollTop = log.scrollHeight
}

const handlers: Handlers = {
  onMessage: (message: Message) => print(`[${message.publisher.slice(0, 8)} #${message.index}] ${message.text()}`),
  onRoster: roster => print(`* roster: ${roster.length ? roster.join(', ') : '(empty)'}`),
}

function setJoined(joined: boolean): void {
  joinForm.hidden = joined
  chatForm.hidden = !joined || !publisher
}

async function leave(): Promise<void> {
  leaving = true
  publisher?.close()
  subscription?.close()
  await broker?.close()
  publisher = undefined
  subscription = undefined
  broker = undefined
  setJoined(false)
}

function onPublisherClose(event: CloseEvent): void {
  print(event.ended ? '* the owner ended the channel' : `* disconnected ${event.error?.message ?? ''}`)
  void leave()
}

async function listen(owner: string, room: string, position?: Position): Promise<void> {
  subscription = await broker!.subscribe(owner, room, {
    ...handlers,
    ...(position ? { position } : {}),
    onClose: event => {
      if (event.ended) {
        print('* the owner ended the channel')
        void leave()
      } else if (!leaving) {
        print(`* disconnected ${event.error?.message ?? ''}, reconnecting...`)
        const resumeFrom = subscription!.position
        setTimeout(() => void reconnect(owner, room, resumeFrom), RECONNECT_MILLIS)
      }
    },
  })
}

async function reconnect(owner: string, room: string, position: Position): Promise<void> {
  try {
    await broker?.close()
    broker = await connect(brokerInput.value)
    await listen(owner, room, position)
    print('* reconnected')
  } catch (error) {
    print(`! ${(error as Error).message}, retrying...`)
    setTimeout(() => void reconnect(owner, room, position), RECONNECT_MILLIS)
  }
}

async function join(mode: string): Promise<void> {
  const room = roomInput.value
  const owner = ownerInput.value.trim() || address
  leaving = false
  print(`* connecting to ${brokerInput.value}`)
  broker = await connect(brokerInput.value)
  print('* connected')
  if (mode === 'subscribe') {
    await listen(owner, room)
    print(`* listening to ${owner} / "${room}"`)
  } else {
    if (owner !== address) {
      print('* waiting for the owner to grant you a seat...')
    }
    publisher = await broker.publish(room, privateKey, { ...handlers, owner, onClose: onPublisherClose })
    print(`* publishing to ${owner} / "${room}" as ${owner === address ? 'owner' : 'seat'}`)
  }
  setJoined(true)
}

async function submit(line: string): Promise<void> {
  const [command, ...rest] = line.split(/\s+/)
  if (command === '/quit') {
    await leave()
  } else if (command === '/end') {
    await publisher!.end()
  } else if (command === '/roster') {
    await publisher!.setRoster(rest)
  } else {
    const index = await publisher!.send(line)
    print(`[${address.slice(0, 8)} #${index}] ${line}`)
  }
}

joinForm.addEventListener('submit', event => {
  event.preventDefault()
  const mode = (event.submitter as HTMLButtonElement).value
  join(mode).catch(error => {
    print(`! ${error.message}`)
    void leave()
  })
})

chatForm.addEventListener('submit', event => {
  event.preventDefault()
  const line = messageInput.value.trim()
  messageInput.value = ''
  if (line) {
    submit(line).catch(error => print(`! ${error.message}`))
  }
})

if (parameters.has('autojoin')) {
  ownerInput.value = parameters.get('owner') ?? ''
  roomInput.value = parameters.get('room') ?? roomInput.value
  void join(parameters.get('autojoin')!).catch(error => print(`! ${error.message}`))
}
