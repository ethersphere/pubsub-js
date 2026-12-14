import { readFile } from 'node:fs/promises'
import { createServer } from 'node:http'
import type { AddressInfo } from 'node:net'
import { chromium } from 'playwright'
import { addressFromPrivateKey, connect, generatePrivateKey } from '@ethersphere/pubsub'

const BROKER =
  process.env.BROKER ?? '/dns4/broker.hiveway.xyz/tcp/443/tls/ws/p2p/QmUgerWFMatCRrThTqm2EwRRKhb3kprgfMWDXrLx9EefZ5'
const TIMEOUT_MILLIS = 60_000
const PAGE = '<!doctype html><meta charset="utf-8"><title>swarm-pubsub e2e</title>'

function expect(actual: string, expected: string, who: string): void {
  if (actual !== expected) {
    throw new Error(`${who} received "${actual}", expected "${expected}"`)
  }
  console.log(`ok: ${who} received "${actual}"`)
}

const watchdog = setTimeout(() => {
  console.error(`FAIL: timed out after ${TIMEOUT_MILLIS} ms`)
  process.exit(1)
}, TIMEOUT_MILLIS)

const bundle = await readFile(new URL('../dist/index.js', import.meta.url))
const server = createServer((request, response) => {
  if (request.url === '/index.js') {
    response.writeHead(200, { 'content-type': 'text/javascript' }).end(bundle)
  } else {
    response.writeHead(200, { 'content-type': 'text/html' }).end(PAGE)
  }
})
await new Promise<void>(resolve => server.listen(0, '127.0.0.1', resolve))
const origin = `http://127.0.0.1:${(server.address() as AddressInfo).port}`

const ownerKey = generatePrivateKey()
const seatKey = generatePrivateKey()
const owner = addressFromPrivateKey(ownerKey)
const seat = addressFromPrivateKey(seatKey)
const topic = `swarm-pubsub-e2e-${Date.now()}`

const browser = await chromium.launch()
const broker = await connect(BROKER)
try {
  const page = await browser.newPage()
  page.on('console', message => console.log(`browser: ${message.text()}`))
  page.on('pageerror', error => console.error('browser error:', error))
  await page.goto(origin)

  let heardBrowser: (text: string) => void = () => {}
  const fromBrowser = new Promise<string>(resolve => (heardBrowser = resolve))
  const publisher = await broker.publish(topic, ownerKey, {
    onMessage: message => {
      if (message.publisher === seat) {
        heardBrowser(message.text())
      }
    },
  })
  await publisher.setRoster([seat])
  console.log('ok: node owns the channel and seated the browser')

  const fromNode = page.evaluate(
    async ({ broker, topic, seatKey, owner }) => {
      const url = '/index.js'
      const { connect } = (await import(url)) as typeof import('../src/index.ts')
      const client = await connect(broker)
      let heardNode: (text: string) => void = () => {}
      const fromNode = new Promise<string>(resolve => (heardNode = resolve))
      const seat = await client.publish(topic, seatKey, {
        owner,
        onMessage: message => {
          if (message.publisher === owner) {
            heardNode(message.text())
          }
        },
      })
      console.log('ok: seated')
      await seat.send('hello from the browser')
      const text = await fromNode
      await client.close()
      return text
    },
    { broker: BROKER, topic, seatKey, owner },
  )

  expect(await fromBrowser, 'hello from the browser', 'node')
  await publisher.send('hello from node')
  expect(await fromNode, 'hello from node', 'browser')
} finally {
  await Promise.all([broker.close(), browser.close()])
  server.close()
}

clearTimeout(watchdog)
console.log('PASS')
