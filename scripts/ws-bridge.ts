import { connect } from 'node:net'
import { WebSocketServer } from 'ws'

const LISTEN_PORT = Number(process.env.PORT ?? 1636)
const BROKER_HOST = process.env.BROKER_HOST ?? '65.109.80.9'
const BROKER_PORT = Number(process.env.BROKER_PORT ?? 1636)

const server = new WebSocketServer({ host: '127.0.0.1', port: LISTEN_PORT })

server.on('connection', socket => {
  const upstream = connect(BROKER_PORT, BROKER_HOST)
  upstream.on('data', data => socket.send(data))
  upstream.on('close', () => socket.close())
  upstream.on('error', () => socket.close())
  socket.on('message', data => upstream.write(data as Buffer))
  socket.on('close', () => upstream.destroy())
  socket.on('error', () => upstream.destroy())
})

console.log(`ws://127.0.0.1:${LISTEN_PORT} -> ${BROKER_HOST}:${BROKER_PORT}`)
