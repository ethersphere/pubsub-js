import { hostGame, joinGame, watchGame, type GameState } from '../examples/game/game.ts'
import { addressFromPrivateKey, connect, generatePrivateKey, type CloseEvent } from '../src/index.ts'

const BROKER =
  process.env.BROKER ?? '/dns4/broker.hiveway.xyz/tcp/443/tls/ws/p2p/QmUgerWFMatCRrThTqm2EwRRKhb3kprgfMWDXrLx9EefZ5'

function sleep(millis: number): Promise<void> {
  return new Promise(resolve => setTimeout(resolve, millis))
}

async function until(condition: () => boolean, what: string): Promise<void> {
  const deadline = Date.now() + 20_000
  while (!condition()) {
    if (Date.now() > deadline) {
      throw new Error(`timed out waiting for ${what}`)
    }
    await sleep(50)
  }
  console.log(`ok: ${what}`)
}

const masterKey = generatePrivateKey()
const aliceKey = generatePrivateKey()
const bobKey = generatePrivateKey()
const malloryKey = generatePrivateKey()
const master = addressFromPrivateKey(masterKey)
const alice = addressFromPrivateKey(aliceKey)
const bob = addressFromPrivateKey(bobKey)
const room = `grid-game-${Date.now()}`

let aliceView: GameState | undefined
let bobView: GameState | undefined
let spectatorView: GameState | undefined

const [masterBroker, aliceBroker, bobBroker, spectatorBroker, malloryBroker] = await Promise.all(
  Array.from({ length: 5 }, () => connect(BROKER)),
)

const alicePending = joinGame(aliceBroker, aliceKey, room, master, state => (aliceView = state))
await sleep(1000)
const game = await hostGame(masterBroker, masterKey, room, [alice, bob])
const aliceGame = await alicePending
console.log('ok: a player who arrived before the game master was seated')
const bobGame = await joinGame(bobBroker, bobKey, room, master, state => (bobView = state))
console.log('ok: a player who arrived after the game master was seated')

await aliceGame.move(1, 0)
await until(() => bobView?.players[alice]?.x === 1, 'a move was applied and reached the other player')

await bobGame.move(-1, 0)
await bobGame.player.send('{ not json')
await bobGame.player.send(JSON.stringify({ dx: 5, dy: 5 }))
await bobGame.move(0, 1)
await until(() => aliceView?.players[bob]?.y === 1, 'the game master survived bad commands and kept going')
if (aliceView?.players[bob]?.x !== 0) {
  throw new Error('an illegal move changed the state')
}
console.log('ok: illegal and malformed commands were rejected')

const fake = { tick: 9999, players: { [bob]: { x: 9, y: 9 } } }
await bobGame.player.send(JSON.stringify(fake))
await sleep(1500)
if (aliceView?.tick === 9999) {
  throw new Error('a player forged the game state')
}
console.log('ok: a player could not forge the game state')

await watchGame(spectatorBroker, room, master, state => (spectatorView = state))
await until(() => spectatorView?.players[alice]?.x === 1, 'a late spectator got the state from a periodic snapshot')

const giveUp = new AbortController()
let refused: Error | undefined
const malloryPending = malloryBroker
  .publish(room, malloryKey, { owner: master, signal: giveUp.signal })
  .catch(error => (refused = error))
await sleep(2000)
if (refused) {
  throw new Error(`uninvited player failed early: ${refused.message}`)
}
giveUp.abort()
await malloryPending
await until(() => refused !== undefined, 'an uninvited player stayed unseated until it gave up')

let bobClosed: CloseEvent | undefined
void bobGame.player.closed.then(event => (bobClosed = event))
await game.kick(bob)
await until(() => bobClosed !== undefined, 'a kicked player was disconnected')

let aliceClosed: CloseEvent | undefined
void aliceGame.player.closed.then(event => (aliceClosed = event))
await game.end()
await until(() => aliceClosed?.ended === true, 'ending the game reached the players')

console.log('PASS')
process.exit(0)
