import type { Broker, Message, Publisher, Subscription } from '../../src/index.ts'

const BOARD_SIZE = 10
const SNAPSHOT_MILLIS = 5000

export interface GameState {
  tick: number
  players: Record<string, { x: number; y: number }>
}

function parseMove(text: string): { dx: number; dy: number } | null {
  try {
    const { dx, dy } = JSON.parse(text)
    const valid = Number.isInteger(dx) && Number.isInteger(dy) && Math.abs(dx) + Math.abs(dy) === 1
    return valid ? { dx, dy } : null
  } catch {
    return null
  }
}

export async function hostGame(broker: Broker, privateKey: string, room: string, players: string[]) {
  const state: GameState = { tick: 0, players: {} }
  for (const address of players) {
    state.players[address] = { x: 0, y: 0 }
  }

  const broadcast = () => {
    state.tick++
    return host.send(JSON.stringify(state))
  }

  const host: Publisher = await broker.publish(room, privateKey, {
    onMessage: message => {
      const player = state.players[message.publisher]
      const move = parseMove(message.text())
      if (!player || !move) {
        return
      }
      const x = player.x + move.dx
      const y = player.y + move.dy
      if (x < 0 || y < 0 || x >= BOARD_SIZE || y >= BOARD_SIZE) {
        return
      }
      player.x = x
      player.y = y
      void broadcast()
    },
  })

  await host.setRoster(players)
  const snapshots = setInterval(broadcast, SNAPSHOT_MILLIS)
  void host.closed.then(() => clearInterval(snapshots))

  return {
    kick: async (address: string) => {
      delete state.players[address]
      await host.setRoster(Object.keys(state.players))
    },
    end: () => host.end(),
  }
}

function acceptStateFrom(gameMaster: string, onState: (state: GameState) => void) {
  return (message: Message) => {
    if (message.publisher === gameMaster) {
      onState(JSON.parse(message.text()))
    }
  }
}

export async function joinGame(
  broker: Broker,
  privateKey: string,
  room: string,
  gameMaster: string,
  onState: (state: GameState) => void,
): Promise<{ player: Publisher; move: (dx: number, dy: number) => Promise<bigint> }> {
  const player = await broker.publish(room, privateKey, {
    owner: gameMaster,
    onMessage: acceptStateFrom(gameMaster, onState),
  })
  return { player, move: (dx, dy) => player.send(JSON.stringify({ dx, dy })) }
}

export function watchGame(
  broker: Broker,
  room: string,
  gameMaster: string,
  onState: (state: GameState) => void,
): Promise<Subscription> {
  return broker.subscribe(gameMaster, room, { onMessage: acceptStateFrom(gameMaster, onState) })
}
