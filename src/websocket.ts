export interface Socket {
  send(data: Uint8Array<ArrayBuffer>): void
  close(): void
}

export interface SocketEvents {
  onData(chunk: Uint8Array): void
  onClose(cause?: unknown): void
}

export function dialWebSocket(url: string, events: SocketEvents): Socket {
  const socket = new WebSocket(url)
  const queue: Uint8Array<ArrayBuffer>[] = []
  let failure: unknown
  socket.binaryType = 'arraybuffer'
  socket.onopen = () => {
    for (const data of queue) {
      socket.send(data)
    }
    queue.length = 0
  }
  socket.onmessage = event => events.onData(new Uint8Array(event.data as ArrayBuffer))
  socket.onerror = event => (failure = event)
  socket.onclose = () => events.onClose(failure)
  return {
    send: data => (socket.readyState === WebSocket.CONNECTING ? queue.push(data) : socket.send(data)),
    close: () => socket.close(),
  }
}
