// The browser's WebSocket for the live pair (session.ts), with one addition: the app can replace
// the open socket. The generated client offers no way to do that from outside, so its socket is
// closed here (4000), and the client reconnects with its own backoff and subscribes again; the
// server ends every subscription of a socket that goes. The open-run pages use it when a
// subscribe runs into the client's deadline (runs/openRuns.ts).
const open = new Set<WebSocket>()

export class ReplaceableWebSocket extends WebSocket {
  constructor(url: string | URL, protocols?: string | string[]) {
    super(url, protocols)
    open.add(this)
    this.addEventListener('close', () => open.delete(this))
  }
}

/** Closes the open sockets of the app's pair; the client replaces them. */
export function replaceSockets(): void {
  for (const socket of open) {
    open.delete(socket)
    socket.close(4000, 'a subscribe ran into its deadline')
  }
}
