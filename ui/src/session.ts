// The app's one session: a browser signs in with an API key, which the server exchanges for an
// HttpOnly, SameSite=Strict cookie (POST /auth/login, internal/authentication). The key passes
// through this module once, in a request body; it is never stored, never in a URL, and no script
// can read the cookie. As govengers/ui's session module does (D56, livewire D66): every identity
// change ends the livewire pair before the request that changes the cookie and builds the next
// pair from what GET /auth/me answers afterwards. The pair is built here, nowhere else.
import { shallowRef } from 'vue'
import { createLivePair, type LivePair, type WebSocketLike } from './api/runtime'
import { ReplaceableWebSocket } from './socket'

/** Who the session acts as, as /auth/me answers it: the key's id, name and role. */
export interface Identity {
  provider: string
  subject: string
  userId?: string
  username?: string
  roles: string[]
}

/** A refused sign-in: the server's code (`unauthenticated`, `invalid_request`) or `network`. */
export class SignInError extends Error {
  constructor(readonly code: string) {
    super(code)
  }
}

const identityKey = (identity: Identity | null): string => (identity === null ? '' : `${identity.provider}:${identity.subject}`)

function pairOf(identity: Identity | null): LivePair {
  return createLivePair({
    identity: () => identityKey(identity),
    client: { baseURL: '/api/v1', onUnauthorized: signedOut },
    connection: {
      url: () => `${location.protocol === 'https:' ? 'wss' : 'ws'}://${location.host}/api/v1/socket`, onUnauthorized: signedOut,
      WebSocket: ReplaceableWebSocket as unknown as new (url: string) => WebSocketLike,
    },
  })
}

export const identity = shallowRef<Identity | null>(null)
export const pair = shallowRef<LivePair>(pairOf(null))

/** Whether the session may manage projects. */
export const isAdmin = (): boolean => identity.value?.roles.includes('admin') ?? false

/** Reads who the cookie names and builds that identity's pair; nobody on a 401. */
export async function resume(): Promise<void> {
  const response = await fetch('/auth/me', { credentials: 'same-origin', cache: 'no-store' })
  if (response.status === 401) {
    replace(null)
    return
  }
  if (!response.ok) throw new Error(`GET /auth/me answered ${response.status}`)
  replace((await response.json()) as Identity)
}

/** Signs in with an API key; throws a SignInError when the server refuses it. */
export async function signIn(key: string): Promise<void> {
  await change(() => fetch('/auth/login', {
    method: 'POST', credentials: 'same-origin', cache: 'no-store',
    headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ key }),
  }))
}

/** Ends the session. */
export async function signOut(): Promise<void> {
  await change(() => fetch('/auth/logout', { method: 'POST', credentials: 'same-origin', cache: 'no-store' }))
}

/** Ends the pair, sends the change, then rebuilds from /auth/me, also after a failed change. */
async function change(send: () => Promise<Response>): Promise<void> {
  pair.value.end()
  let failure: SignInError | undefined
  try {
    const response = await send()
    if (!response.ok) failure = new SignInError(await codeOf(response))
  } catch {
    failure = new SignInError('network')
  }
  await resume().catch(() => replace(null))
  if (failure !== undefined) throw failure
}

async function codeOf(response: Response): Promise<string> {
  try {
    return ((await response.json()) as { code?: string }).code ?? String(response.status)
  } catch {
    return String(response.status)
  }
}

function replace(next: Identity | null): void {
  if (identityKey(next) === identityKey(identity.value) && pair.value.connection.status !== 'ended') {
    identity.value = next
    return
  }
  pair.value.end()
  identity.value = next
  pair.value = pairOf(next)
}

/** A 401 or 4401 left nobody: a full load of the sign-in page drops every state of the old identity. */
export function signedOut(): void {
  if (location.pathname === '/login') return
  location.assign(`/login?redirect=${encodeURIComponent(location.pathname + location.search)}`)
}

/** A path of this app to go to after sign-in; anything else is the Live page. */
export function safeRedirect(raw: unknown): string {
  const path = Array.isArray(raw) ? raw[0] : raw
  return typeof path === 'string' && path.startsWith('/') && !path.startsWith('//') && !path.startsWith('/\\') ? path : '/'
}
