// The app's one session: a browser signs in at the identity provider (single sign-on, design
// B159) or with an API key, which the server exchanges for an HttpOnly cookie (POST /auth/login,
// internal/authentication). The key passes through this module once, in a request body; it is
// never stored, never in a URL, and no script can read the cookie. As govengers/ui's session module does (D56, livewire D66): every identity
// change ends the livewire pair before the request that changes the cookie and builds the next
// pair from what GET /auth/me answers afterwards. The pair is built here, nowhere else.
import { shallowRef } from 'vue'
import { createLivePair, type LivePair, type WebSocketLike } from './api/runtime'
import { abandonFailedSignIn, bestEffort, finishSignIn, endSignOut, markSignedOut, seenSignOut } from './pages/Login/login'
import { ReplaceableWebSocket } from './socket'

/** Who the session acts as, as /auth/me answers it: the key's id, name and role. */
export interface Identity {
  provider: string
  subject: string
  userId?: string
  username?: string
  roles: string[]
}

/** A refused sign-in: the server's code (`unauthenticated`, `invalid_request`), `paused` (a 503) or `network`. */
export class SignInError extends Error {
  constructor(readonly code: string) {
    super(code)
  }
}

/**
 * How often the live connection pings. A socket silent for two intervals, so 10 to 15 s after the
 * server stopped answering, is replaced: well inside the time a takeover by another server needs.
 */
export const livePingMilliseconds = 5000

const identityKey = (identity: Identity | null): string => (identity === null ? '' : `${identity.provider}:${identity.subject}`)

function pairOf(identity: Identity | null): LivePair {
  return createLivePair({
    identity: () => identityKey(identity),
    client: { baseURL: '/api/v1', onUnauthorized: signedOut },
    connection: {
      pingInterval: livePingMilliseconds,
      url: () => `${location.protocol === 'https:' ? 'wss' : 'ws'}://${location.host}/api/v1/socket`, onUnauthorized: signedOut,
      WebSocket: ReplaceableWebSocket as unknown as new (url: string) => WebSocketLike,
    },
  })
}

/** Where the browser's tabs hear of a sign-out (pages/Login/login.ts). */
const browserMarks = bestEffort(() => localStorage)
/** What this tab alone remembers of a sign-in. */
const tabMarks = bestEffort(() => sessionStorage)

export const identity = shallowRef<Identity | null>(null)
export const pair = shallowRef<LivePair>(pairOf(null))

/** Whether the session may manage projects. */
export const isAdmin = (): boolean => identity.value?.roles.includes('admin') ?? false

/**
 * Reads who the cookie names and builds that identity's pair; nobody on a 401. A 503 is a server
 * that waits for its database (design B81): it asks again after the answer's Retry-After (at most
 * maximumRetryAfterSeconds) until the server answers, and calls onPaused before each wait, so a
 * paused server never signs the browser out.
 */
export async function resume(onPaused?: () => void): Promise<void> {
  // before the first identity: the app's first resume is on the page the sign-in came back to
  abandonFailedSignIn(globalThis.location, tabMarks)
  for (;;) {
    const response = await fetchIdentity()
    if (response.status === 503) {
      onPaused?.()
      await new Promise((resolve) => setTimeout(resolve, retryAfterMilliseconds(response)))
      continue
    }
    await adopt(response)
    return
  }
}

/** How long the one read-back after a failed change may take. */
const readBackMilliseconds = 5000

/**
 * After a change the server refused or never answered: asks who the cookie names once, within
 * readBackMilliseconds, and keeps `before` unless the server answers who it is now. It never
 * waits out a pause: the failure is the caller's to show at once. It says whether the server
 * named somebody.
 */
async function readBack(before: Identity | null): Promise<boolean> {
  try {
    const response = await fetchIdentity(AbortSignal.timeout(readBackMilliseconds))
    if (response.status === 401 || response.ok) {
      await adopt(response)
      return response.ok
    }
  } catch {
    // unreachable or too slow: what the browser had stands
  }
  replace(before)
  return false
}

function fetchIdentity(signal?: AbortSignal): Promise<Response> {
  return fetch('/auth/me', { credentials: 'same-origin', cache: 'no-store', signal: signal ?? null })
}

/** Builds the pair of the identity a 200 names, nobody's on a 401; any other answer throws. */
async function adopt(response: Response): Promise<void> {
  if (response.status === 401) {
    replace(null)
    return
  }
  if (!response.ok) throw new Error(`GET /auth/me answered ${response.status}`)
  replace((await response.json()) as Identity)
  finishSignIn(tabMarks, browserMarks)
}

/** The longest wait a 503's Retry-After may ask for; a missing or unreadable one waits the default. */
const maximumRetryAfterSeconds = 30
const defaultRetryAfterSeconds = 5

/** The wait a 503 asks for, in whole seconds as the server sends it (B81), bounded. */
export function retryAfterMilliseconds(response: Response): number {
  const seconds = Number(response.headers.get('Retry-After'))
  const bounded = Number.isFinite(seconds) && seconds > 0 ? Math.min(seconds, maximumRetryAfterSeconds) : defaultRetryAfterSeconds
  return bounded * 1000
}

/** Signs in with an API key; throws a SignInError when the server refuses it. */
export async function signIn(key: string): Promise<void> {
  const signedOutBefore = seenSignOut(browserMarks)
  await change(() => fetch('/auth/login', {
    method: 'POST', credentials: 'same-origin', cache: 'no-store',
    headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ key }),
  }))
  endSignOut(browserMarks, signedOutBefore)
}

/** Ends the session: builder's only, never the identity provider's. */
export async function signOut(): Promise<void> {
  // before the request: the browser's other tabs hear of it as soon as the server does
  const mark = markSignedOut(browserMarks, tabMarks, Date.now())
  // a failed sign-out ends its own mark only when the server says the session is still there
  await change(() => fetch('/auth/logout', { method: 'POST', credentials: 'same-origin', cache: 'no-store' }), () => endSignOut(browserMarks, mark))
}

/**
 * The single sign-on address, null without single sign-on; a paused server is asked again, as in
 * resume. An answer that says neither leaves the key form, which always works.
 */
export async function singleSignOnAddress(): Promise<string | null> {
  try {
    for (;;) {
      const response = await fetch('/auth/methods', { cache: 'no-store' })
      if (response.status === 503) {
        await new Promise((resolve) => setTimeout(resolve, retryAfterMilliseconds(response)))
        continue
      }
      return response.ok ? ((await response.json()) as { singleSignOn: string | null }).singleSignOn : null
    }
  } catch {
    return null
  }
}

/**
 * Ends the pair, sends the change, then rebuilds from /auth/me: after a completed change by
 * resume, after a failed one by one bounded read-back that keeps the identity the browser had,
 * and calls stillSignedIn when the server names somebody then.
 */
async function change(send: () => Promise<Response>, stillSignedIn?: () => void): Promise<void> {
  const before = identity.value
  pair.value.end()
  let failure: SignInError | undefined
  try {
    const response = await send()
    if (response.status === 503) failure = new SignInError('paused')
    else if (!response.ok) failure = new SignInError(await codeOf(response))
  } catch {
    failure = new SignInError('network')
  }
  if (failure === undefined) {
    // a completed change that cannot be read back leaves nobody
    await resume().catch(() => replace(null))
    return
  }
  if (await readBack(before)) stillSignedIn?.()
  throw failure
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
