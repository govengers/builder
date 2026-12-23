// What the sign-in page does, apart from the page (design B159): whether it forwards to single
// sign-on at once or offers it, and what it says about a refused sign-in.

/** How long after a forward to single sign-on the page does not forward again: no loop. */
export const forwardPauseMilliseconds = 15_000
const forwardedAt = 'builder.forwardedAt'
const signedOutAt = 'builder.signedOutAt'
const signingIn = 'builder.signingIn'
const returnTo = 'builder.returnTo'

/** A storage that never throws: `setItem` says whether the value was kept. */
export interface Kept {
  getItem(key: string): string | null
  setItem(key: string, value: string): boolean
  removeItem(key: string): void
}

/**
 * The browser's storage as far as it works: a full one, a blocked one (whose very getter throws)
 * or none keeps nothing, and nothing fails for it.
 */
export function bestEffort(open: () => Pick<Storage, 'getItem' | 'setItem' | 'removeItem'>): Kept {
  const attempt = <T>(work: () => T, otherwise: T): T => {
    try {
      return work()
    } catch {
      return otherwise
    }
  }
  return {
    getItem: (key) => attempt(() => open().getItem(key), null),
    setItem: (key, value) => attempt(() => (open().setItem(key, value), true), false),
    removeItem: (key) => attempt(() => open().removeItem(key), undefined),
  }
}

/** `forward` to single sign-on at once, `offer` it on the page, or say that it did not stay. */
export type Arrival = 'forward' | 'offer' | 'looping'

/**
 * What an arrival at the sign-in page with single sign-on does. A failed sign-in (`code`) and a
 * sign-out (`signedOut` in the query, or one this browser made and nobody has signed in since,
 * which its other tabs follow) stay on the page. A forward is recorded in `tab`, so a second one
 * right after it shows the page instead; one that cannot be recorded is not made.
 */
export function arrive(query: Record<string, unknown>, now: number, tab: Kept, browser: Kept): Arrival {
  if (query['code'] !== undefined || query['signedOut'] !== undefined || browser.getItem(signedOutAt) !== null) return 'offer'
  const forwarded = tab.getItem(forwardedAt)
  if (forwarded !== null && now - Number(forwarded) < forwardPauseMilliseconds) return 'looping'
  return tab.setItem(forwardedAt, String(now)) ? 'forward' : 'offer'
}

/**
 * Whether another tab may have signed the browser in meanwhile: two tabs that forward at once
 * disturb each other's sign-in, and a sign-in left too long expires.
 */
export function mayBeSignedIn(query: Record<string, unknown>): boolean {
  return query['code'] === 'state_mismatch' || query['code'] === 'login_expired'
}

/**
 * The page to come back to: the one the query asks for, and after a failed sign-in, whose answer
 * names none, the one the forward was made for.
 */
export function returnTarget(query: Record<string, unknown>, tab: Kept): unknown {
  return query['redirect'] ?? (query['code'] === undefined ? undefined : (tab.getItem(returnTo) ?? undefined))
}

export function keepReturnTarget(tab: Kept, path: string): void {
  tab.setItem(returnTo, path)
}

/** The person signs out: a sign-in this tab started before counts no more. */
export function markSignedOut(browser: Kept, tab: Kept, now: number): void {
  tab.removeItem(signingIn)
  browser.setItem(signedOutAt, String(now))
}

/** The person is signed in: by a key, or the server says the sign-out did not take. */
export function forgetSignOut(browser: Kept): void {
  browser.removeItem(signedOutAt)
}

/**
 * A sign-in at the provider starts in this tab, which keeps the sign-out it saw, or that there was
 * none. The sign-out stands until the sign-in came back with an identity.
 */
export function startSignIn(tab: Kept, browser: Kept): void {
  tab.setItem(signingIn, browser.getItem(signedOutAt) ?? '')
}

/**
 * A page that opens on a failed sign-in gives up the one this tab started: the next identity it
 * sees is not its doing.
 */
export function abandonFailedSignIn(page: { pathname: string; search: string } | undefined, tab: Kept): void {
  if (page?.pathname === '/login' && new URLSearchParams(page.search).has('code')) tab.removeItem(signingIn)
}

/**
 * The tab learned that it is signed in. Only after a sign-in it started does that end a sign-out,
 * and only the one that sign-in saw: another tab may ask who it is while this browser's sign-out is
 * still under way, or may have signed out since the sign-in started.
 */
export function finishSignIn(tab: Kept, browser: Kept): void {
  const seen = tab.getItem(signingIn)
  if (seen === null) return
  tab.removeItem(signingIn)
  if ((browser.getItem(signedOutAt) ?? '') === seen) forgetSignOut(browser)
}

/** The single sign-on address that comes back to `returnTo`, never to the sign-in page. */
export function signInAddress(singleSignOn: string, returnTo: string): string {
  const path = /^\/login([/?#]|$)/.test(returnTo) ? '/' : returnTo
  return `${singleSignOn}?return_to=${encodeURIComponent(path)}`
}

const sentences: Record<string, string> = {
  no_role: 'Your account has no role in builder. Ask an administrator for one.',
  revoked: 'Your access to builder was revoked.',
  provider_unavailable: 'The sign-in service cannot be reached. Try again in a moment.',
  internal: 'The sign-in service did not answer. Try again.',
  login_denied: 'The sign-in service refused the sign-in.',
  login_expired: 'The sign-in took too long or started elsewhere. Sign in again.',
  state_mismatch: 'The sign-in took too long or started elsewhere. Sign in again.',
}

/** The sentence for the code a failed sign-in came back with. */
export function failureSentence(code: string): string {
  return sentences[code] ?? 'The sign-in failed. Try again.'
}
