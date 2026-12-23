import { afterAll, beforeEach, expect, test } from 'bun:test'
import { arrive, bestEffort, markSignedOut, startSignIn } from './pages/Login/login'
import { identity, resume, signOut } from './session'

const before = { location: globalThis.location, fetch: globalThis.fetch, localStorage: globalThis.localStorage, sessionStorage: globalThis.sessionStorage }
afterAll(() => Object.assign(globalThis, before))

function memory(): Storage {
  const items = new Map<string, string>()
  return {
    getItem: (key: string) => items.get(key) ?? null,
    setItem: (key: string, value: string) => void items.set(key, value),
    removeItem: (key: string) => void items.delete(key),
  } as Storage
}

const signedIn = (): Response => Response.json({ provider: 'apikey', subject: 'alex', roles: [] })
const nobody = (): Response => new Response(null, { status: 401 })
const lost = (): Response => {
  throw new TypeError('the answer never came')
}

/** The server's answers in order, by path. */
function answers(logout: () => Response, ...me: (() => Response)[]): void {
  globalThis.fetch = (async (input: string) => (input === '/auth/logout' ? logout() : me.shift()!())) as unknown as typeof fetch
}

/** What another tab of the browser does when it arrives at the sign-in page. */
const otherTab = (): string => arrive({}, Date.now(), bestEffort(memory), bestEffort(() => localStorage))

const startThisTabsSignIn = (): void => startSignIn(bestEffort(() => sessionStorage), bestEffort(() => localStorage))

beforeEach(async () => {
  globalThis.localStorage = memory()
  globalThis.sessionStorage = memory()
  answers(lost, signedIn)
  await resume()
})

test('a sign-out whose answer was lost stays, and no other tab signs in again', async () => {
  answers(lost, nobody)
  await expect(signOut()).rejects.toThrow('network')
  expect(identity.value).toBeNull()
  expect(otherTab()).toBe('offer')
})

test('a sign-out the server can say nothing about stays', async () => {
  answers(lost, lost)
  await expect(signOut()).rejects.toThrow('network')
  expect(otherTab()).toBe('offer')
})

test('a sign-out that did not take is forgotten', async () => {
  answers(lost, signedIn)
  await expect(signOut()).rejects.toThrow('network')
  expect(otherTab()).toBe('forward')
})

test('another tab that learns who it is during a sign-out does not end it', async () => {
  answers(() => new Response(null, { status: 204 }), nobody)
  await signOut()
  answers(lost, signedIn)
  await resume()
  expect(otherTab()).toBe('offer')
})

test('a sign-out ends once a sign-in this tab started comes back with an identity, not before', async () => {
  answers(() => new Response(null, { status: 204 }), nobody)
  await signOut()
  startThisTabsSignIn()
  answers(lost, nobody)
  await resume()
  expect(otherTab()).toBe('offer')
  answers(lost, signedIn)
  await resume()
  expect(otherTab()).toBe('forward')
})

test('a sign-in started before another tab signed out does not end that sign-out', async () => {
  startThisTabsSignIn()
  markSignedOut(bestEffort(() => localStorage), bestEffort(memory), Date.now())
  answers(lost, signedIn)
  await resume()
  expect(otherTab()).toBe('offer')
})

test('a page that opens on a failed sign-in gives it up before it learns who is signed in', async () => {
  answers(() => new Response(null, { status: 204 }), nobody)
  await signOut()
  startThisTabsSignIn()
  Object.assign(globalThis, { location: { pathname: '/login', search: '?code=no_role', protocol: 'https:', host: 'builder.example.com' } })
  answers(lost, signedIn)
  await resume()
  expect(otherTab()).toBe('offer')
})
