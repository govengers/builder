import { describe, expect, test } from 'bun:test'
import { arrive, bestEffort, failureSentence, endSignOut, forwardPauseMilliseconds, keepReturnTarget, markSignedOut, mayBeSignedIn, returnTarget, seenSignOut, signInAddress } from './login'

function storage() {
  const items = new Map<string, string>()
  return bestEffort(() => ({
    getItem: (key: string) => items.get(key) ?? null,
    setItem: (key: string, value: string) => void items.set(key, value),
    removeItem: (key: string) => void items.delete(key),
  }))
}

const fail = (): never => {
  throw new Error('QuotaExceededError')
}
const full = bestEffort(() => ({ getItem: () => null, setItem: fail, removeItem: fail }))
const blocked = bestEffort(fail)

describe('an arrival at the sign-in page with single sign-on', () => {
  const now = 1_000_000

  test('forwards at once, and not again right after', () => {
    const tab = storage()
    const browser = storage()
    expect(arrive({ redirect: '/runs/1' }, now, tab, browser)).toBe('forward')
    expect(arrive({}, now + forwardPauseMilliseconds - 1, tab, browser)).toBe('looping')
    expect(arrive({}, now + forwardPauseMilliseconds, tab, browser)).toBe('forward')
  })

  test('stays after a failure and after a sign-out', () => {
    expect(arrive({ code: 'no_role' }, now, storage(), storage())).toBe('offer')
    expect(arrive({ signedOut: '1' }, now, storage(), storage())).toBe('offer')
  })

  test('stays in the other tabs of a browser that just signed out, until the person signs in', () => {
    const browser = storage()
    const mark = markSignedOut(browser, storage(), now)
    expect(arrive({ redirect: '/' }, now + 1, storage(), browser)).toBe('offer')
    expect(arrive({}, now + 86_400_000, storage(), browser)).toBe('offer')
    endSignOut(browser, mark)
    expect(arrive({}, now + 1, storage(), browser)).toBe('forward')
  })

  test('stays for a sign-out made after the one a sign-in ended', () => {
    const browser = storage()
    const earlier = markSignedOut(browser, storage(), now)
    markSignedOut(browser, storage(), now + 1) // another tab's, while this one ends the earlier
    endSignOut(browser, earlier)
    expect(seenSignOut(browser)).toBe(String(now + 1))
    expect(arrive({}, now + 2, storage(), browser)).toBe('offer')
  })
})

test('single sign-on comes back to the page asked for, never to the sign-in page', () => {
  const address = 'https://builder.example.com/auth/oidc/login'
  expect(signInAddress(address, '/runs/1?part=2')).toBe(`${address}?return_to=%2Fruns%2F1%3Fpart%3D2`)
  expect(signInAddress(address, '/login?signedOut=1')).toBe(`${address}?return_to=%2F`)
  expect(signInAddress(address, '/login-help')).toBe(`${address}?return_to=%2Flogin-help`)
})

test('every code has a sentence', () => {
  expect(failureSentence('revoked')).toBe('Your access to builder was revoked.')
  expect(failureSentence('internal')).toBe('The sign-in service did not answer. Try again.')
  expect(failureSentence('forbidden')).toBe('The sign-in failed. Try again.')
})

test('a storage that fails fails nothing, and a forward it cannot record is not made', () => {
  for (const broken of [full, blocked]) {
    expect(() => markSignedOut(broken, broken, 1)).not.toThrow()
    expect(() => endSignOut(broken, '1')).not.toThrow()
    expect(() => keepReturnTarget(broken, '/runs/1')).not.toThrow()
    expect(arrive({}, 1, broken, storage())).toBe('offer')
  }
  expect(arrive({}, 1, storage(), blocked)).toBe('forward')
})

test('after a failed sign-in the page asked for is remembered', () => {
  const tab = storage()
  keepReturnTarget(tab, '/runs/1')
  expect(returnTarget({ code: 'provider_unavailable' }, tab)).toBe('/runs/1')
  expect(returnTarget({ redirect: '/keys' }, tab)).toBe('/keys')
  expect(returnTarget({ signedOut: '1' }, tab)).toBeUndefined()
})

test('only a sign-in another may have finished asks who is signed in', () => {
  expect(mayBeSignedIn({ code: 'state_mismatch' })).toBeTrue()
  expect(mayBeSignedIn({ code: 'login_expired' })).toBeTrue()
  expect(mayBeSignedIn({ code: 'no_role' })).toBeFalse()
  expect(mayBeSignedIn({})).toBeFalse()
})
