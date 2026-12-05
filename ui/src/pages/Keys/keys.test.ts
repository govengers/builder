import { describe, expect, test } from 'bun:test'
import { ApiError, NetworkError, notReplayable } from '@/api/runtime'
import type { KeyItem } from '@/api/types'
import { pausedSentence } from '@/errors'
import { createdKey, createFailure, revokeFailure } from './keys'

const key = (change: Partial<KeyItem>): KeyItem => ({ id: 'k', name: 'ci', role: 'member', createdBy: null, createdAt: '2026-12-05T10:00:00Z', revokedAt: null, ...change })

describe('a create that failed', () => {
  test('whose secret is gone asks to revoke that key and create another', () => {
    const lost = new ApiError(409, { code: 'conflict', message: 'conflict', fields: { idempotencyKey: notReplayable } })
    expect(createFailure(lost).kind).toBe('secretLost')
  })
  test('without an answer, or on a paused server, may be sent again', () => {
    expect(createFailure(new NetworkError('offline')).kind).toBe('unanswered')
    const paused = createFailure(new ApiError(503, { code: 'internal', message: 'internal error' }))
    expect(paused).toEqual({ kind: 'unanswered', message: `The key was not created: ${pausedSentence}.` })
  })
  test('refused shows its fields', () => {
    expect(createFailure(new ApiError(400, { code: 'invalid_request', message: 'invalid', fields: { name: 'required' } }))).toEqual({
      kind: 'refused', message: 'The key was not created. Check the fields.', fields: { name: 'required' },
    })
    expect(createFailure(new ApiError(403, { code: 'forbidden', message: 'forbidden' })).message).toBe('Only an admin key may create keys.')
  })
})

test('a refused revoke names the last admin key, a gone key and a pause', () => {
  expect(revokeFailure(new ApiError(409, { code: 'conflict', message: 'conflict' }))).toContain('last active admin key')
  expect(revokeFailure(new ApiError(404, { code: 'not_found', message: 'not found' }))).toBe('That key no longer exists.')
  expect(revokeFailure(new ApiError(503, { code: 'internal', message: 'internal error' }))).toBe(`The key was not revoked: ${pausedSentence}.`)
})

test('the key a create made is the one new active key of its name and role', () => {
  const known = new Set(['old'])
  const keys = [key({ id: 'old' }), key({ id: 'other-role', role: 'admin' }), key({ id: 'revoked', revokedAt: '2026-12-05T10:01:00Z' }), key({ id: 'new' })]
  expect(createdKey(keys, 'ci', 'member', known)?.id).toBe('new')
  expect(createdKey([key({ id: 'old' })], 'ci', 'member', known)).toBeUndefined() // not in the list yet
  expect(createdKey([...keys, key({ id: 'twin' })], 'ci', 'member', known)).toBeUndefined() // two: the admin picks
})
