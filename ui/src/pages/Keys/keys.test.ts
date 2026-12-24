import { describe, expect, test } from 'bun:test'
import { ApiError, NetworkError, notReplayable } from '@/api/runtime'
import { pausedSentence } from '@/errors'
import { bindFailure, createFailure, parseProjects, revokeDescription, revokeFailure } from './keys'

describe('a create that failed', () => {
  test('whose secret is gone asks to revoke that key and create another', () => {
    const lost = new ApiError(409, { code: 'conflict', message: 'conflict', fields: { idempotencyKey: notReplayable } })
    expect(createFailure(lost).kind).toBe('secretLost')
  })
  test('without an answer may have made its key; a paused server made none', () => {
    expect(createFailure(new NetworkError('offline')).kind).toBe('unanswered')
    const paused = createFailure(new ApiError(503, { code: 'internal', message: 'internal error' }))
    expect(paused).toEqual({ kind: 'refused', message: `The key was not created: ${pausedSentence}.`, fields: {} })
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

test('revoking a person says that they cannot sign in again', () => {
  expect(revokeDescription(true, false)).toBe('This person can no longer sign in, and this cannot be undone.')
  expect(revokeDescription(true, true)).toStartWith('This is you')
  expect(revokeDescription(false, false)).not.toContain('sign in')
})

test('a field of projects is read as names, each once', () => {
  expect(parseProjects(' one, two  one,,three ')).toEqual(['one', 'two', 'three'])
  expect(parseProjects(' , ')).toEqual([])
})

test('a refused binding says what the field says', () => {
  expect(bindFailure(new ApiError(400, { code: 'invalid_request', message: 'invalid', fields: { projects: 'no project is named x' } }))).toBe('no project is named x')
  expect(bindFailure(new ApiError(404, { code: 'not_found', message: 'not found' }))).toBe('That key no longer exists.')
})
