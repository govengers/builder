// What the Keys page says and decides, apart from the page: the sentences of a refused create or
// revoke, and which key a create whose secret the server could not show again made (D91).
import { ApiError, isNotReplayable, NetworkError } from '@/api/runtime'
import type { KeyItem, Role } from '@/api/types'
import { isPaused, pausedSentence } from '@/errors'

/** The roles a key can have, in the order the form offers them, each with what it may do. */
export const roles: { value: Role; label: string; hint: string }[] = [
  { value: 'member', label: 'member', hint: 'requests and cancels runs, reads everything but the keys' },
  { value: 'admin', label: 'admin', hint: 'also manages projects, keys and agents' },
  { value: 'agent', label: 'agent', hint: 'only dials the agents’ socket (B82): signs no browser in, reads nothing' },
]

/** What a create that failed leaves the form with. */
export type CreateFailure =
  /** The call ran, its answer with the secret is gone (D91): revoke that key and create another. */
  | { kind: 'secretLost'; message: string }
  /** No answer: the same request again is safe, it runs once (D16). */
  | { kind: 'unanswered'; message: string }
  /** Refused: fix what the fields say, or nothing to do. */
  | { kind: 'refused'; message: string; fields: Readonly<Record<string, string>> }

export function createFailure(error: unknown): CreateFailure {
  if (isNotReplayable(error)) {
    return { kind: 'secretLost', message: 'The key was created, but its secret was shown once and is gone. Revoke that key and create another.' }
  }
  if (error instanceof NetworkError) return { kind: 'unanswered', message: 'The server did not answer. Try again: the key is created once, whatever happened.' }
  if (isPaused(error)) return { kind: 'unanswered', message: `The key was not created: ${pausedSentence}.` }
  if (error instanceof ApiError && error.code === 'forbidden') return { kind: 'refused', message: 'Only an admin key may create keys.', fields: {} }
  if (error instanceof ApiError && Object.keys(error.fields).length > 0) return { kind: 'refused', message: 'The key was not created. Check the fields.', fields: error.fields }
  return { kind: 'refused', message: 'The key was not created.', fields: {} }
}

export function revokeFailure(error: unknown): string {
  if (error instanceof ApiError && error.code === 'conflict') return 'The last active admin key cannot be revoked: create another admin key first.'
  if (error instanceof ApiError && error.code === 'not_found') return 'That key no longer exists.'
  if (isPaused(error)) return `The key was not revoked: ${pausedSentence}.`
  return 'The key was not revoked.'
}

/**
 * The key a create whose secret is gone made: the one active key of that name and role that was
 * not in the list when the create was sent (`known`, ids; no clock is compared). Undefined while
 * the list has not shown it, or when it is not the only one (then the admin picks it in the list).
 */
export function createdKey(keys: readonly KeyItem[], name: string, role: Role, known: ReadonlySet<string>): KeyItem | undefined {
  const candidates = keys.filter((key) => key.revokedAt === null && key.name === name && key.role === role && !known.has(key.id))
  return candidates.length === 1 ? candidates[0] : undefined
}
