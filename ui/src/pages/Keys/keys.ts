// What the Keys page says, apart from the page: the sentences of a refused create or revoke. A
// create carries the id it chose (D18), so a lost answer names its key without guessing.
import { ApiError, isNotReplayable, NetworkError } from '@/api/runtime'
import type { Role } from '@/api/types'
import { isPaused, pausedSentence } from '@/errors'

/** The roles a key can have, in the order the form offers them, each with what it may do. */
export const roles: { value: Role; label: string; hint: string }[] = [
  { value: 'member', label: 'member', hint: 'requests and cancels runs, reads everything but the keys' },
  { value: 'admin', label: 'admin', hint: 'also manages projects, keys and agents' },
  { value: 'agent', label: 'agent', hint: 'only dials the agents’ socket (B82): signs no browser in, reads nothing' },
]

/** The project names a field holds: separated by commas or spaces, each once. */
export const parseProjects = (text: string): string[] => [...new Set(text.split(/[\s,]+/).filter(Boolean))]

/** The hint of the field that binds an agent key to projects (B175). */
export const projectsHint = 'Project names, separated by commas. The key’s agent takes these only and can report on no other.'

/** What a create that failed leaves the form with. */
export type CreateFailure =
  /** The call ran, its answer with the secret is gone (D91): revoke that key and create another. */
  | { kind: 'secretLost'; message: string }
  /** No answer: the key may exist; the same request again is safe, it runs once (D16). */
  | { kind: 'unanswered'; message: string }
  /** Refused: fix what the fields say, or nothing to do. */
  | { kind: 'refused'; message: string; fields: Readonly<Record<string, string>> }

export function createFailure(error: unknown): CreateFailure {
  if (isNotReplayable(error)) {
    return { kind: 'secretLost', message: 'The key was created, but its secret was shown once and is gone: revoke that key and create another.' }
  }
  if (error instanceof NetworkError) return { kind: 'unanswered', message: 'The server did not answer. Try again: the key is created once, whatever happened.' }
  // a paused server answers before the call runs (B81): nothing was made
  if (isPaused(error)) return { kind: 'refused', message: `The key was not created: ${pausedSentence}.`, fields: {} }
  if (error instanceof ApiError && error.code === 'forbidden') return { kind: 'refused', message: 'Only an admin key may create keys.', fields: {} }
  if (error instanceof ApiError && Object.keys(error.fields).length > 0) return { kind: 'refused', message: 'The key was not created. Check the fields.', fields: error.fields }
  return { kind: 'refused', message: 'The key was not created.', fields: {} }
}

/** What the confirmation of a revocation says it does. */
export function revokeDescription(person: boolean, own: boolean): string {
  if (person) return `${own ? 'This is you: this session ends too. ' : ''}This person can no longer sign in, and this cannot be undone.`
  if (own) return 'This browser is signed in with it: this session ends too, with every socket and log stream of the key.'
  return 'Its sessions, sockets and log streams end at once; it never works again.'
}

export function revokeFailure(error: unknown): string {
  if (error instanceof ApiError && error.code === 'conflict') return 'The last active admin key cannot be revoked: create another admin key first.'
  if (error instanceof ApiError && error.code === 'not_found') return 'That key no longer exists.'
  if (isPaused(error)) return `The key was not revoked: ${pausedSentence}.`
  return 'The key was not revoked.'
}

export function bindFailure(error: unknown): string {
  if (error instanceof ApiError && error.fields['projects'] !== undefined) return error.fields['projects']
  if (error instanceof ApiError && error.code === 'not_found') return 'That key no longer exists.'
  if (isPaused(error)) return `The key’s projects were not changed: ${pausedSentence}.`
  return 'The key’s projects were not changed.'
}
