// What a page says about a failed read or call. A 503 is a server that does not lead its
// installation right now (design B81: a standby, or a leader paused while its database is away):
// its body carries livewire's generic `internal`, so the status names it; it passes on its own.
import { ApiError } from '@/api/runtime'

/** The server's answer while it waits for its database. */
export const pausedSentence = 'the server waits for its database; try again in a few seconds'

/** Whether error is the 503 of a server that does not serve now. */
export const isPaused = (error: unknown): boolean => error instanceof ApiError && error.status === 503

/** The text a page shows in brackets after "could not be read". */
export function describeError(error: Error): string {
  return isPaused(error) ? pausedSentence : error.message
}
