// The log stream of a view, followed beside the live connection: a browser cannot ping and hears
// nothing of a server that went silent. The live connection does (session.ts), and once it has a
// socket again the log is opened anew at its offset.
import { onScopeDispose, watch, type MaybeRefOrGetter } from 'vue'
import type { LiveConnection } from '@/api/runtime'
import { useLiveStatus } from '@/api/vue'
import { LogStream, onLiveOpened, type LogStreamOptions } from './stream'

/**
 * The scope's one log stream: every call closes the one before and opens the next, the scope's
 * end closes the last. connection is for tests; a view takes the provided pair's.
 */
export function useLogStream(connection?: MaybeRefOrGetter<LiveConnection>): (options: LogStreamOptions) => LogStream {
  let stream: LogStream | undefined
  // immediate: a view opened while the live socket is down reopens its log once it is back
  watch(useLiveStatus(connection), onLiveOpened(() => stream?.reopen()), { immediate: true, flush: 'sync' })
  onScopeDispose(() => stream?.close())
  return (options) => {
    stream?.close()
    stream = new LogStream(options)
    return stream
  }
}
