// The lines of a log as it arrives: bytes decoded as UTF-8 across chunk boundaries, parsed for
// ANSI styles (ansi.ts) and kept in a plain array, outside Vue's reactivity, so a 16 MiB log
// (B71) costs no proxy per line. The view reads `version` to know that lines changed and renders
// only the lines in its window (LogView.vue).
import { AnsiParser, type Line } from './ansi'

export class LogBuffer {
  /** The completed lines; the open one is `current`. */
  readonly lines: Line[] = []
  private readonly decoder = new TextDecoder('utf-8')
  private readonly parser = new AnsiParser()
  private bytes = 0

  /** Adds a chunk of the log. */
  append(chunk: Uint8Array): void {
    this.bytes += chunk.byteLength
    const completed = this.parser.push(this.decoder.decode(chunk, { stream: true }))
    for (const line of completed) this.lines.push(line)
  }

  /** The line after the last line feed, still open. */
  get current(): Line {
    return this.parser.current
  }

  /** Every line to show: the completed ones and the open one when it has text. */
  get count(): number {
    return this.lines.length + (this.current.length > 0 ? 1 : 0)
  }

  /** The line at index, the open one last. */
  line(index: number): Line {
    return this.lines[index] ?? this.current
  }

  /** The bytes appended so far. */
  get size(): number {
    return this.bytes
  }
}
