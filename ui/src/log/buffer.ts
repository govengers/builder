// The lines of a log as it arrives, in bounded memory however the log is shaped (B71: up to
// 16 MiB). The bytes are decoded as UTF-8 across chunk boundaries and kept as text in blocks that
// end on a line feed; a line is a start offset (4 bytes) and the index of the style in force at its
// start (2 bytes), outside Vue's reactivity. Nothing is parsed into segments ahead: the view asks
// for the lines in its window (`line`), which ansi.ts parses and bounds then. The raw bytes stay
// for the download.
import { parseLine, plain, sameStyle, styleAfter, type ParsedLine, type Style } from './ansi'

/** The distinct styles a log may start lines with; past it a line starts plain. */
const maximumStyles = 4096

export class LogBuffer {
  private readonly decoder = new TextDecoder('utf-8')
  private readonly chunks: Uint8Array[] = []
  private bytes = 0
  /** Text that ends on a line feed (left out), one or more lines each. */
  private readonly blocks: string[] = []
  /** The first line of each block. */
  private readonly blockFirstLine: number[] = []
  private starts = new Uint32Array(1024)
  private styleIndexes = new Uint16Array(1024)
  private lines = 0
  private readonly styles: Style[] = [plain]
  private lastStyle: Style = plain
  private lastStyleIndex = 0
  /** The line after the last line feed, still open, and the style at its start. */
  private pending = ''
  private style: Style = plain

  /** Adds a chunk of the log. */
  append(chunk: Uint8Array): void {
    this.chunks.push(chunk)
    this.bytes += chunk.byteLength
    const decoded = this.decoder.decode(chunk, { stream: true })
    const lastFeed = decoded.lastIndexOf('\n')
    if (lastFeed === -1) {
      this.pending += decoded // no line ends: the open line grows, nothing is scanned yet
      return
    }
    const block = this.pending + decoded.slice(0, lastFeed)
    this.pending = decoded.slice(lastFeed + 1)
    this.addBlock(block)
  }

  private addBlock(block: string): void {
    this.blocks.push(block)
    this.blockFirstLine.push(this.lines)
    let start = 0
    for (;;) {
      const end = block.indexOf('\n', start)
      const lineEnd = end === -1 ? block.length : end
      this.addLine(start)
      this.style = styleAfter(block, start, lineEnd, this.style)
      if (end === -1) break
      start = end + 1
    }
  }

  private addLine(start: number): void {
    if (this.lines === this.starts.length) {
      const starts = new Uint32Array(this.starts.length * 2)
      starts.set(this.starts)
      this.starts = starts
      const styleIndexes = new Uint16Array(this.styleIndexes.length * 2)
      styleIndexes.set(this.styleIndexes)
      this.styleIndexes = styleIndexes
    }
    this.starts[this.lines] = start
    this.styleIndexes[this.lines] = this.styleIndex(this.style)
    this.lines++
  }

  private styleIndex(style: Style): number {
    if (style === this.lastStyle) return this.lastStyleIndex
    let index = this.styles.findIndex((known) => sameStyle(known, style))
    if (index === -1) {
      if (this.styles.length >= maximumStyles) return 0
      index = this.styles.push(style) - 1
    }
    this.lastStyle = style
    this.lastStyleIndex = index
    return index
  }

  /** Every line to show: the completed ones and the open one when it has text. */
  get count(): number {
    return this.lines + (this.pending.length > 0 ? 1 : 0)
  }

  /** The line at index, parsed and bounded (ansi.ts); the open line last. */
  line(index: number): ParsedLine {
    if (index >= this.lines) return parseLine(this.pending, this.style)
    const block = this.blockOf(index)
    const text = this.blocks[block]!
    const nextBlockFirst = this.blockFirstLine[block + 1] ?? this.lines
    const end = index + 1 < nextBlockFirst ? this.starts[index + 1]! - 1 : text.length
    return parseLine(text.slice(this.starts[index]!, end), this.styles[this.styleIndexes[index]!] ?? plain)
  }

  /** The block that holds the line: the last block whose first line is at or before it. */
  private blockOf(line: number): number {
    let low = 0
    let high = this.blockFirstLine.length - 1
    while (low < high) {
      const middle = (low + high + 1) >> 1
      if (this.blockFirstLine[middle]! <= line) low = middle
      else high = middle - 1
    }
    return low
  }

  /** The bytes appended so far. */
  get size(): number {
    return this.bytes
  }

  /** The raw log as received, for the download. */
  raw(): Blob {
    return new Blob(this.chunks as BlobPart[], { type: 'text/plain' })
  }
}
