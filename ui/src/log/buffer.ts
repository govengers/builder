// The lines of a log as it arrives, in bounded memory however the log is shaped or framed (B71:
// up to 16 MiB, in frames of any size). The bytes go into one growing byte store, decoded as UTF-8
// in batches (when the view reads, or past a mebibyte), never per frame; the text is kept in
// blocks that end on a line feed, and a line is a start offset (4 bytes) and the index of the
// style in force at its start (2 bytes), outside Vue's reactivity. Each block is scanned once, in
// linear time (ansi.ts eachLine). Nothing is parsed into segments ahead: the view asks for the
// lines in its window (`line`), which ansi.ts parses and bounds then. The raw bytes are the
// download.
import { eachLine, parseLine, plain, sameStyle, type ParsedLine, type Style } from './ansi'

/** The distinct styles a log may start lines with; past it a line starts plain. */
const maximumStyles = 4096
/** Bytes received but not decoded yet, at most: past it they are decoded at once. */
const decodeBatch = 1 << 20

export class LogBuffer {
  private readonly decoder = new TextDecoder('utf-8')
  private bytes = new Uint8Array(64 << 10)
  private received = 0
  private decoded = 0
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

  /** Adds a chunk of the log: copied into the byte store, decoded later. */
  append(chunk: Uint8Array): void {
    if (this.received + chunk.byteLength > this.bytes.length) {
      let capacity = this.bytes.length * 2
      while (capacity < this.received + chunk.byteLength) capacity *= 2
      const grown = new Uint8Array(capacity)
      grown.set(this.bytes.subarray(0, this.received))
      this.bytes = grown
    }
    this.bytes.set(chunk, this.received)
    this.received += chunk.byteLength
    if (this.received - this.decoded >= decodeBatch) this.sync()
  }

  /** Decodes what arrived since the last time and splits it into lines. */
  private sync(): void {
    if (this.decoded === this.received) return
    const text = this.decoder.decode(this.bytes.subarray(this.decoded, this.received), { stream: true })
    this.decoded = this.received
    const lastFeed = text.lastIndexOf('\n')
    if (lastFeed === -1) {
      this.pending += text
      return
    }
    const block = this.pending + text.slice(0, lastFeed)
    this.pending = text.slice(lastFeed + 1)
    this.blocks.push(block)
    this.blockFirstLine.push(this.lines)
    this.style = eachLine(block, this.style, (start, style) => this.addLine(start, style))
  }

  private addLine(start: number, style: Style): void {
    if (this.lines === this.starts.length) {
      const starts = new Uint32Array(this.starts.length * 2)
      starts.set(this.starts)
      this.starts = starts
      const styleIndexes = new Uint16Array(this.styleIndexes.length * 2)
      styleIndexes.set(this.styleIndexes)
      this.styleIndexes = styleIndexes
    }
    this.starts[this.lines] = start
    this.styleIndexes[this.lines] = this.styleIndex(style)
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
    this.sync()
    return this.lines + (this.pending.length > 0 ? 1 : 0)
  }

  /** The line at index, parsed and bounded (ansi.ts); the open line last. */
  line(index: number): ParsedLine {
    this.sync()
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
    return this.received
  }

  /** The raw log as received, for the download. */
  raw(): Blob {
    return new Blob([this.bytes.slice(0, this.received)], { type: 'text/plain' })
  }
}
