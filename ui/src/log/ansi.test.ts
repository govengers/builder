import { describe, expect, test } from 'bun:test'
import { colourCSS, maximumLineCharacters, maximumSegments, parseLine, plain, segmentClasses, segmentStyle, styleAfter } from './ansi'
import { LogBuffer } from './buffer'

const text = (line: { segments: { text: string }[] }): string => line.segments.map((segment) => segment.text).join('')
const encode = (value: string): Uint8Array => new TextEncoder().encode(value)

/**
 * What a run cost, in counts a busy host does not change: the characters its string searches passed
 * over, and how often and how many bytes it decoded. Seconds would fail with the host's load.
 */
function work(run: () => void): { searched: number; decodes: number; decoded: number } {
  const done = { searched: 0, decodes: 0, decoded: 0 }
  const indexOf = String.prototype.indexOf
  const decode = TextDecoder.prototype.decode
  String.prototype.indexOf = function (this: string, search: string, from = 0): number {
    const found = indexOf.call(this, search, from)
    done.searched += Math.max(0, (found === -1 ? this.length : found + 1) - from)
    return found
  }
  TextDecoder.prototype.decode = function (this: TextDecoder, input, options): string {
    done.decodes++
    done.decoded += input?.byteLength ?? 0
    return decode.call(this, input, options)
  }
  try {
    run()
  } finally {
    String.prototype.indexOf = indexOf
    TextDecoder.prototype.decode = decode
  }
  return done
}

/** A buffer fed the text in chunks of the given sizes, the rest in one. */
function buffer(value: string, ...sizes: number[]): LogBuffer {
  const log = new LogBuffer()
  const bytes = encode(value)
  let at = 0
  for (const size of sizes) {
    log.append(bytes.slice(at, at + size))
    at += size
  }
  log.append(bytes.slice(at))
  return log
}

describe('ansi', () => {
  test('colours and attributes become styles, a reset clears them, equal neighbours merge', () => {
    const line = parseLine('\u001b[1;31mFAIL\u001b[0m ok \u001b[38;5;208mX\u001b[38;2;1;2;3mY\u001b[39mZ\u001b[0m\u001b[mW', plain)
    expect(line.segments.map((segment) => segment.text)).toEqual(['FAIL', ' ok ', 'X', 'Y', 'ZW'])
    expect(line.segments[0]!.style).toEqual({ bold: true, foreground: { index: 1 } })
    expect(colourCSS(line.segments[2]!.style.foreground!)).toBe('rgb(255 135 0)')
    expect(segmentStyle(line.segments[3]!.style)).toEqual({ color: 'rgb(1 2 3)' })
    expect(segmentClasses(line.segments[0]!.style)).toEqual(['log-bold'])
    expect(segmentStyle(line.segments[4]!.style)).toEqual({})
  })

  test('markup in a log is text: it never becomes an element', () => {
    const line = parseLine('<img src=x onerror=alert(1)>\u001b[31m<script>', plain)
    expect(text(line)).toBe('<img src=x onerror=alert(1)><script>')
    // a style is numbers and flags only: nothing of the log reaches a CSS value
    expect(segmentStyle(line.segments[1]!.style)).toEqual({ color: 'var(--log-ansi-1)' })
  })

  test('a plain line just past the shown length says what it cut', () => {
    expect(parseLine('p'.repeat(maximumLineCharacters + 1), plain).cut).toBe(1)
    expect(parseLine('q'.repeat(65_536), plain).cut).toBe(65_536 - maximumLineCharacters)
  })

  test('a cut line counts the characters after the last one shown', () => {
    const line = parseLine('x'.repeat(100_000), plain)
    expect(text(line)).toHaveLength(maximumLineCharacters)
    expect(line.cut).toBe(100_000 - maximumLineCharacters)
    expect(parseLine('y'.repeat(maximumLineCharacters), plain).cut).toBe(0)
    const coloured = parseLine(`\u001b[31m${'z'.repeat(5000)}`, plain)
    expect(coloured.cut).toBe(5000 - maximumLineCharacters)
  })

  test('other sequences and control characters are dropped, a bare carriage return restarts the line', () => {
    expect(text(parseLine('\u001b]0;title\u0007\u001b[2Kx\u0007y', plain))).toBe('xy')
    expect(text(parseLine('10%\r50%\r100%\r', plain))).toBe('100%')
  })

  test('an unterminated sequence hides nothing after it', () => {
    const log = buffer('build \u001b]8;;https://example.com\n--- FAIL: TestHidden\n', 9)
    expect(text(log.line(0))).toBe('build 8;;https://example.com')
    expect(text(log.line(1))).toBe('--- FAIL: TestHidden')
    expect(text(parseLine(`\u001b]0;${'x'.repeat(600)}`, plain))).toBe(`0;${'x'.repeat(600)}`)
    expect(text(parseLine('\u001b[12;34', plain))).toBe('12;34')
  })

  test('the style carries over to the next line until reset, also across chunks', () => {
    const log = buffer('\u001b[32mone\ntwo\u001b[m\nthree\n', 3, 2)
    expect([0, 1, 2].map((index) => log.line(index).segments[0]!.style.foreground)).toEqual([{ index: 2 }, { index: 2 }, undefined])
    expect(styleAfter('\u001b[31ma\u001b[1mb', plain)).toEqual({ foreground: { index: 1 }, bold: true })
  })
})

describe('buffer', () => {
  test('UTF-8 split across chunks decodes whole, the open line counts', () => {
    const log = buffer('grün\nweiter', 4) // inside the ü
    expect(text(log.line(0))).toBe('grün')
    expect(log.count).toBe(2)
    expect(text(log.line(1))).toBe('weiter')
    expect(log.size).toBe(encode('grün\nweiter').byteLength)
  })

  test('a 16 MiB line of styles is shown cut, in bounded segments', () => {
    const log = new LogBuffer()
    // styles thick where the line is shown, far past maximumSegments, and sparse over the rest: the
    // work is the line's length, not millions of sequences, which on a busy host outlast the test
    log.append(encode('\u001b[31ma\u001b[32mb'.repeat(maximumSegments * 16)))
    const chunk = encode(`${'x'.repeat(65_536)}\u001b[31ma\u001b[32mb`)
    for (let sent = 0; sent < 16 << 20; sent += chunk.byteLength) log.append(chunk)
    log.append(encode('\nnext\n'))
    const line = log.line(0)
    expect(line.segments.length).toBeLessThanOrEqual(maximumSegments)
    expect(text(line).length).toBe(maximumLineCharacters)
    expect(line.cut).toBeGreaterThan(15 << 20)
    expect(text(log.line(1))).toBe('next')
    expect(log.line(1).segments[0]!.style.foreground).toEqual({ index: 2 }) // the style at the end of the cut line
  })

  test('16 MiB of the shortest lines stay within a small multiple of the log', () => {
    Bun.gc(true)
    const before = process.memoryUsage().heapUsed
    const log = new LogBuffer()
    const chunk = encode('x\n'.repeat(32_768))
    const done = work(() => {
      for (let sent = 0; sent < 16 << 20; sent += chunk.byteLength) log.append(chunk)
    })
    expect(done.decoded).toBeLessThanOrEqual(16 << 20) // every byte once
    Bun.gc(true)
    const grown = process.memoryUsage().heapUsed - before
    expect(log.count).toBe(8 << 20)
    expect(text(log.line((8 << 20) - 1))).toBe('x')
    // the raw bytes (16 MiB) and the text, 6 bytes per line besides: never a segment per line
    expect(grown).toBeLessThan(160 << 20)
  })

  test('short plain lines in one chunk are scanned in linear time', () => {
    const log = new LogBuffer()
    const block = 'ab\n'.repeat(1 << 16)
    const done = work(() => {
      log.append(encode(block))
      expect(log.count).toBe(1 << 16)
    })
    // one search for line feeds and one for escapes over the block, never a search per line to its end
    expect(done.searched).toBeGreaterThan(block.length / 2)
    expect(done.searched).toBeLessThan(3 * block.length)
  })

  test('a mebibyte in one-byte frames costs about its size', () => {
    const frames = encode('\u001b[32mok\u001b[0m line\n'.repeat(61_681)).slice(0, 1 << 20)
    Bun.gc(true)
    const before = process.memoryUsage().heapUsed
    const log = new LogBuffer()
    const done = work(() => {
      for (let index = 0; index < frames.byteLength; index++) log.append(frames.subarray(index, index + 1))
      expect(log.count).toBeGreaterThan(61_000)
    })
    expect(done.decodes).toBeLessThanOrEqual(2) // decoded in batches, never per frame
    expect(done.decoded).toBe(1 << 20)
    Bun.gc(true)
    expect(process.memoryUsage().heapUsed - before).toBeLessThan(16 << 20)
    expect(log.size).toBe(1 << 20)
  })

  test('16 MiB of coloured test output are parsed in linear time', () => {
    const chunk = encode('\u001b[32mok\u001b[0m   github.com/example/project/internal/package 0.123s coverage: 81.2% of statements\n'.repeat(8192))
    const log = new LogBuffer()
    const done = work(() => {
      for (let sent = 0; sent < 16 << 20; sent += chunk.byteLength) log.append(chunk)
      for (let index = 0; index < 200; index++) log.line(index * 700)
    })
    expect(done.decoded).toBeLessThanOrEqual(log.size) // every byte once
    expect(done.searched).toBeGreaterThan(8 << 20)
    expect(done.searched).toBeLessThan(3 * (16 << 20))
    expect(log.count).toBeGreaterThan(150_000)
  })
})
