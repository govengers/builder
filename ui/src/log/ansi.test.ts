import { describe, expect, test } from 'bun:test'
import { AnsiParser, colourCSS, segmentClasses, segmentStyle } from './ansi'
import { LogBuffer } from './buffer'

const text = (line: { text: string }[]): string => line.map((segment) => segment.text).join('')

describe('ansi', () => {
  test('colours and attributes become styles, a reset clears them', () => {
    const parser = new AnsiParser()
    const [line] = parser.push('\u001b[1;31mFAIL\u001b[0m ok \u001b[38;5;208mX\u001b[38;2;1;2;3mY\u001b[39mZ\n')
    expect(line!.map((segment) => segment.text)).toEqual(['FAIL', ' ok ', 'X', 'Y', 'Z'])
    expect(line![0]!.style).toEqual({ bold: true, foreground: { index: 1 } })
    expect(line![1]!.style).toEqual({})
    expect(colourCSS(line![2]!.style.foreground!)).toBe('rgb(255 135 0)')
    expect(segmentStyle(line![3]!.style)).toEqual({ color: 'rgb(1 2 3)' })
    expect(segmentClasses(line![0]!.style)).toEqual(['log-bold'])
    expect(segmentStyle(line![4]!.style)).toEqual({})
  })

  test('markup in a log is text: it never becomes an element', () => {
    const [line] = new AnsiParser().push('<img src=x onerror=alert(1)>\u001b[31m<script>\n')
    expect(text(line!)).toBe('<img src=x onerror=alert(1)><script>')
    // a style is numbers and flags only: nothing of the log reaches a CSS value
    expect(segmentStyle(line![1]!.style)).toEqual({ color: 'var(--log-ansi-1)' })
  })

  test('an escape sequence cut by a chunk boundary waits for its rest', () => {
    const parser = new AnsiParser()
    expect(parser.push('a\u001b[3')).toEqual([])
    const [line] = parser.push('2mb\n')
    expect(line).toEqual([{ text: 'a', style: {} }, { text: 'b', style: { foreground: { index: 2 } } }])
  })

  test('other sequences and control characters are dropped, a bare carriage return restarts the line', () => {
    const parser = new AnsiParser()
    const lines = parser.push('\u001b]0;title\u0007\u001b[2Kx\u0007y\n10%\r50%\r100%\r\ndone\r')
    expect(lines.map(text)).toEqual(['xy', '100%'])
    expect(text(parser.push('\n')[0]!)).toBe('done')
  })

  test('an unterminated sequence hides nothing after its line, whatever the chunks', () => {
    const parser = new AnsiParser()
    const lines = [...parser.push('build \u001b]8;;https://example.com'), ...parser.push('\n--- FAIL: TestHidden\n')]
    expect(lines.map(text)).toEqual(['build 8;;https://example.com', '--- FAIL: TestHidden'])
    const long = new AnsiParser().push(`\u001b]0;${'x'.repeat(600)}`)
    expect(long).toEqual([])
    const csi = new AnsiParser().push('\u001b[12;34\nnext\n')
    expect(csi.map(text)).toEqual(['12;34', 'next'])
  })

  test('a long unterminated sequence turns into text once past the bound', () => {
    const parser = new AnsiParser()
    parser.push(`\u001b]0;${'x'.repeat(600)}`)
    expect(text(parser.current)).toBe(`0;${'x'.repeat(600)}`)
  })

  test('the style carries over to the next line until reset', () => {
    const lines = new AnsiParser().push('\u001b[32mone\ntwo\u001b[m\nthree\n')
    expect(lines.map((line) => line[0]!.style.foreground)).toEqual([{ index: 2 }, { index: 2 }, undefined])
  })
})

describe('buffer', () => {
  test('UTF-8 split across chunks decodes whole, the open line counts', () => {
    const buffer = new LogBuffer()
    const bytes = new TextEncoder().encode('grün\nweiter')
    buffer.append(bytes.slice(0, 4)) // inside the ü
    buffer.append(bytes.slice(4))
    expect(text(buffer.line(0))).toBe('grün')
    expect(buffer.count).toBe(2)
    expect(text(buffer.line(1))).toBe('weiter')
    expect(buffer.size).toBe(bytes.byteLength)
  })

  test('16 MiB of log parse in a few seconds at most', () => {
    const buffer = new LogBuffer()
    const chunk = new TextEncoder().encode('\u001b[32mok\u001b[0m   github.com/example/project/internal/package 0.123s coverage: 81.2% of statements\n'.repeat(8192))
    const started = performance.now()
    for (let sent = 0; sent < 16 << 20; sent += chunk.byteLength) buffer.append(chunk)
    expect(performance.now() - started).toBeLessThan(5000)
    expect(buffer.count).toBeGreaterThan(150_000)
  })
})
