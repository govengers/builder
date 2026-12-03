// ANSI rendering of a run's log, safely: the parser turns bytes already decoded to text into
// lines of segments, each a plain string with a style of known values (a palette index, an RGB
// triple, flags). The view renders a segment as text in a span with classes and a colour it
// computes from numbers, never as HTML, so no byte of a log can inject markup. Every escape
// sequence other than SGR (colours and attributes) is dropped; a carriage return without a line
// feed starts its line again, as a terminal's progress bar does.

/** A colour: an index of the 256-colour palette, or an RGB triple. */
export type Colour = { index: number } | { rgb: [number, number, number] }

export interface Style {
  foreground?: Colour
  background?: Colour
  bold?: boolean
  dim?: boolean
  italic?: boolean
  underline?: boolean
}

export interface Segment {
  text: string
  style: Style
}

export type Line = Segment[]

const escape = '\u001b'

/** The longest escape sequence kept: a hyperlink's OSC with its URL fits; anything longer is a stray. */
const maximumSequence = 512

/**
 * A parser that keeps its state across chunks: the style in force, an escape sequence cut by the
 * chunk's end and the line not yet ended. push answers the lines that a chunk completed; the
 * open line is `current`.
 */
export class AnsiParser {
  private style: Style = {}
  private pending = ''
  private line: Line = []

  /** The lines the text completes. */
  push(text: string): Line[] {
    const completed: Line[] = []
    const input = this.pending + text
    this.pending = ''
    let plain = ''
    const flush = (): void => {
      if (plain !== '') this.append(plain)
      plain = ''
    }
    let index = 0
    while (index < input.length) {
      const character = input[index]!
      if (character === '\n') {
        flush()
        completed.push(this.line)
        this.line = []
        index++
      } else if (character === '\r') {
        flush()
        if (index + 1 >= input.length) {
          this.pending = '\r' // a CRLF may be cut by the chunk's end
          index++
        } else {
          if (input[index + 1] !== '\n') this.line = []
          index++
        }
      } else if (character === escape) {
        flush()
        const consumed = this.sequence(input, index)
        if (consumed === 0) {
          this.pending = input.slice(index) // cut by the chunk's end: wait for the rest
          break
        }
        index += consumed
      } else {
        plain += character
        index++
      }
    }
    flush()
    return completed
  }

  /** The line still open: what came after the last line feed. */
  get current(): Line {
    return this.line
  }

  private append(text: string): void {
    // control characters other than tab, newline and carriage return show nothing
    const visible = text.replace(/[\u0000-\u0008\u000b\u000c\u000e-\u001f\u007f]/g, '')
    if (visible === '') return
    const last = this.line[this.line.length - 1]
    if (last !== undefined && last.style === this.style) last.text += visible
    else this.line.push({ text: visible, style: this.style })
  }

  /**
   * Reads the escape sequence at index; answers its length, 0 when the text ends inside it. A
   * sequence never reaches past its line: a line feed before its end makes it a stray, and so does
   * a sequence longer than `maximumSequence`; a stray drops only its two characters of introducer,
   * so no log content can hide the text after it (a failure on the next line included).
   */
  private sequence(input: string, index: number): number {
    const kind = input[index + 1]
    if (kind === undefined) return 0
    if (kind !== '[' && kind !== ']') return 2 // a two-character escape: dropped
    for (let end = index + 2; end < input.length && end - index <= maximumSequence; end++) {
      const character = input[end]!
      if (character === '\n') return 2
      if (kind === '[' && /[\u0040-\u007e]/.test(character)) {
        if (character === 'm') this.select(input.slice(index + 2, end))
        return end - index + 1
      }
      // an operating system command (a title, a hyperlink) ends with BEL or ESC \
      if (kind === ']' && character === '\u0007') return end - index + 1
      if (kind === ']' && character === escape && input[end + 1] === '\\') return end - index + 2
    }
    return input.length - index > maximumSequence ? 2 : 0
  }

  /** Applies the parameters of an SGR sequence to the style in force; a new style object each time. */
  private select(parameters: string): void {
    const codes = parameters === '' ? [0] : parameters.split(/[;:]/).map((code) => Number.parseInt(code, 10) || 0)
    const style: Style = { ...this.style }
    for (let index = 0; index < codes.length; index++) {
      const code = codes[index]!
      if (code === 0) {
        for (const key of Object.keys(style) as (keyof Style)[]) delete style[key]
      } else if (code === 1) style.bold = true
      else if (code === 2) style.dim = true
      else if (code === 3) style.italic = true
      else if (code === 4) style.underline = true
      else if (code === 22) { delete style.bold; delete style.dim }
      else if (code === 23) delete style.italic
      else if (code === 24) delete style.underline
      else if (code >= 30 && code <= 37) style.foreground = { index: code - 30 }
      else if (code >= 90 && code <= 97) style.foreground = { index: code - 90 + 8 }
      else if (code === 39) delete style.foreground
      else if (code >= 40 && code <= 47) style.background = { index: code - 40 }
      else if (code >= 100 && code <= 107) style.background = { index: code - 100 + 8 }
      else if (code === 49) delete style.background
      else if (code === 38 || code === 48) {
        const [colour, used] = extendedColour(codes, index + 1)
        if (colour !== undefined) {
          if (code === 38) style.foreground = colour
          else style.background = colour
        }
        index += used
      }
    }
    this.style = style
  }
}

/** The colour of `5;n` or `2;r;g;b` at codes[from]; answers it and the codes it used. */
function extendedColour(codes: number[], from: number): [Colour | undefined, number] {
  const mode = codes[from]
  const clamp = (value: number | undefined): number => Math.min(255, Math.max(0, value ?? 0))
  if (mode === 5) return [{ index: clamp(codes[from + 1]) }, 2]
  if (mode === 2) return [{ rgb: [clamp(codes[from + 1]), clamp(codes[from + 2]), clamp(codes[from + 3])] }, 4]
  return [undefined, 0]
}

/** The 16 base colours are theme tokens (log.css); 16 to 255 are the xterm cube and grey ramp. */
export function colourCSS(colour: Colour): string {
  if ('rgb' in colour) return `rgb(${colour.rgb[0]} ${colour.rgb[1]} ${colour.rgb[2]})`
  const index = colour.index
  if (index < 16) return `var(--log-ansi-${index})`
  if (index >= 232) {
    const grey = 8 + (index - 232) * 10
    return `rgb(${grey} ${grey} ${grey})`
  }
  const cube = index - 16
  const level = (value: number): number => (value === 0 ? 0 : 55 + value * 40)
  return `rgb(${level(Math.floor(cube / 36))} ${level(Math.floor(cube / 6) % 6)} ${level(cube % 6)})`
}

/** The inline style of a segment for Vue's :style: colours only, computed from numbers. */
export function segmentStyle(style: Style): Record<string, string> {
  const css: Record<string, string> = {}
  if (style.foreground !== undefined) css['color'] = colourCSS(style.foreground)
  if (style.background !== undefined) css['background-color'] = colourCSS(style.background)
  return css
}

/** The classes of a segment's attributes. */
export function segmentClasses(style: Style): string[] {
  const classes: string[] = []
  if (style.bold === true) classes.push('log-bold')
  if (style.dim === true) classes.push('log-dim')
  if (style.italic === true) classes.push('log-italic')
  if (style.underline === true) classes.push('log-underline')
  return classes
}
