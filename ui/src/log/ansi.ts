// ANSI rendering of a run's log, safely and within bounds. A line is parsed into segments, each a
// plain string with a style of known values (a palette index, an RGB triple, flags); the view
// renders a segment as text in a span with classes and a colour it computes from numbers, never as
// HTML, so no byte of a log can inject markup. Every escape sequence other than SGR (colours and
// attributes) is dropped; a sequence never reaches past its line nor past `maximumSequence`
// characters, so a stray one hides nothing after it. A carriage return without a line feed starts
// its line again, as a terminal's progress bar does. A line shows at most `maximumLineCharacters`
// characters in at most `maximumSegments` segments (equal neighbours merged); the rest is counted
// as cut, and the raw log stays downloadable (LogView.vue).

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

/** A line as the view renders it: its segments and how many characters of it were cut. */
export interface ParsedLine {
  segments: Segment[]
  cut: number
}

export const plain: Style = Object.freeze({}) as Style

/** The longest escape sequence kept: a hyperlink's OSC with its URL fits; anything longer is a stray. */
export const maximumSequence = 512
/** The characters a line shows; a longer line is cut there (B71: a log line may be 16 MiB). */
export const maximumLineCharacters = 4096
/** The segments a line shows; past it the text keeps the last segment's style. */
export const maximumSegments = 256
/** The characters of a line a render scans at most, escape sequences included. */
const maximumScan = maximumLineCharacters * 16

const escape = '\u001b'

/**
 * The escape sequence at index of a line: its length and, for SGR, its parameters. A sequence
 * that does not end on its line or within maximumSequence is a stray of two characters.
 */
function sequenceAt(line: string, index: number, lineEnd = line.length): { length: number; select?: string } {
  const kind = index + 1 < lineEnd ? line[index + 1] : undefined
  if (kind === undefined) return { length: 1 }
  if (kind !== '[' && kind !== ']') return { length: 2 }
  const limit = Math.min(lineEnd, index + maximumSequence)
  for (let end = index + 2; end < limit; end++) {
    const character = line[end]!
    if (kind === '[' && character >= '@' && character <= '~') {
      return character === 'm' ? { length: end - index + 1, select: line.slice(index + 2, end) } : { length: end - index + 1 }
    }
    // an operating system command (a title, a hyperlink) ends with BEL or ESC \
    if (kind === ']' && character === '\u0007') return { length: end - index + 1 }
    if (kind === ']' && character === escape && end + 1 < lineEnd && line[end + 1] === '\\') return { length: end - index + 2 }
  }
  return { length: 2 }
}

/** The style after an SGR sequence's parameters; the same object when nothing changed. */
export function applySelect(style: Style, parameters: string): Style {
  const codes = parameters === '' ? [0] : parameters.split(/[;:]/).map((code) => Number.parseInt(code, 10) || 0)
  let next: Style = { ...style }
  for (let index = 0; index < codes.length; index++) {
    const code = codes[index]!
    if (code === 0) next = {}
    else if (code === 1) next.bold = true
    else if (code === 2) next.dim = true
    else if (code === 3) next.italic = true
    else if (code === 4) next.underline = true
    else if (code === 22) { delete next.bold; delete next.dim }
    else if (code === 23) delete next.italic
    else if (code === 24) delete next.underline
    else if (code >= 30 && code <= 37) next.foreground = { index: code - 30 }
    else if (code >= 90 && code <= 97) next.foreground = { index: code - 90 + 8 }
    else if (code === 39) delete next.foreground
    else if (code >= 40 && code <= 47) next.background = { index: code - 40 }
    else if (code >= 100 && code <= 107) next.background = { index: code - 100 + 8 }
    else if (code === 49) delete next.background
    else if (code === 38 || code === 48) {
      const [colour, used] = extendedColour(codes, index + 1)
      if (colour !== undefined) {
        if (code === 38) next.foreground = colour
        else next.background = colour
      }
      index += used
    }
  }
  if (sameStyle(next, style)) return style
  return Object.keys(next).length === 0 ? plain : next
}

/** Whether two styles render the same. */
export function sameStyle(first: Style, second: Style): boolean {
  if (first === second) return true
  return first.bold === second.bold && first.dim === second.dim && first.italic === second.italic && first.underline === second.underline &&
    sameColour(first.foreground, second.foreground) && sameColour(first.background, second.background)
}

function sameColour(first: Colour | undefined, second: Colour | undefined): boolean {
  if (first === undefined || second === undefined) return first === second
  if ('index' in first) return 'index' in second && first.index === second.index
  return 'rgb' in second && first.rgb[0] === second.rgb[0] && first.rgb[1] === second.rgb[1] && first.rgb[2] === second.rgb[2]
}

/**
 * Walks the lines of a block once, in linear time: calls line(start, style) with each line's
 * start offset and the style in force at it, and answers the style after the block. Escape
 * sequences are found with one forward search over the whole block, never one per line.
 */
export function eachLine(block: string, style: Style, line: (start: number, style: Style) => void): Style {
  let current = style
  let start = 0
  let nextEscape = block.indexOf(escape)
  for (;;) {
    const feed = block.indexOf('\n', start)
    const end = feed === -1 ? block.length : feed
    line(start, current)
    while (nextEscape !== -1 && nextEscape < end) {
      const sequence = sequenceAt(block, nextEscape, end)
      if (sequence.select !== undefined) current = applySelect(current, sequence.select)
      nextEscape = block.indexOf(escape, nextEscape + sequence.length)
    }
    if (feed === -1) return current
    start = feed + 1
  }
}

/** The style in force after the text, its SGR sequences applied. */
export function styleAfter(text: string, style: Style): Style {
  return eachLine(text, style, () => undefined)
}

/** Parses one line (no line feed in it) from the style in force at its start. */
export function parseLine(line: string, style: Style): ParsedLine {
  let segments: Segment[] = []
  let shown = 0
  let current = style
  let index = 0
  /** Appends a piece of text; answers how many of its characters fit before the line's cut. */
  const append = (text: string): number => {
    let taken = 0
    let visible = ''
    for (; taken < text.length && shown + visible.length < maximumLineCharacters; taken++) {
      const code = text.charCodeAt(taken)
      if (code > 0x1f && code !== 0x7f || code === 0x09) visible += text[taken]
    }
    if (visible === '') return taken
    shown += visible.length
    const last = segments[segments.length - 1]
    if (last !== undefined && (sameStyle(last.style, current) || segments.length >= maximumSegments)) last.text += visible
    else segments.push({ text: visible, style: current })
    return taken
  }
  const limit = Math.min(line.length, maximumScan)
  while (index < limit && shown < maximumLineCharacters) {
    const next = nextControl(line, index, limit)
    if (next > index) {
      const taken = append(line.slice(index, next))
      if (taken < next - index) {
        index += taken // the line is full here: the rest is cut
        break
      }
    }
    if (next >= limit) {
      index = limit
      break
    }
    if (line[next] === '\r') {
      if (next + 1 < line.length) {
        segments = []
        shown = 0
      }
      index = next + 1
    } else {
      const sequence = sequenceAt(line, next)
      if (sequence.select !== undefined) current = applySelect(current, sequence.select)
      index = next + sequence.length
    }
  }
  // what follows the last character shown, escape sequences included
  return { segments, cut: Math.max(0, line.length - index) }
}

/** The index of the next escape or carriage return at or after from, or limit. */
function nextControl(line: string, from: number, limit: number): number {
  for (let index = from; index < limit; index++) {
    const character = line[index]
    if (character === escape || character === '\r') return index
  }
  return limit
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
