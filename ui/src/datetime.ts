// The one way the UI writes a date or a time: `dd.MM.yyyy HH:mm:ss`, a date alone `dd.MM.yyyy`,
// in the browser's time zone, 24 hours, whatever the browser's locale. Pages never format a date
// with toLocaleString or Intl defaults (docs/ui.md); durations are runs/time.ts's formatClock.

type DateInput = Date | string | number

const pad = (value: number, width = 2): string => String(value).padStart(width, '0')

function toDate(value: DateInput): Date | undefined {
  const date = value instanceof Date ? value : new Date(value)
  return Number.isNaN(date.getTime()) ? undefined : date
}

/** `dd.MM.yyyy`; an invalid input is `-`. */
export function formatDate(value: DateInput): string {
  const date = toDate(value)
  if (date === undefined) return '-'
  return `${pad(date.getDate())}.${pad(date.getMonth() + 1)}.${pad(date.getFullYear(), 4)}`
}

/** `dd.MM.yyyy HH:mm:ss`; an invalid input is `-`. */
export function formatDateTime(value: DateInput): string {
  const date = toDate(value)
  if (date === undefined) return '-'
  return `${formatDate(date)} ${pad(date.getHours())}:${pad(date.getMinutes())}:${pad(date.getSeconds())}`
}

/** `HH:mm` of an instant in the browser's time zone; an invalid input is `-`. */
export function formatClockTime(value: DateInput): string {
  const date = toDate(value)
  if (date === undefined) return '-'
  return `${pad(date.getHours())}:${pad(date.getMinutes())}`
}

/**
 * A calendar day the server names (`YYYY-MM-DD`, a day of its TIME_ZONE): `dd.MM.yyyy`, or
 * `dd.MM.` without the year. Read as written, never as an instant, so no time zone moves it; an
 * invalid input is `-`.
 */
export function formatCalendarDay(day: string, withYear = true): string {
  const parts = /^(\d{4})-(\d{2})-(\d{2})$/.exec(day)
  if (parts === null) return '-'
  return withYear ? `${parts[3]}.${parts[2]}.${parts[1]}` : `${parts[3]}.${parts[2]}.`
}
