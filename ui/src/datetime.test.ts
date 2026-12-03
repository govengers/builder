import { expect, test } from 'bun:test'
import { formatDate, formatDateTime } from './datetime'

test('dates and times read dd.MM.yyyy HH:mm:ss in local time, 24 hours, padded', () => {
  const local = new Date(2026, 11, 3, 9, 5, 7) // 3 December 2026, 09:05:07 local
  expect(formatDateTime(local)).toBe('03.12.2026 09:05:07')
  expect(formatDate(local)).toBe('03.12.2026')
  expect(formatDateTime(new Date(2026, 0, 31, 23, 59, 59).getTime())).toBe('31.01.2026 23:59:59')
  expect(formatDateTime(local.toISOString())).toBe('03.12.2026 09:05:07')
})

test('an invalid date is a dash, never "Invalid Date"', () => {
  expect(formatDateTime('not a date')).toBe('-')
  expect(formatDate(Number.NaN)).toBe('-')
})
