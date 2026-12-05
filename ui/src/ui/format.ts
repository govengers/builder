// govengers/ui format @ 9fe8ba1, without its date functions: builder writes every date and time
// through ui/src/datetime.ts only (docs/ui.md).
// The formatting helpers every page uses (D34): Intl for numbers and sizes.
// Pass the app locale; never format in a component with a hard-coded locale.
/** "1h 05m", "12s": a duration in seconds, compact. */
export function formatSpan(seconds: number): string {
  const total = Math.max(0, Math.round(seconds))
  const hours = Math.floor(total / 3600)
  const minutes = Math.floor((total % 3600) / 60)
  const rest = total % 60
  if (hours > 0) return `${hours}h ${String(minutes).padStart(2, '0')}m`
  if (minutes > 0) return `${minutes}m ${String(rest).padStart(2, '0')}s`
  return `${rest}s`
}

export function formatBytes(bytes: number, locale: string): string {
  const units = ['byte', 'kilobyte', 'megabyte', 'gigabyte', 'terabyte'] as const
  let value = bytes
  let index = 0
  while (Math.abs(value) >= 1024 && index < units.length - 1) {
    value /= 1024
    index += 1
  }
  if (index === 0) return `${new Intl.NumberFormat(locale).format(value)} B`
  return new Intl.NumberFormat(locale, { style: 'unit', unit: units[index]!, unitDisplay: 'short', maximumFractionDigits: 1 }).format(value)
}

export function formatNumber(value: number, locale: string, options: Intl.NumberFormatOptions = {}): string {
  return new Intl.NumberFormat(locale, options).format(value)
}

/** `options` cannot change the style or the currency: `{ signDisplay: 'exceptZero' }` for a change. */
export function formatCurrency(value: number, locale: string, currency: string, options: Intl.NumberFormatOptions = {}): string {
  return new Intl.NumberFormat(locale, { ...options, style: 'currency', currency }).format(value)
}

export function formatPercent(fraction: number, locale: string, digits = 0): string {
  return new Intl.NumberFormat(locale, { style: 'percent', maximumFractionDigits: digits }).format(fraction)
}
