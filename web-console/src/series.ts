import type { Sample } from './model'

export type Reading = keyof Omit<Sample, 'time'>
export type Slot = { time: number; current?: Sample; prior?: Sample }

// Keep missing seconds empty. Comparing by array position would shift both curves after a timeout.
export function seriesWindow(samples: Sample[], end: number, seconds = 60): Slot[] {
  const byTime = new Map(samples.map(sample => [sample.time, sample]))
  return Array.from({ length: seconds }, (_, i) => {
    const time = end - (seconds - 1 - i) * 1000
    return { time, current: byTime.get(time), prior: byTime.get(time - seconds * 1000) }
  })
}

export function changeRate(slot: Slot, key: Reading) {
  const previous = slot.prior?.[key]
  if (!slot.current || previous == null || previous === 0) return '—'
  const rate = (slot.current[key] / previous - 1) * 100
  return (rate > 0 ? '+' : '') + rate.toFixed(1) + '%'
}
