import { expect, it } from 'vitest'
import { seriesWindow, changeRate } from '../src/series'

const sample = (time: number, qps: number) => ({
  time, qps, avg_latency_ms: 5, p99_latency_ms: 18, error_rate: 0,
})

it('按秒对齐两段窗口，中间丢失的采样不填零', () => {
  const slots = seriesWindow([sample(1000, 12), sample(2000, 40), sample(61000, 18), sample(63000, 20)], 63000)
  expect(slots).toHaveLength(60)
  expect(slots[58].current).toBeUndefined()
  expect(slots[58].prior?.qps).toBe(40)
  expect(changeRate(slots[57], 'qps')).toBe('+50.0%')
  expect(changeRate(slots[58], 'qps')).toBe('—')
  expect(changeRate(slots[59], 'qps')).toBe('—')
})

it('无基准值、零基准和正常下降分别处理', () => {
  const [first, second] = seriesWindow([sample(0, 0), sample(1000, 100), sample(2000, 100), sample(3000, 75)], 3000, 2)
  expect(changeRate(first, 'qps')).toBe('—')
  expect(changeRate(second, 'qps')).toBe('-25.0%')
  expect(changeRate(second, 'error_rate')).toBe('—')
})
