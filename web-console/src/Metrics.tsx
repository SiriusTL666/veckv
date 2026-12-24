// Lucian UX/UI Prompt #400 · MIT License (c) 2026 Seokwoooo · https://lucianlabs.dev/uxui-prompt/#400
import { useEffect, useMemo, useRef, useState } from 'react'
import type { KeyboardEvent, PointerEvent } from 'react'
import { init, use } from 'echarts/core'
import type { ECharts, EChartsCoreOption } from 'echarts/core'
import { LineChart } from 'echarts/charts'
import { GridComponent } from 'echarts/components'
import { CanvasRenderer } from 'echarts/renderers'
import { count, timeOf, topology } from './model'
import type { Sample, Status } from './model'
import type { Entry } from './events'
import { seriesWindow, changeRate } from './series'
import type { Reading, Slot } from './series'
import { Dialog } from './ui'
import { NodeBars } from './NodeBars'

use([LineChart, GridComponent, CanvasRenderer])

const names = { qps: '实时 QPS', avg_latency_ms: '平均延迟', p99_latency_ms: 'P99 延迟', error_rate: '错误率' }
const singles: Reading[][] = [['qps'], ['avg_latency_ms'], ['p99_latency_ms']]
const delays: Reading[] = ['avg_latency_ms', 'p99_latency_ms']
const unit = (key: Reading) => key === 'qps' ? '' : key === 'error_rate' ? '%' : 'ms'
const format = (value: number | undefined, key: Reading) => value == null ? '—'
  : key === 'qps' ? count(value) : key === 'error_rate' ? (value * 100).toFixed(2) : value.toFixed(1)

type Cursor = { index: number; source: string }
type PlotProps = {
  data: Slot[]; fields: Reading[]; cursor: Cursor | null; setCursor: (cursor: Cursor | null) => void
  large?: boolean; compare?: boolean; events?: Entry[]
}
function navigate(e: KeyboardEvent, source: string, index: number, set: PlotProps['setCursor']) {
  if (e.key === 'Escape' && index >= 0) {
    e.preventDefault()
    e.stopPropagation()
    set(null)
    return
  }
  const delta = e.key === 'ArrowRight' ? 1 : e.key === 'ArrowLeft' ? -1 : 0
  if (!delta) return
  e.preventDefault()
  set({ source, index: Math.max(0, Math.min(59, (index < 0 ? 59 : index) + delta)) })
}

function Plot({ data, fields, cursor, setCursor, large, compare, events }: PlotProps) {
  const el = useRef<HTMLSpanElement>(null)
  const chart = useRef<ECharts>()
  const source = fields[0]
  const active = cursor?.index ?? -1
  const slot = data[active]
  const percent = active / (data.length - 1) * 100
  const inset = large ? { left: 48, right: 24, top: 8, bottom: 24 } : { left: 4, right: 4, top: 4, bottom: 4 }

  useEffect(() => {
    const instance = init(el.current!, undefined, { renderer: 'canvas' })
    chart.current = instance
    const observer = new ResizeObserver(() => instance.resize())
    observer.observe(el.current!)
    return () => { observer.disconnect(); instance.dispose() }
  }, [])

  useEffect(() => {
    const styles = getComputedStyle(el.current!)
    const color = (name: string) => styles.getPropertyValue(name).trim()
    const series = fields.flatMap((key, i) => {
      const ink = fields.length > 1 && !i ? color('--secondary') : color('--accent')
      const current = {
        name: names[key], type: 'line', smooth: .36, smoothMonotone: 'x', symbol: 'circle', showAllSymbol: true,
        symbolSize: (_: number, params: { dataIndex: number }) =>
          params.dataIndex === (active === -1 ? data.length - 1 : active) ? (active < 0 ? 4 : 6) : 0,
        lineStyle: { color: ink, width: large ? 2 : 1.5 }, itemStyle: { color: ink }, silent: true,
        data: data.map(s => s.current?.[key] ?? null),
      }
      if (!compare) return [current]
      return [current, {
        ...current, name: '前一分钟 · ' + names[key], symbol: 'none',
        lineStyle: { color: ink, opacity: .45, type: 'dashed', width: 1.5 },
        data: data.map(s => s.prior?.[key] ?? null),
      }]
    })
    const options: EChartsCoreOption = {
      animation: false,
      grid: inset,
      textStyle: { fontFamily: color('--mono') },
      xAxis: { show: !!large, type: 'category', boundaryGap: false, data: data.map(s => timeOf(s.time)),
        axisLabel: { color: color('--muted'), hideOverlap: true, fontSize: 11 },
        axisLine: { show: false }, axisTick: { show: false } },
      yAxis: { show: !!large, type: 'value', scale: !large, splitNumber: 3,
        axisLabel: { color: color('--muted'), fontSize: 11 },
        min: large ? 0 : ({ min, max }: { min: number; max: number }) => Math.max(0, min - (max - min) * .2),
        splitLine: { lineStyle: { color: color('--line'), width: 1 } } },
      series,
    }
    chart.current?.setOption(options, { notMerge: true })
  }, [data, fields, large, compare, active])

  function pick(e: PointerEvent<HTMLSpanElement>) {
    const r = e.currentTarget.getBoundingClientRect()
    const index = Math.max(0, Math.min(data.length - 1, Math.round((e.clientX - r.left) / r.width * (data.length - 1))))
    if (index !== active || cursor?.source !== source) setCursor({ source, index })
  }
  return <span className={large ? 'large-chart' : 'spark'}>
    <span className="plot-canvas" ref={el} aria-hidden="true" />
    <span className="u400-ov" style={inset} tabIndex={large ? 0 : undefined} role={large ? 'img' : undefined}
      aria-label={large ? names[source] + '，方向键查看采样时间' : undefined}
      onPointerMove={pick} onPointerDown={pick} onPointerLeave={() => setCursor(null)} onBlur={() => setCursor(null)}
      onKeyDown={e => navigate(e, source, active, setCursor)}>
      {events?.map(event => {
        const index = data.findIndex(s => s.time === Math.floor(event.time / 1000) * 1000)
        return index < 0 ? null : <i key={event.id} className="u400-ev" style={{ left: index / (data.length - 1) * 100 + '%' }} />
      })}
      {slot && <i className="u400-xh" style={{ left: percent + '%' }} />}
      {slot && cursor?.source === source && <span className={'chart-tip ' + (percent > 50 ? 'tip-end' : '')}
        role="tooltip" style={large ? { left: percent + '%' } : undefined}>
        <b>{timeOf(slot.time)}</b>
        {fields.map(key => <span key={key}>{large && names[key] + ' '}{format(slot.current?.[key], key)} {unit(key)}
          {compare && <span> · {changeRate(slot, key)}</span>}</span>)}
        {events?.filter(e => e.time >= slot.time && e.time < slot.time + 1000).map(e => <span key={e.id}>{e.title}</span>)}
      </span>}
    </span>
  </span>
}

type Props = { samples: Sample[]; status: Status; events: Entry[]; inspect: () => void }
export function Metrics({ status, samples, events, inspect }: Props) {
  const [open, setOpen] = useState(false)
  const [compare, setCompare] = useState(false)
  const [cursor, setCursor] = useState<Cursor | null>(null)
  const data = useMemo(() => seriesWindow(samples, samples.at(-1)?.time ?? Date.now()), [samples])
  const slot = data[cursor?.index ?? 59]
  const canCompare = data.some(s => s.prior)
  const showPrevious = canCompare && compare
  const markers = events.filter(e => e.tone === 'bad' || e.kind === 'promotion' || e.kind === 'delay')
  const props = { data, cursor, setCursor }
  return <>
    <div className="metrics ux u400">
      <NodeBars nodes={topology(status)} inspect={inspect} />
      {singles.map(fields => {
        const key = fields[0]
        return <button className="panel metric" key={key} onClick={() => { setCursor(null); setOpen(true) }}
          onBlur={() => setCursor(null)} onKeyDown={e => navigate(e, key, cursor?.index ?? -1, setCursor)}>
          <span className="reading">
            <span className="metric-name">{names[key]}</span>
            <strong>{format(slot?.current?.[key], key)}{unit(key) && <small>{unit(key)}</small>}</strong>
          </span>
          <Plot {...props} fields={fields} />
        </button>
      })}
    </div>
    {open && <Dialog title="性能趋势" close={() => { setOpen(false); setCursor(null) }} wide>
      <div className="ux u400 detail-curves">
        <div className="u400-hd">
          <span className="u400-dt" aria-live="polite">{cursor ? timeOf(slot.time) : '最近 60 秒'} · 错误率 {format(slot.current?.error_rate, 'error_rate')}%</span>
          <button className="u400-sw" role="switch" aria-checked={showPrevious} disabled={!canCompare}
            title={canCompare ? '虚线表示前一分钟' : '等待前一分钟的样本'} onClick={() => setCompare(!compare)}>
            <i />对比前 60 秒
          </button>
        </div>
        {[singles[0], delays].map(fields => <section key={fields[0]} className="chart-section">
          <div className="chart-title">
            {fields.map(key => <span key={key}>
              <i />{names[key]} <b>{format(slot.current?.[key], key)} {unit(key)}</b>
              {showPrevious && <small>{changeRate(slot, key)}</small>}
            </span>)}
          </div>
          <Plot {...props} fields={fields} large compare={showPrevious} events={markers} />
        </section>)}
      </div>
    </Dialog>}
  </>
}
