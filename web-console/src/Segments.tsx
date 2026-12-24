// Lucian UX/UI Prompt #416 · MIT License (c) 2026 Seokwoooo · https://lucianlabs.dev/uxui-prompt/#416
import { useLayoutEffect, useRef } from 'react'
import type { KeyboardEvent } from 'react'

export function Segments<T extends string>({ label, values, value, change, disabled, hints, panels }: {
  label: string; values: T[]; value: T; change: (v: T) => void; disabled?: boolean; hints?: string[]; panels?: string[]
}) {
  const track = useRef<HTMLDivElement>(null)
  const selected = values.indexOf(value)
  const last = useRef(selected)
  const buttons = () => track.current!.querySelectorAll('button')

  useLayoutEffect(() => {
    const parent = track.current!
    const thumb = parent.querySelector<HTMLElement>('.u416-th')!
    const right = selected > last.current
    function place(animate: boolean) {
      const b = buttons()[selected]
      if (!b || !parent.clientWidth) return
      if (!animate) thumb.style.transition = 'none'
      thumb.style.setProperty('--tl', right ? '.62s' : '.38s')
      thumb.style.setProperty('--tr', right ? '.38s' : '.62s')
      thumb.style.left = b.offsetLeft + 'px'
      thumb.style.right = parent.clientWidth - b.offsetLeft - b.offsetWidth + 'px'
      if (!animate) { void thumb.offsetWidth; thumb.style.transition = '' }
    }
    place(last.current !== selected)
    last.current = selected
    let width = parent.clientWidth
    const resize = new ResizeObserver(() => {
      if (parent.clientWidth === width) return
      width = parent.clientWidth
      place(false)
    })
    resize.observe(parent)
    return () => resize.disconnect()
  }, [selected])

  function navigate(e: KeyboardEvent<HTMLDivElement>) {
    const next = e.key === 'ArrowRight' ? selected + 1 : e.key === 'ArrowLeft' ? selected - 1
      : e.key === 'Home' ? 0 : e.key === 'End' ? values.length - 1 : null
    if (disabled || next == null) return
    e.preventDefault()
    const i = (next + values.length) % values.length
    buttons()[i]?.focus({ preventScroll: true })
    if (i !== selected) change(values[i])
  }

  return <div className="ux u416 segments" role="group" aria-label={label} onKeyDown={navigate}>
    <div className="u416-tl" ref={track}>
      <span className="u416-th" aria-hidden="true" />
      {values.map((v, i) => <button key={v} className="u416-tab" type="button" aria-pressed={v === value}
        aria-controls={panels?.[i]} title={hints?.[i]} tabIndex={v === value ? 0 : -1}
        disabled={disabled} onClick={() => { if (v !== value) change(v) }}>{v}</button>)}
    </div>
  </div>
}
