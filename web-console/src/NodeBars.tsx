// Lucian UX/UI Prompt #238 · MIT License (c) 2026 Seokwoooo · https://lucianlabs.dev/uxui-prompt/#238
import { useEffect, useState } from 'react'
import type { Agent } from './model'

export function NodeBars({ nodes, inspect }: { nodes: Agent[]; inspect: () => void }) {
  const [highlight, setHighlight] = useState(-1)
  const [ready, setReady] = useState(false)
  const current = nodes[highlight]
  const online = nodes.filter(n => n.alive).length
  useEffect(() => {
    const frame = requestAnimationFrame(() => setReady(true))
    return () => cancelAnimationFrame(frame)
  }, [])

  return <button className={'ux panel metric u238' + (ready ? ' is-in' : '')} onClick={inspect}
    aria-label={'在线节点 ' + online + ' / ' + nodes.length + '，节点管理'}
    onBlur={() => setHighlight(-1)} onPointerLeave={() => setHighlight(-1)}
    onKeyDown={e => {
      if (e.key === 'Escape') setHighlight(-1)
      if (e.key === 'ArrowRight' || e.key === 'ArrowLeft') {
        e.preventDefault()
        const step = e.key === 'ArrowRight' ? 1 : -1
        setHighlight(i => i < 0 ? (step === 1 ? 0 : nodes.length - 1) : (i + step + nodes.length) % nodes.length)
      }
    }}>
    <span className="reading">
      <span className="metric-name">在线节点</span>
      <strong>{online}<small>/ {nodes.length}</small></strong>
    </span>
    <span className="u238-bar" onPointerLeave={() => setHighlight(-1)} onPointerMove={e => {
      const r = e.currentTarget.getBoundingClientRect()
      const i = Math.floor((e.clientX - r.left) / r.width * nodes.length)
      setHighlight(Math.min(nodes.length - 1, Math.max(0, i)))
    }}>
      {nodes.map((n, i) => <i key={n.node_id} style={{ transitionDelay: ready ? i * .018 + 's, 0s' : '0s' }}
        className={(!n.alive ? 'e' : n.delay_ms ? 'w' : '') + (current && i !== highlight ? ' is-hl' : '')} />)}
      {current && <span role="tooltip" className="u238-tt chart-tip">
        <b>{current.node_id}</b>{!current.alive ? '离线' : current.delay_ms ? '+' + current.delay_ms + ' ms' : '在线'}
      </span>}
    </span>
  </button>
}
