// Lucian UX/UI Prompt #429 · MIT License (c) 2026 Seokwoooo · https://lucianlabs.dev/uxui-prompt/#429
import { CornerDownLeft, FileText, History, Search, X } from 'lucide-react'
import { useEffect, useId, useRef, useState } from 'react'
import type { CSSProperties, KeyboardEvent } from 'react'

type Props = {
  text: string; setText: (value: string) => void; active: boolean
  history: string[]; examples: string[]; submit: (value: string) => void
}

export function QueryInput({ text, setText, active, examples, history, submit }: Props) {
  const input = useRef<HTMLInputElement>(null)
  const listId = useId()
  const [open, setOpen] = useState(false)
  const [position, setPosition] = useState(-1)
  const term = text.trim().toLowerCase()
  const list = [...new Set([...history, ...examples])]
    .filter(q => q.toLowerCase().includes(term))
    .sort((a, b) => Number(b.toLowerCase().startsWith(term)) - Number(a.toLowerCase().startsWith(term)))
    .slice(0, 4)
  const visible = active && open && list.length > 0
  const chosen = visible && position >= 0 && position < list.length ? position : -1

  function show() { setOpen(true); setPosition(-1) }
  function close() { setOpen(false); setPosition(-1) }
  function select(q: string) {
    setText(q)
    close()
    submit(q)
  }
  useEffect(() => {
    if (!active) { close(); return }
    function shortcut(e: globalThis.KeyboardEvent) {
      if ((e.ctrlKey || e.metaKey) && e.key.toLowerCase() === 'k' && !document.querySelector('dialog[open]')) {
        e.preventDefault()
        input.current?.focus()
        input.current?.select()
        show()
      }
    }
    window.addEventListener('keydown', shortcut)
    return () => window.removeEventListener('keydown', shortcut)
  }, [active])

  function navigate(e: KeyboardEvent<HTMLInputElement>) {
    if (e.nativeEvent.isComposing) return
    if (e.key === 'Escape') { e.preventDefault(); close() }
    if (e.key === 'Enter') {
      close()
      if (chosen >= 0) { e.preventDefault(); select(list[chosen]) }
    }
    if ((e.key === 'ArrowDown' || e.key === 'ArrowUp') && list.length) {
      e.preventDefault()
      setOpen(true)
      const step = e.key === 'ArrowDown' ? 1 : -1
      setPosition(chosen < 0 ? (step > 0 ? 0 : list.length - 1) : (chosen + step + list.length) % list.length)
    }
  }
  return <div className={'ux u429' + (visible ? ' is-open' : '')} onBlur={e => {
    if (!e.currentTarget.contains(e.relatedTarget)) close()
  }}>
    <div className="u429-w">
      <div className="u429-f" onClick={e => { if (e.currentTarget === e.target) input.current?.focus() }}>
        <Search size={18} />
        <input ref={input} className="u429-in" role="combobox" aria-label="检索内容" aria-expanded={visible}
          aria-autocomplete="list" aria-controls={listId} aria-activedescendant={chosen < 0 ? undefined : listId + chosen}
          value={text} required placeholder={examples.length ? '输入查询或选择示例' : '输入检索内容'} autoComplete="off" spellCheck={false}
          onChange={e => { setText(e.target.value); show() }} onKeyDown={navigate} onFocus={show} onClick={show} />
        {text && <button className="icon-btn" type="button" aria-label="清空查询" onClick={() => {
          setText(''); input.current?.focus(); show()
        }}><X size={16} /></button>}
        <kbd className="u429-kb" aria-hidden="true">{/Mac|iPhone|iPad/.test(navigator.platform) ? '⌘ K' : 'Ctrl K'}</kbd>
      </div>
      <div className="u429-dd" aria-hidden={!visible} onMouseDown={e => e.preventDefault()}>
        <i className="u429-pill" aria-hidden="true" style={{ transform: 'translateY(' + Math.max(0, chosen) * 40 + 'px)', opacity: chosen >= 0 ? 1 : 0 }} />
        <div className="u429-lb" id={listId} role="listbox" aria-label="查询建议">
          {list.map((q, i) => {
            const start = q.toLowerCase().indexOf(term)
            const Icon = history.includes(q) ? History : FileText
            return <div key={q} className="u429-o" role="option" id={listId + i} aria-selected={chosen === i}
              style={{ '--i': i } as CSSProperties} onPointerMove={() => setPosition(i)} onClick={() => select(q)}>
              <span className="u429-ic"><Icon size={15} /></span>
              <span className="u429-t">{q.slice(0, start)}<mark>{q.slice(start, start + term.length)}</mark>{q.slice(start + term.length)}</span>
              <span className="u429-m">{history.includes(q) ? '最近' : '示例'}</span>
              <CornerDownLeft className="u429-en" size={14} />
            </div>
          })}
        </div>
      </div>
    </div>
    <span className="sr-only" role="status">{visible ? list.length + ' 条建议' : ''}</span>
  </div>
}
