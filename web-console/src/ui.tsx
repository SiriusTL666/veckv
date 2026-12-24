import { useLayoutEffect, useRef } from 'react'
import type { ReactNode } from 'react'
import { AlertTriangle, CheckCircle2, CircleAlert, Info, X } from 'lucide-react'
import type { Agent } from './model'
import type { Entry } from './events'

export function Dialog({ title, children, close, wide = false }: {
  title: string; children: ReactNode; close: () => void; wide?: boolean
}) {
  const ref = useRef<HTMLDialogElement>(null)
  useLayoutEffect(() => {
    const dialog = ref.current!
    dialog.showModal()
    return () => dialog.close()
  }, [])
  return <dialog ref={ref} aria-label={title} className={wide ? 'wide' : ''}
    onCancel={e => { e.preventDefault(); close() }} onClick={e => {
      if (e.target === ref.current) close()
    }}>
    <div className="dialog-inner">
      <div className="panel-head">
        <h2>{title}</h2>
        <button className="icon-btn" aria-label="关闭" onClick={close}><X size={19} /></button>
      </div>
      <div className="dialog-content">{children}</div>
    </div>
  </dialog>
}

export function Confirm({ title, children, label, close, accept, danger = true }: {
  title: string; children: ReactNode; label: string; close: () => void; accept: () => void; danger?: boolean
}) {
  return <Dialog title={title} close={close}>
    <div className="confirm-text">{children}</div>
    <div className="flex justify-end gap-2 mt-4">
      <button className="btn" onClick={close}>取消</button>
      <button className={danger ? 'btn danger' : 'btn primary'} onClick={accept}>{label}</button>
    </div>
  </Dialog>
}

export { Segments } from './Segments'

export function LED({ node }: { node: Agent }) {
  const status = !node.alive ? '离线' : node.delay_ms ? '延迟 ' + node.delay_ms + ' ms' : '在线'
  return <span className={'led ' + (!node.alive ? 'bad' : node.delay_ms ? 'warn' : 'good')} title={status}><span className="sr-only">{status}</span></span>
}
export function Toast({ entry, dismiss }: { entry?: Entry; dismiss: () => void }) {
  if (!entry) return null
  const Icon = entry.tone === 'bad' ? CircleAlert : entry.tone === 'good' ? CheckCircle2 : entry.tone === 'warn' ? AlertTriangle : Info
  return <div className={'toast ' + entry.tone} role="status">
    <Icon size={18} className="shrink-0" />
    <div className="min-w-0 flex-1"><b>{entry.title}</b><p>{entry.detail}</p></div>
    <button onClick={dismiss} className="icon-btn" aria-label="关闭通知"><X size={16} /></button>
  </div>
}
