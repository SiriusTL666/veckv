import { useLayoutEffect, useRef, useState } from 'react'
import { Activity, Boxes, ChevronRight, Crown, Database, ListFilter, LoaderCircle, Power, RotateCcw, ServerCog, Trash2, TriangleAlert, Zap } from 'lucide-react'
import type { Cluster } from './useCluster'
import { leader, primary, timeOf, topology } from './model'
import type { Action, Agent, Config, IndexType, Status } from './model'
import { Confirm, Dialog, LED, Segments } from './ui'
import { Metrics } from './Metrics'
import { Topology } from './Topology'
import type { Entry } from './events'

type Props = { c: Cluster }

function ConfigBar({ c, status }: Props & { status: Status }) {
  const { config } = status
  const disabled = c.busy || !!c.error || !status.gateway.alive
  return <div className="config-bar">
    <div><span>复制模式</span>
      <Segments<Config['replication_mode']> label="复制模式" values={['SYNC', 'ASYNC']} hints={['同步复制', '异步复制']} disabled={disabled}
        value={config.replication_mode} change={v => c.configure({ ...config, replication_mode: v })} />
    </div>
    <div><span>默认索引</span>
      <Segments<IndexType> label="默认索引" values={['HNSW', 'FLAT']} hints={['近似检索', '精确检索']} disabled={disabled}
        value={config.index_type} change={v => c.configure({ ...config, index_type: v })} />
    </div>
  </div>
}

function Timeline({ c }: Props) {
  const [all, setAll] = useState(false)
  const body = useRef<HTMLDivElement>(null)
  const [visible, setVisible] = useState(3)
  useLayoutEffect(() => {
    const panel = body.current!
    const fit = () => {
      const style = getComputedStyle(panel.querySelector('ol')!)
      const gap = parseFloat(style.rowGap)
      const available = panel.clientHeight - parseFloat(style.paddingTop) - parseFloat(style.paddingBottom)
      setVisible(Math.max(1, Math.floor((available + gap) / (40 + gap))))
    }
    const observer = new ResizeObserver(fit)
    observer.observe(panel)
    fit()
    return () => observer.disconnect()
  }, [])
  const [filter, setFilter] = useState(false)
  const list = filter ? c.events.filter(e => e.tone === 'bad' || e.tone === 'warn' || e.kind === 'promotion') : c.events
  function entries(data: Entry[]) {
    return <ol className="events">
      {data.map(e => <li key={e.id} className={e.tone}>
        <div className="marker" />
        <div className="entry"><div><strong>{e.title}</strong><time>{timeOf(e.time)}</time></div><p>{e.detail}</p></div>
      </li>)}
      {!data.length && <li className="empty">暂无事件</li>}
    </ol>
  }
  return <section className="timeline">
    <div className="panel-head"><h2><Activity />实时事件</h2>
      <button className="link text-xs" onClick={() => setAll(true)}>查看全部<ChevronRight size={14} /></button>
    </div>
    <div className="timeline-body" ref={body}>{entries(c.events.slice(0, visible))}</div>
    {all && <Dialog title="事件记录" close={() => setAll(false)}>
      <div className="flex gap-2 justify-between mb-4">
        <button className="link" aria-pressed={filter} onClick={() => setFilter(!filter)}><ListFilter size={15} />{filter ? '显示全部' : '仅看告警与切换'}</button>
        <button className="link" disabled={!c.events.length} onClick={() => c.clear()}><Trash2 size={14} />清空记录</button>
      </div>
      {entries(list)}
    </Dialog>}
  </section>
}

type OnAction = (command: Action) => void
function Drills({ c, manage, act, restore }: Props & { manage: () => void; act: OnAction; restore: () => void }) {
  const shard = c.status?.shards.find(s => s.shard_id.toLowerCase() === 'shard-1')
  const items = [
    { name: 'Raft Leader', node: c.status && leader(c.status), icon: Crown, target: 'raft-leader' },
    { name: 'Shard-1 KV 主节点', node: shard && primary(shard.kv), icon: Database },
    { name: 'Shard-1 向量主节点', node: shard && primary(shard.vector), icon: Boxes },
  ]
  return <section className="drills">
    <div className="panel-head">
      <h2><Zap />故障演练</h2>
      <button className="link text-xs" onClick={manage}><ServerCog size={15} />节点管理</button>
    </div>
    <div className="drill-content">
      {c.chaosError && <p className="help warn">{c.chaosError}。</p>}
      {items.map(({ name, node, icon: Icon, target }) => <div className="drill" key={name}>
        <Icon size={18} />
        <div><strong>{name}</strong><p>{node?.node_id ?? '待选主'}</p></div>
        <button className="kill" aria-label={'终止 ' + name} disabled={c.busy || !!c.error || !!c.chaosError || !node}
          onClick={() => node && act({ action: 'kill', target: target || node.node_id })}>
          <Power size={14} />终止
        </button>
      </div>)}
      <button className="restore" disabled={c.busy || !!c.chaosError || !c.damaged.length} onClick={restore}>
        {c.busy ? <LoaderCircle className="animate-spin" size={16} /> : <RotateCcw size={15} />}全部恢复上线{c.damaged.length ? ' (' + c.damaged.length + ')' : ''}
      </button>
    </div>
  </section>
}

function NodeDetail({ node, c, act, manage }: Props & { node: Agent; act: OnAction; manage: () => void }) {
  const [delay, setDelay] = useState('150')
  const disabled = !!c.chaosError || c.busy
  const number = Number(delay)
  const raft = c.status?.raft_nodes.find(n => n.node_id === node.node_id)
  const worker = c.status?.shards.flatMap(s => [...s.kv, ...s.vector]).find(n => n.node_id === node.node_id)
  return <div className="node-detail">
    <div className="flex items-center gap-2 text-sm mb-4">
      <LED node={node} />{node.alive ? '在线' : '离线'}
      <button className="link ml-auto" onClick={manage}>全部节点<ChevronRight size={15} /></button>
    </div>
    {raft && <p className="help mb-4">{raft.role} · Term {raft.term} · Commit {raft.commit_index} · 日志长度 {raft.log_length}</p>}
    {worker && <p className="help mb-4">{worker.role} · Last Seq {worker.last_seq}</p>}
    <div className="box">
      <div className="flex items-center justify-between"><b>网络延迟</b><span className={node.delay_ms ? 'warn' : 'muted'}>{node.delay_ms} ms</span></div>
      <form onSubmit={e => { e.preventDefault(); act({ action: 'delay', target: node.node_id, delay_ms: number, loss_pct: 0 }) }}>
        <input type="number" aria-label="延迟毫秒数" min="1" max="5000" required value={delay} onChange={e => setDelay(e.target.value)} />
        <span>ms</span>
        <button className="btn primary" disabled={!node.alive || disabled || !!c.error}>注入延迟</button>
        <button type="button" className="btn" disabled={!node.alive || !node.delay_ms || disabled}
          onClick={() => act({ action: 'delay', target: node.node_id, delay_ms: 0, loss_pct: 0 })}>清除</button>
      </form>
    </div>
    <div className="mt-4 flex gap-2">
      <button className="btn flex-1" disabled={disabled} onClick={() => act({ action: 'restart', target: node.node_id })}><RotateCcw size={15} />重启节点</button>
      <button className="btn kill flex-1" disabled={!node.alive || disabled || !!c.error} onClick={() => act({ action: 'kill', target: node.node_id })}>
        <Power size={15} />终止节点
      </button>
    </div>
  </div>
}

export function Dashboard({ c }: Props) {
  const [selected, select] = useState('')
  const [pending, setPending] = useState<Action | 'restore'>()
  const status = c.status
  const node = c.managed.find(n => n.node_id === selected)
  const close = () => select('')
  const manage = () => select('*')
  function run(action: Action | 'restore') {
    close()
    setPending(undefined)
    if (action === 'restore') void c.restore()
    else void c.send(action)
  }
  const act = (action: Action | 'restore') => {
    if (c.mode === 'live') setPending(action)
    else run(action)
  }
  const catchingUp = status?.shards.some(s => [s.kv, s.vector].some(group =>
    group.some(n => n.alive && n.last_seq < (primary(group)?.last_seq ?? 0))))
  const offline = status && topology(status).some(n => !n.alive)
  const abnormal = offline || !!c.damaged.length || (status && (!leader(status) || status.shards.some(s => !primary(s.kv) || !primary(s.vector))))
  return <>
    <div className="page-heading">
      <div className="flex items-center gap-4">
        <h1>集群概览</h1>
        <span className={'health ' + (c.error ? 'bad' : !status || abnormal || catchingUp ? 'warn' : 'good')}>
          <i />{c.error ? '连接异常' : !status ? '连接中' : abnormal ? '部分异常' : catchingUp ? '副本落后' : '运行正常'}
        </span>
      </div>
      {status && <ConfigBar status={status} c={c} />}
    </div>
    {status && <Metrics status={status} samples={c.samples} events={c.events} inspect={manage} />}
    <div className="panel dashboard-grid">
      {status ? <Topology status={status} inspect={select} /> :
        <section className="flex flex-col items-center justify-center gap-4 p-4 min-h-80">
          {c.error ? <TriangleAlert size={34} className="warn" /> : <LoaderCircle className="animate-spin" />}
          <h2>{c.error ? '等待集群连接' : '正在连接'}</h2>
          <button className="btn" onClick={() => c.refresh(true)}>重新连接</button>
        </section>}
      <aside className="side-panels">
        <Drills c={c} act={act} manage={manage} restore={() => act('restore')} />
        <Timeline c={c} />
      </aside>
    </div>
    {selected === '*' && <Dialog title="节点管理" close={close}>
      <div className="node-list">{c.managed.map(n =>
        <button key={n.node_id} onClick={() => select(n.node_id)}>
          <LED node={n} /><b>{n.node_id}</b>
          <span>{!n.alive ? '离线' : n.delay_ms ? '+' + n.delay_ms + ' ms' : '在线'}</span><ChevronRight size={15} />
        </button>)}
        {!c.managed.length && <p className="empty">暂无节点</p>}
      </div>
    </Dialog>}
    {node && <Dialog title={node.node_id} close={close}>
      <NodeDetail key={node.node_id} c={c} node={node} act={act} manage={manage} />
    </Dialog>}
    {pending && <Confirm title="确认操作真实集群" close={() => setPending(undefined)} label="确认执行" accept={() => run(pending)}>
      {pending === 'restore' ? '将重启当前离线节点，并清除已知的注入延迟。' :
        (pending.action === 'kill' ? '将终止 ' : pending.action === 'restart' ? '将重启 ' : '将设置网络延迟 ' + pending.delay_ms + ' ms · ') +
        (pending.target === 'raft-leader' ? '当前 Raft Leader' : pending.target) + '。'} 此操作会影响真实服务。
    </Confirm>}
  </>
}
