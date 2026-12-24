import { ArrowLeftRight, Boxes, Crown, Database, Expand, Layers3, Network, Server } from 'lucide-react'
import { useState } from 'react'
import { count } from './model'
import type { Agent, Pool, Raft, Shard, Status, Worker } from './model'
import { Dialog, LED } from './ui'

type Inspect = { inspect: (id: string) => void }
type MapProps = Inspect & { status: Status }

const stateClass = (n: Agent) => !n.alive ? ' offline' : n.delay_ms ? ' delayed' : ''
function RaftNode({ node, inspect }: Inspect & { node: Raft }) {
  const isLeader = node.alive && node.role === 'Leader'
  return <button className={'raft-node machine' + (isLeader ? ' elected' : '') + stateClass(node)}
    onClick={() => inspect(node.node_id)}>
    <Server className="raft-icon" size={22} />
    <span className="raft-info">
      <span className="node-title"><b>{node.node_id}</b>
        {node.alive && !node.delay_ms ? <span className="role">{isLeader && <Crown size={15} />}{node.role}</span>
          : <span className="node-flag">{isLeader && <Crown size={12} />}{node.alive ? '+' + node.delay_ms + ' ms' : '离线'}</span>}
        <LED node={node} />
      </span>
      <span className="raft-stats">
        <span>Term <strong>{node.term}</strong></span><span>Commit <strong>{count(node.commit_index)}</strong></span>
      </span>
    </span>
  </button>
}

function WorkerNode({ node, inspect }: Inspect & { node: Worker }) {
  return <button className={'worker machine' + stateClass(node)} onClick={() => inspect(node.node_id)}>
    <span className="flex items-center gap-2">
      <LED node={node} /><b>{node.node_id}</b>
      <span className={'tag ' + (node.role === 'Primary' ? 'primary-role' : '')}>{node.role === 'Primary' ? '主' : '从'}</span>
    </span>
    <span className="seq">{!node.alive ? '离线 · ' : node.delay_ms ? '+' + node.delay_ms + ' ms · ' : ''}Seq {count(node.last_seq)}</span>
  </button>
}

function DataShard({ shard, inspect }: Inspect & { shard: Shard }) {
  return <section className="shard">
    <div className="shard-head">
      <h3><Layers3 size={16} />{shard.shard_id.replace(/^shard/, 'Shard')}</h3>
      <div className="shard-stat">文档 <b>{count(shard.doc_count)}</b><i />向量 <b>{count(shard.vector_count)}</b></div>
    </div>
    {(['kv', 'vector'] as Pool[]).map(kind => <div key={kind} className="worker-row">
      <div className="pool">{kind === 'kv' ? <Database size={17} /> : <Boxes size={17} />}{kind === 'kv' ? 'KV' : 'Vector'}</div>
      {[...shard[kind]].sort((a,b) => Number(a.role === 'Replica') - Number(b.role === 'Replica'))
        .map(node => <WorkerNode key={node.node_id} node={node} inspect={inspect} />)}
    </div>)}
  </section>
}

function Links({ connected, lower = false }: { connected: boolean[]; lower?: boolean }) {
  const destinations = connected.map((_, i) => (i + .5) * 1000 / connected.length)
  return <svg className={'links' + (lower ? ' lower' : '')} preserveAspectRatio="none" viewBox="0 0 1000 80" aria-hidden="true">
    {destinations.map((x, i) => {
      const s = Math.sign(500 - x)
      const d = s ? 'M' + x + ' 0 V29 Q' + x + ' 40 ' + (x + 12 * s) + ' 40 H' + (500 - 12 * s) + ' Q500 40 500 51 V80' : 'M500 0V80'
      return <g key={x} className={connected[i] ? '' : 'disconnected'}>
        <path d={d} vectorEffect="non-scaling-stroke" />
        <path d={d} className="pulse" vectorEffect="non-scaling-stroke" />
        <circle cx={x} cy="1" r="3" />
      </g>
    })}
    <circle cx="500" cy="79" r="3" />
  </svg>
}

function Diagram({ status, inspect }: MapProps) {
  const g = status.gateway
  return <div className="diagram">
    <div className="raft-row" role="group" aria-label="Raft 控制面">
      {status.raft_nodes.map(n => <RaftNode key={n.node_id} node={n} inspect={inspect} />)}
    </div>
    <Links connected={status.raft_nodes.map(n => g.alive && n.alive)} />
    <div className="gateway-row">
      <button className={'gateway machine' + stateClass(g)} onClick={() => inspect(g.node_id)}>
        <ArrowLeftRight size={19} /><b>Gateway</b><span>{!g.alive ? '离线' : g.delay_ms ? '+' + g.delay_ms + ' ms' : ':8080'}</span><LED node={g} />
      </button>
    </div>
    <Links connected={status.shards.map(s => g.alive && [...s.kv, ...s.vector].some(n => n.alive))} lower />
    <div className="shard-row" role="group" aria-label="数据分片层">
      {status.shards.map(s => <DataShard key={s.shard_id} shard={s} inspect={inspect} />)}
    </div>
  </div>
}

export function Topology({ status, inspect }: MapProps) {
  const [expanded, setExpanded] = useState(false)
  return <section className="topology">
    <div className="panel-head">
      <h2><Network />集群拓扑</h2>
      <div className="legend">
        <span><i className="good" />在线</span><span><i className="warn" />延迟</span><span><i className="bad" />离线</span>
        <button className="icon-btn" aria-label="放大拓扑" title="放大拓扑" onClick={() => setExpanded(true)}><Expand size={16} /></button>
      </div>
    </div>
    <Diagram status={status} inspect={inspect} />
    {expanded && <Dialog title="集群拓扑" wide close={() => setExpanded(false)}>
      <div className="expanded"><Diagram status={status} inspect={inspect} /></div>
    </Dialog>}
  </section>
}
