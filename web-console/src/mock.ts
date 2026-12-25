import { agent, leader, primary, topology } from './model'
import type { Action, Api, Config, Doc, Metrics, Pool, Query, Raft, ReadMode, Shard, Status, Worker, Write } from './model'
import { documents, matches, similarity } from './corpus'

function pool(prefix: string, seq: number): Worker[] {
  return [
    { ...agent(prefix + '-p'), role: 'Primary', last_seq: seq },
    { ...agent(prefix + '-r'), role: 'Replica', last_seq: seq },
  ]
}
function makeShard(i: number, seq: number): Shard {
  return {
    shard_id: 'shard-' + i, kv: pool('kv-s' + i, seq), vector: pool('vec-s' + i, seq),
    doc_count: 0, vector_count: 0,
  }
}
function makeRaft(i: number): Raft {
  return { ...agent('meta-' + i), role: i === 1 ? 'Leader' : 'Follower', term: 24,
    commit_index: 12846, log_length: 12846, leader_id: 'meta-1' }
}

const round = (n: number) => Math.round(n * 10) / 10
export function traffic(second: number): Metrics {
  const wave = (s: number) => Math.sin(s * 1.32) * 0.1 + Math.sin(s * 0.37) * 0.5 +
    0.3 * Math.sin(s * 0.1) + Math.sin(s * 2.2) * 0.06 + Math.cos(s * 0.83) * 0.22
  return {
    qps: Math.round(1280 + 153 * wave(second)),
    avg_latency_ms: round(6.4 + 1.3 * wave(second + 31)),
    p99_latency_ms: round(18.6 + 3.2 * wave(second + 76)),
    error_rate: 0,
  }
}

export class MockApi implements Api {
  private state: Status = {
    raft_nodes: [1, 2, 3].map(makeRaft), gateway: agent('gateway'),
    shards: [makeShard(1, 8432), makeShard(2, 7986)],
    config: { replication_mode: 'SYNC', index_type: 'HNSW' }, metrics: traffic(0),
  }
  private embedder = agent('embedder')
  private docs = new Map<string, Doc & { seq: number }>()
  private electionAt = 0
  private promotionAt = new Map<Worker[], number>()
  private catchupAt = new Map<string, number>()
  private disturbanceAt = -Infinity
  private serial = 1000

  constructor(private now = () => Date.now()) {
    for (const doc of documents) {
      const shard = this.route(doc.doc_id)
      this.docs.set(doc.doc_id, { ...doc, seq: shard.kv[0].last_seq })
      shard.doc_count++
      shard.vector_count++
    }
  }

  private route(docId: string) {
    let hash = 0
    for (const c of docId) hash = (hash * 31 + c.charCodeAt(0)) >>> 0
    return this.state.shards[hash % this.state.shards.length]
  }
  private nodes() { return [...topology(this.state), this.embedder] }
  private groups() { return this.state.shards.flatMap(s => [s.kv, s.vector]) }

  // Time is injected so election, promotion and catch-up can be tested without real timers.
  private advance() {
    const now = this.now()
    const { raft_nodes } = this.state
    const voters = raft_nodes.filter(n => n.alive)
    if (voters.length < 2) {
      for (const n of voters) { n.role = 'Candidate'; n.leader_id = '' }
    } else if (!leader(this.state)) {
      if (!this.electionAt) this.electionAt = now + 850
      if (now >= this.electionAt) {
        const term = Math.max(...raft_nodes.map(n => n.term)) + 1
        const commit = Math.max(...raft_nodes.map(n => n.commit_index)) + 1
        for (const n of voters) {
          n.role = n === voters[0] ? 'Leader' : 'Follower'
          n.term = term
          n.leader_id = voters[0].node_id
          n.commit_index = n.log_length = commit
        }
        this.electionAt = 0
      }
    }
    const elected = leader(this.state)
    if (elected) {
      for (const n of voters) {
        n.term = elected.term
        n.commit_index = n.log_length = elected.commit_index
        n.leader_id = elected.node_id
      }
    }

    for (const group of this.groups()) {
      const due = this.promotionAt.get(group)
      if (due !== undefined && now >= due && elected) {
        const next = group.filter(n => n.alive).sort((a, b) => b.last_seq - a.last_seq)[0]
        if (next) {
          group.forEach(n => { n.role = n === next ? 'Primary' : 'Replica' })
          this.promotionAt.delete(group)
        }
      }
      const main = primary(group)
      for (const n of group) {
        if (main && n.alive && now >= (this.catchupAt.get(n.node_id) ?? Infinity)) {
          n.last_seq = main.last_seq
          this.catchupAt.delete(n.node_id)
        }
      }
    }
    const metrics = traffic(Math.floor(now / 1000))
    const delay = Math.max(...this.nodes().filter(n => n.alive).map(n => n.delay_ms))
    const impact = Math.max(0, 1 - (now - this.disturbanceAt) / 4500)
    const down = !this.state.gateway.alive || this.groups().some(group => !group.some(n => n.alive))
    metrics.qps = down ? 0 : Math.round(metrics.qps * (1 - impact * 0.56) / (1 + delay / 450))
    metrics.avg_latency_ms = round(metrics.avg_latency_ms + 10 * impact + delay * 0.23)
    metrics.p99_latency_ms = round(metrics.p99_latency_ms + 55 * impact + delay)
    metrics.error_rate = down ? 1 : round(impact * 4) / 100
    this.state.metrics = metrics
  }

  async status() { this.advance(); return structuredClone(this.state) }
  async containers() { this.advance(); return structuredClone(this.nodes()) }

  async chaos(command: Action) {
    this.advance()
    const target = command.target === 'raft-leader' ? leader(this.state)?.node_id : command.target
    const node = this.nodes().find(n => n.node_id === target)
    if (!node) throw Error('当前没有可操作的目标节点')
    if (command.action === 'delay') {
      if (!node.alive) throw Error('请先恢复离线节点')
      node.delay_ms = command.delay_ms
      return
    }
    if (command.action === 'kill' && !node.alive) throw Error('该节点已经离线')
    node.alive = command.action === 'restart'
    node.delay_ms = 0
    const raft = this.state.raft_nodes.find(n => n === node)
    if (raft) {
      if (raft.role === 'Leader') {
        this.electionAt = this.now() + 850
        this.disturbanceAt = this.now()
        this.state.raft_nodes.forEach(n => { n.leader_id = ''; n.role = 'Follower' })
      }
      raft.role = 'Follower'
    }
    for (const group of this.groups()) {
      const worker = group.find(n => n === node)
      if (!worker) continue
      if (worker.role === 'Primary' && !worker.alive) {
        this.promotionAt.set(group, this.now() + 950)
        this.disturbanceAt = this.now()
      }
      if (worker.alive) this.catchupAt.set(worker.node_id, this.now() + 1600)
    }
    this.advance()
  }

  private ready() {
    this.advance()
    if (!this.state.gateway.alive) throw Error('Gateway 已离线，请在集群监控中恢复')
  }
  private serving(shard: Shard, kind: Pool) {
    const main = primary(shard[kind])
    if (!main) throw Error(shard.shard_id + ' 暂无可用的 ' + kind + ' 主节点，请等待切换或恢复节点')
    return main
  }

  async configure(config: Config) {
    this.ready()
    if (!leader(this.state)) throw Error('控制面暂无 Leader，无法更新配置')
    this.state.config = { ...config }
  }

  async search(query: Query) {
    this.ready()
    if (!this.embedder.alive) throw Error('Embedder 已离线，请先恢复')
    const embed = 5.2 + this.embedder.delay_ms
    const traces = this.state.shards.map((shard, i) => {
      const vector = this.serving(shard, 'vector')
      const kv = this.serving(shard, 'kv')
      return {
        shard_id: shard.shard_id, vec_node: vector.node_id,
        latency_ms: round((query.index_type === 'FLAT' ? 9.4 : 4.1) + i * 1.6 + vector.delay_ms + kv.delay_ms),
        failover: !shard.vector[0].alive || !shard.kv[0].alive,
      }
    })
    const hits = [...this.docs.values()]
      .filter(doc => matches(doc, query.filter))
      .map(doc => ({ ...doc, score: similarity(query.query, doc), shard_id: this.route(doc.doc_id).shard_id }))
      .filter(doc => doc.score > 0).sort((a, b) => b.score - a.score).slice(0, query.top_k)
    return { query: query.query, index_type: query.index_type, embed_latency_ms: embed, shard_traces: traces,
      total_latency_ms: round(embed + Math.max(...traces.map(t => t.latency_ms)) + 2.6 + this.state.gateway.delay_ms), hits }
  }

  async get(id: string, mode: ReadMode) {
    this.ready()
    const shard = this.route(id)
    const doc = this.docs.get(id)
    const replica = shard.kv.find(n => n.alive && n.role === 'Replica' && n.last_seq >= (doc?.seq ?? 0))
    const node = mode === 'EVENTUAL' && replica ? replica : this.serving(shard, 'kv')
    return { found: !!doc, doc, served_by: node.node_id, shard_id: shard.shard_id, latency_ms: 2.1 + node.delay_ms }
  }

  private change(shard: Shard, delta: number, sync: boolean) {
    const kv = this.serving(shard, 'kv')
    const vec = this.serving(shard, 'vector')
    for (const group of [shard.kv, shard.vector]) {
      const main = primary(group)!
      main.last_seq++
      for (const n of group.filter(n => n.alive && n !== main)) {
        if (sync) n.last_seq = main.last_seq
        else this.catchupAt.set(n.node_id, this.now() + 1200)
      }
    }
    shard.doc_count += delta
    shard.vector_count += delta
    return { kv, vec }
  }
  async write(input: Write) {
    this.ready()
    if (!this.embedder.alive) throw Error('Embedder 已离线，请先恢复')
    let id = input.doc_id
    if (!id) do { id = 'doc-' + ++this.serial } while (this.docs.has(id))
    const shard = this.route(id)
    const sync = input.replication_mode === 'SYNC'
    const { kv, vec } = this.change(shard, this.docs.has(id) ? 0 : 1, sync)
    this.docs.set(id, { doc_id: id, text: input.text, metadata: input.metadata, seq: kv.last_seq })
    return { ok: true, doc_id: id, shard_id: shard.shard_id, kv_node: kv.node_id, vec_node: vec.node_id,
      replicated: sync && [...shard.kv, ...shard.vector].every(n => n.alive),
      latency_ms: (sync ? 14.2 : 9.4) + kv.delay_ms + vec.delay_ms }
  }
  async remove(id: string) {
    this.ready()
    if (!this.docs.has(id)) throw Error('未找到该文档')
    this.change(this.route(id), -1, this.state.config.replication_mode === 'SYNC')
    this.docs.delete(id)
  }
}
