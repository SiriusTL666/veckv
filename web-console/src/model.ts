export type Mode = 'mock' | 'live'
export type IndexType = 'HNSW' | 'FLAT'
export type ReadMode = 'STRONG' | 'EVENTUAL'
export type Config = { replication_mode: 'SYNC' | 'ASYNC'; index_type: IndexType }
export type Agent = { node_id: string; alive: boolean; delay_ms: number }
export type Raft = Agent & {
  role: 'Leader' | 'Follower' | 'Candidate'
  term: number
  leader_id: string
  commit_index: number
  log_length: number
}
export type Worker = Agent & { role: 'Primary' | 'Replica'; last_seq: number }
export type Pool = 'kv' | 'vector'
export type Shard = { shard_id: string; kv: Worker[]; vector: Worker[]; doc_count: number; vector_count: number }
export type Metrics = { qps: number; avg_latency_ms: number; p99_latency_ms: number; error_rate: number }
export type Sample = Metrics & { time: number }
export type Status = {
  raft_nodes: Raft[]
  gateway: Agent
  shards: Shard[]
  config: Config
  metrics: Metrics
}

export type Action =
  | { action: 'kill'; target: string }
  | { action: 'restart'; target: string }
  | { action: 'delay'; target: string; delay_ms: number; loss_pct: number }

export type Metadata = Record<string, unknown>
export type Doc = { doc_id: string; text: string; metadata: Metadata }
export type Write = Omit<Doc, 'doc_id'> & Partial<Pick<Doc, 'doc_id'>> & Pick<Config, 'replication_mode'>
export type Receipt = {
  ok: boolean; doc_id: string; shard_id: string; kv_node: string; vec_node: string
  replicated: boolean; latency_ms: number
}
export type Lookup = {
  found: boolean; doc?: Doc & { seq?: number }; shard_id?: string; served_by?: string; latency_ms?: number
}
export const operators = { eq: '=', ne: '≠', gt: '>', gte: '≥', lt: '<', lte: '≤' } as const
export type Filter = { field: string; op: keyof typeof operators; value: string }
export type Query = { query: string; top_k: number; index_type: IndexType; filter: Filter[] }
export type Trace = { shard_id: string; vec_node: string; latency_ms: number; failover: boolean }
export type Result = {
  query: string; index_type: IndexType; total_latency_ms: number; embed_latency_ms: number
  shard_traces: Trace[]; hits: (Doc & { score: number; shard_id: string })[]
}

export interface Api {
  status(): Promise<Status>
  containers(): Promise<Agent[]>
  chaos(command: Action): Promise<void>
  configure(config: Config): Promise<void>
  search(query: Query): Promise<Result>
  get(id: string, mode: ReadMode): Promise<Lookup>
  write(doc: Write): Promise<Receipt>
  remove(id: string): Promise<void>
}

export const primary = (nodes: Worker[]) => nodes.find(n => n.alive && n.role === 'Primary')
export const leader = (s: Status) => s.raft_nodes.find(n => n.alive && n.role === 'Leader')
export const topology = (s: Status) => [
  ...s.raft_nodes, s.gateway, ...s.shards.flatMap(shard => [...shard.kv, ...shard.vector]),
]
export const count = (n: number) => n.toLocaleString('en-US')
export const timeOf = (timestamp: number) => new Date(timestamp).toTimeString().slice(0, 8)
export const message = (e: unknown) => e instanceof Error ? e.message : '操作失败，请稍后重试'
export const agent = (node_id: string): Agent => ({ node_id, alive: true, delay_ms: 0 })
