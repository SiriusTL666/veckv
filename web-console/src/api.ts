import { agent } from './model'
import type { Action, Agent, Api, Config, Lookup, Query, Raft, ReadMode, Receipt, Result, Status, Worker, Write } from './model'

type Env = { VITE_GATEWAY_URL?: string; VITE_CHAOS_URL?: string; VITE_DATA_SOURCE?: string }
const runtime = (globalThis as typeof globalThis & { VEC_KV?: Env }).VEC_KV
const env = { ...import.meta.env, ...runtime }
export const initialMode = env.VITE_DATA_SOURCE === 'live' ? 'live' : 'mock'
export const gatewayUrl = (env.VITE_GATEWAY_URL || 'http://localhost:8080').replace(/\/+$/, '')
export const chaosUrl = (env.VITE_CHAOS_URL || 'http://localhost:8090').replace(/\/+$/, '')

type Row = Record<string, unknown>
function record(value: unknown): Row {
  if (!value || typeof value !== 'object' || Array.isArray(value)) throw Error('接口未返回预期对象')
  return value as Row
}
function rows(value: unknown) {
  if (!Array.isArray(value)) throw Error('接口未返回预期列表')
  return value.map(record)
}
function num(value: unknown) {
  const n = typeof value === 'string' && value.trim() ? Number(value) : value
  if (typeof n !== 'number' || !Number.isFinite(n)) throw Error('接口返回的数值无效')
  return n
}
function id(value: unknown) {
  if (typeof value !== 'string' || !value) throw Error('缺少节点或分片标识')
  return value
}
function parseAgent(row: Row): Agent {
  if (typeof row.alive !== 'boolean') throw Error('缺少节点存活状态')
  return { node_id: id(row.node_id), alive: row.alive, delay_ms: num(row.delay_ms ?? 0) }
}

// The REST contract specifies node fields but leaves shard nesting to the gateway.
function workers(shard: Row, pool: 'kv' | 'vector'): Worker[] {
  const prefix = pool === 'vector' ? 'vec' : pool
  const group = shard[pool] ?? shard[pool + '_nodes'] ?? shard[prefix] ?? shard[prefix + '_nodes'] ?? {}
  const list: Row[] = Array.isArray(group) ? rows(group) : ['primary', 'replica'].flatMap(role => {
    const node = record(group)[role] ?? shard[pool + '_' + role] ?? shard[prefix + '_' + role]
    return node ? [{ role, ...record(node) }] : []
  })
  if (!list.length) throw Error('无法读取 ' + pool + ' 分片节点，请核对 Gateway 接口')
  return list.map(entry => {
    const role = String(entry.role).toLowerCase()
    if (!['primary', 'replica'].includes(role)) throw Error('分片节点角色无效')
    return { ...parseAgent(entry), role: role === 'primary' ? 'Primary' : 'Replica', last_seq: num(entry.last_seq) }
  })
}

export function normalizeStatus(json: unknown): Status {
  const data = record(json)
  const config = record(data.config)
  const metrics = record(data.metrics)
  if ((config.replication_mode !== 'SYNC' && config.replication_mode !== 'ASYNC') ||
      (config.index_type !== 'HNSW' && config.index_type !== 'FLAT')) throw Error('未知的集群配置')
  return {
    gateway: data.gateway ? parseAgent(record(data.gateway)) : agent('gateway'),
    raft_nodes: rows(data.raft_nodes).map((node): Raft => {
      const role = String(node.role).toLowerCase()
      if (!['leader', 'candidate', 'follower'].includes(role)) throw Error('未知的 Raft 角色')
      return {
        ...parseAgent(node), role: role === 'leader' ? 'Leader' : role === 'candidate' ? 'Candidate' : 'Follower',
        term: num(node.term), leader_id: String(node.leader_id ?? ''), commit_index: num(node.commit_index),
        log_length: num(node.log_length),
      }
    }),
    shards: rows(data.shards).map(s => ({
      shard_id: id(s.shard_id), doc_count: num(s.doc_count), vector_count: num(s.vector_count),
      kv: workers(s, 'kv'), vector: workers(s, 'vector'),
    })),
    metrics: {
      qps: num(metrics.qps), p99_latency_ms: num(metrics.p99_latency_ms),
      avg_latency_ms: num(metrics.avg_latency_ms), error_rate: num(metrics.error_rate),
    },
    config: { replication_mode: config.replication_mode, index_type: config.index_type },
  }
}

export function normalizeContainers(json: unknown): Agent[] {
  const list = Array.isArray(json) ? json : record(json).containers
  return rows(list).map(row => {
    const node_id = id(row.node_id ?? row.name ?? row.container).replace(/^\/?veckv-/, '')
    const state = String(row.status ?? row.state).toLowerCase()
    if (!['running', 'exited', 'paused', 'restarting', 'created', 'dead'].includes(state)) {
      throw Error('未知的容器状态')
    }
    return { node_id, alive: state === 'running', delay_ms: num(row.delay_ms ?? 0) }
  })
}

async function request<T>(base: string, path: string, body?: unknown, method = body ? 'POST' : 'GET', timeout = 1500): Promise<T> {
  const controller = new AbortController()
  const timer = setTimeout(() => controller.abort(), timeout)
  const service = base === chaosUrl ? 'Chaos Agent' : 'Gateway'
  try {
    const response = await fetch(base + '/api/v1/' + path, {
      method, cache: 'no-store', signal: controller.signal,
      ...(body ? { headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body) } : {}),
    })
    const text = await response.text()
    let data
    try { data = text ? JSON.parse(text) : undefined } catch {
      throw Error(service + ' 返回非 JSON 响应 (HTTP ' + response.status + ')')
    }
    if (!response.ok || data?.ok === false) {
      throw Error(data?.message || data?.error || data?.detail || service + ' HTTP ' + response.status)
    }
    return data
  } catch (error) {
    if (controller.signal.aborted) throw Error(service + ' 请求超时')
    if (error instanceof TypeError) throw Error('无法连接 ' + service + '，请检查服务地址和 CORS')
    throw error
  } finally {
    clearTimeout(timer)
  }
}

function readDoc(value: unknown) {
  const doc = record(value)
  if (typeof doc.text !== 'string') throw Error('文档正文格式无效')
  return { doc_id: id(doc.doc_id), text: doc.text, metadata: record(doc.metadata ?? {}),
    ...(doc.seq != null && { seq: num(doc.seq) }) }
}

function docPath(docId: string) {
  if (!docId || docId === '.' || docId === '..') throw Error('无效的文档 ID')
  return 'docs/' + encodeURIComponent(docId)
}

export class LiveApi implements Api {
  async status() { return normalizeStatus(await request(gatewayUrl, 'cluster/status')) }
  async containers() { return normalizeContainers(await request(chaosUrl, 'chaos/containers', undefined, 'GET', 900)) }
  async chaos({ action, ...body }: Action) {
    await request(chaosUrl, 'chaos/' + action, body, 'POST', action === 'restart' ? 15000 : 3500)
  }
  async configure(config: Config) { await request(gatewayUrl, 'cluster/config', config) }
  async search(query: Query) {
    const data = record(await request(gatewayUrl, 'search', query))
    const result: Result = {
      query: typeof data.query === 'string' ? data.query : query.query,
      index_type: data.index_type === 'HNSW' || data.index_type === 'FLAT' ? data.index_type : query.index_type,
      total_latency_ms: num(data.total_latency_ms), embed_latency_ms: num(data.embed_latency_ms),
      hits: rows(data.hits ?? []).map(hit => ({ ...readDoc(hit), score: num(hit.score), shard_id: id(hit.shard_id) })),
      shard_traces: rows(data.shard_traces).map(t => ({
        shard_id: id(t.shard_id), vec_node: id(t.vec_node), latency_ms: num(t.latency_ms), failover: t.failover === true,
      })),
    }
    return result
  }
  async get(docId: string, mode: ReadMode) {
    const data = record(await request(gatewayUrl, docPath(docId) + '?read_mode=' + mode))
    if (typeof data.found !== 'boolean') throw Error('查询结果格式无效')
    const result: Lookup = data.found
      ? { found: true, doc: readDoc(data.doc), shard_id: id(data.shard_id), served_by: id(data.served_by), latency_ms: num(data.latency_ms) }
      : { found: false }
    if (result.doc && result.doc.doc_id !== docId) throw Error('返回的文档 ID 与请求不一致')
    return result
  }
  async write(doc: Write) {
    const data = record(await request(gatewayUrl, 'docs', doc))
    if (data.ok !== true || typeof data.replicated !== 'boolean') throw Error('写入回执格式无效')
    const result: Receipt = {
      ok: true, doc_id: id(data.doc_id), shard_id: id(data.shard_id), kv_node: id(data.kv_node),
      vec_node: id(data.vec_node), replicated: data.replicated, latency_ms: num(data.latency_ms),
    }
    return result
  }
  async remove(docId: string) {
    await request(gatewayUrl, docPath(docId), undefined, 'DELETE')
  }
}
