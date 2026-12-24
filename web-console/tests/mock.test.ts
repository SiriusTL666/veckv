import { beforeEach, describe, expect, it } from 'vitest'
import { MockApi } from '../src/mock'
import { changes } from '../src/events'
import { documents, matches } from '../src/corpus'
import { leader, primary, topology } from '../src/model'
import type { Query, Write } from '../src/model'

const query: Query = { query: 'Raft 如何防止脑裂？', filter: [], top_k: 5, index_type: 'HNSW' }
const doc: Write = { doc_id: 'doc-001', text: '新写入的共识日志', metadata: { year: 2026 }, replication_mode: 'SYNC' }

describe('独立演练', () => {
  let now: number
  let api: MockApi
  beforeEach(() => { now = 0; api = new MockApi(() => now) })
  const kill = (target: string) => api.chaos({ action: 'kill', target })
  const restart = (target: string) => api.chaos({ action: 'restart', target })

  it('返回隔离的快照，拓扑节点不含独立 Embedder', async () => {
    const snapshot = await api.status()
    expect(topology(snapshot)).toHaveLength(12)
    expect(await api.containers()).toHaveLength(13)
    expect(snapshot.shards.reduce((n, s) => n + s.doc_count, 0)).toBe(documents.length)
    snapshot.raft_nodes.length = 0
    expect((await api.status()).raft_nodes).toHaveLength(3)
  })

  it('选举改变任期，旧 Leader 回来后以 Follower 身份追平', async () => {
    const start = await api.status()
    await kill('raft-leader')
    expect(leader(await api.status())).toBeUndefined()
    now += 1000
    const after = await api.status()
    expect(leader(after)).toMatchObject({ node_id: 'meta-2', term: 25 })
    expect(changes(start, after).map(e => e.title)).toEqual(['节点离线', 'Raft 选举完成'])
    await restart('meta-1')
    expect((await api.status()).raft_nodes[0]).toMatchObject({ role: 'Follower', leader_id: 'meta-2', term: 25 })
    await kill('raft-leader')
    now += 1000
    expect(leader(await api.status())?.term).toBe(26)
  })

  it('没有多数派时不生成新 Leader，恢复后重新选举', async () => {
    await kill('meta-2')
    await kill('meta-3')
    now += 5000
    expect(leader(await api.status())).toBeUndefined()
    await expect(api.configure({ index_type: 'FLAT', replication_mode: 'ASYNC' })).rejects.toThrow('Leader')
    await restart('meta-2')
    now += 1000
    expect(leader(await api.status())).toBeDefined()
  })

  it('KV 新主接收写入，宕机节点恢复后追平序列号并记录事件', async () => {
    const start = await api.status()
    await kill('kv-s1-p')
    await expect(api.get('doc-001', 'STRONG')).rejects.toThrow('主节点')
    expect((await api.get('doc-001', 'EVENTUAL')).served_by).toBe('kv-s1-r')
    now += 1000
    const promoted = await api.status()
    expect(primary(promoted.shards[0].kv)?.node_id).toBe('kv-s1-r')
    expect(changes(start, promoted).some(e => e.title === 'KV 主从切换')).toBe(true)
    expect(await api.write(doc)).toMatchObject({ kv_node: 'kv-s1-r', replicated: false })
    await restart('kv-s1-p')
    const behind = await api.status()
    expect(behind.shards[0].kv[0].last_seq).toBeLessThan(behind.shards[0].kv[1].last_seq)
    now += 2000
    const recovered = await api.status()
    expect(changes(behind, recovered).map(e => e.title)).toContain('副本序列号已追平')
    expect((await api.get('doc-001', 'EVENTUAL')).doc?.text).toBe(doc.text)
  })

  it('向量故障切换保持命中集合，调用轨迹显示新节点', async () => {
    const old = await api.search(query)
    await kill('vec-s1-p')
    now += 1000
    const result = await api.search(query)
    expect(result.shard_traces[0]).toMatchObject({ failover: true, vec_node: 'vec-s1-r' })
    expect(result.hits).toEqual(old.hits)
    expect(result.shard_traces[1].failover).toBe(false)
    await restart('vec-s1-p')
    expect((await api.search(query)).shard_traces[0]).toMatchObject({ failover: false, vec_node: 'vec-s1-r' })
  })

  it('延迟反映在节点、性能和链路上，清除后恢复', async () => {
    const old = await api.search(query)
    const set = (delay_ms: number) => api.chaos({ action: 'delay', target: 'vec-s1-p', delay_ms, loss_pct: 0 })
    await set(150)
    expect((await api.status()).metrics.p99_latency_ms).toBeGreaterThan(150)
    expect((await api.search(query)).shard_traces[0].latency_ms).toBeCloseTo(old.shard_traces[0].latency_ms + 150)
    await set(0)
    expect(await api.search(query)).toEqual(old)
  })

  it('自动生成 ID、异步复制、覆盖和删除同步影响两种检索', async () => {
    const created = await api.write({ ...doc, doc_id: undefined, replication_mode: 'ASYNC' })
    expect(created.replicated).toBe(false)
    const group = (await api.status()).shards.find(s => s.shard_id === created.shard_id)!
    expect(group.kv[1].last_seq).toBeLessThan(group.kv[0].last_seq)
    now += 1300
    expect((await api.get(created.doc_id, 'EVENTUAL')).served_by).toBe(group.kv[1].node_id)
    await api.write({ ...doc, doc_id: created.doc_id, text: '唯一检索样例' })
    expect((await api.search({ ...query, query: '唯一检索样例', top_k: 1 })).hits[0].doc_id).toBe(created.doc_id)
    expect((await api.status()).shards.find(s => s.shard_id === created.shard_id)?.doc_count).toBe(group.doc_count)
    await api.remove(created.doc_id)
    expect((await api.get(created.doc_id, 'STRONG')).found).toBe(false)
    expect((await api.search({ ...query, query: '唯一检索样例' })).hits.every(h => h.doc_id !== created.doc_id)).toBe(true)
  })

  it('多个过滤条件取交集，Top-K 在过滤之后生效', async () => {
    const result = await api.search({ ...query, top_k: 2, filter: [
      { field: 'year', op: 'gte', value: '2025' }, { field: 'category', op: 'eq', value: 'raft' },
    ] })
    expect(result.hits).toHaveLength(2)
    expect(result.hits.every(hit => Number(hit.metadata.year) >= 2025 && hit.metadata.category === 'raft')).toBe(true)
    expect(matches(documents[0], [{ field: 'missing', op: 'ne', value: 'test' }])).toBe(false)
    expect((await api.search({ ...query, query: 'What is an embedding?' })).hits[0].text).toContain('embedding')
  })

  it('Gateway 与 Embedder 不可用时给出错误，保留离线恢复入口', async () => {
    await kill('gateway')
    await expect(api.search(query)).rejects.toThrow('Gateway')
    await restart('gateway')
    await kill('embedder')
    await expect(api.write(doc)).rejects.toThrow('Embedder')
    expect((await api.get('doc-001', 'STRONG')).found).toBe(true)
    await restart('embedder')
    expect((await api.search(query)).hits.length).toBeGreaterThan(0)
  })
})
