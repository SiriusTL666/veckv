import { afterEach, expect, it, vi } from 'vitest'
import { chaosUrl, gatewayUrl, LiveApi, normalizeContainers, normalizeStatus } from '../src/api'
import { MockApi } from '../src/mock'

const api = new LiveApi()
afterEach(() => { vi.unstubAllGlobals(); vi.useRealTimers() })

it('状态可包含按角色分组的主从对象或数组，数值字符串可识别', async () => {
  const s = await new MockApi().status()
  const shard = s.shards[0]
  const normalized = normalizeStatus({ ...s, metrics: { ...s.metrics, qps: '98' }, shards: [{
    ...shard, kv: { primary: { ...shard.kv[0], role: 'PRIMARY' }, replica: shard.kv[1] },
    vector: undefined, vec_primary: shard.vector[0], vec_replica: shard.vector[1],
  }] })
  expect(normalized.shards[0]).toEqual(shard)
  expect(normalized.metrics.qps).toBe(98)
  expect(() => normalizeStatus({ ...s, metrics: {} })).toThrow()
  expect(() => normalizeStatus({ ...s, shards: [{ ...shard, kv: [] }] })).toThrow('分片节点')
})

it('只有副本时不将其误判为主节点', async () => {
  const s = await new MockApi().status()
  const n = { node_id: 'kv-s1-r', alive: true, last_seq: 6 }
  const normalized = normalizeStatus({ ...s, shards: [{ ...s.shards[0], kv: { replica: n } }] })
  expect(normalized.shards[0].kv[0].role).toBe('Replica')
})

it('兼容容器名前缀和不同的状态包装方式', () => {
  const example = [{ name: 'veckv-meta-1', status: 'running', delay_ms: 150 }, { node_id: 'kv-s1-p', status: 'exited' }]
  expect(normalizeContainers({ containers: example })).toEqual([
    { node_id: 'meta-1', alive: true, delay_ms: 150 }, { node_id: 'kv-s1-p', alive: false, delay_ms: 0 },
  ])
  expect(normalizeContainers(example)).toEqual(normalizeContainers({ containers: example }))
})

it('Gateway 和 Chaos 分别使用冻结的服务地址、方法和请求体', async () => {
  const fetch = vi.fn().mockResolvedValueOnce(Response.json({ found: false }))
    .mockResolvedValueOnce(new Response(null, { status: 204 }))
    .mockResolvedValueOnce(Response.json({ ok: true }))
    .mockResolvedValueOnce(Response.json({ ok: true }))
  vi.stubGlobal('fetch', fetch)
  const id = '论文 1?#'
  const path = gatewayUrl + '/api/v1/docs/' + encodeURIComponent(id)
  await api.get(id, 'STRONG')
  await api.remove(id)
  const config = { replication_mode: 'ASYNC', index_type: 'FLAT' } as const
  await api.configure(config)
  await api.chaos({ action: 'delay', target: 'kv-s1-p', delay_ms: 150, loss_pct: 0 })
  expect(fetch.mock.calls.map(([url, init]) => [init.method, url, init.body && JSON.parse(init.body)])).toEqual([
    ['GET', path + '?read_mode=STRONG', undefined], ['DELETE', path, undefined],
    ['POST', gatewayUrl + '/api/v1/cluster/config', config],
    ['POST', chaosUrl + '/api/v1/chaos/delay', { target: 'kv-s1-p', delay_ms: 150, loss_pct: 0 }],
  ])
})

it('明确报告后端错误和无效响应，写操作不自动重放', async () => {
  const fetch = vi.fn().mockResolvedValueOnce(Response.json({ error: 'unavailable' }, { status: 503 }))
    .mockResolvedValueOnce(Response.json({ ok: false, message: 'busy' }))
    .mockResolvedValueOnce(new Response('<html></html>'))
  vi.stubGlobal('fetch', fetch)
  await expect(api.chaos({ action: 'kill', target: 'raft-leader' })).rejects.toThrow('unavailable')
  await expect(api.remove('abc')).rejects.toThrow('busy')
  await expect(api.status()).rejects.toThrow('非 JSON')
  expect(fetch).toHaveBeenCalledTimes(3)
})

it('网关无响应时中止请求', async () => {
  vi.useFakeTimers()
  vi.stubGlobal('fetch', (_url: string, init: RequestInit) => new Promise((_resolve, reject) => {
    init.signal?.addEventListener('abort', () => reject(Error('aborted')))
  }))
  const result = expect(api.status()).rejects.toThrow('Gateway 请求超时')
  await vi.advanceTimersByTimeAsync(1500)
  await result
})

it('解析搜索、精确读和写入回执，保留长整数形式的字符串 ID', async () => {
  const doc = { doc_id: '9123456789123456789', text: '任期', metadata: { year: 2024 } }
  const input = { query: '任期', index_type: 'FLAT', top_k: 1, filter: [{ field: 'year', op: 'gte', value: '2024' }] } as const
  const fetch = vi.fn().mockResolvedValueOnce(Response.json({
    ...input, total_latency_ms: 10, embed_latency_ms: 4,
    hits: [{ ...doc, shard_id: 'shard-1', score: 0.91 }],
    shard_traces: [{ shard_id: 'shard-1', vec_node: 'vec-s1-r', latency_ms: 3, failover: true }],
  })).mockResolvedValueOnce(Response.json({
    found: true, doc, shard_id: 'shard-1', served_by: 'kv-s1-p', latency_ms: 1,
  })).mockResolvedValueOnce(Response.json({
    ok: true, doc_id: doc.doc_id, kv_node: 'kv-s1-p', vec_node: 'vec-s1-p', shard_id: 'shard-1',
    replicated: true, latency_ms: 8,
  }))
  vi.stubGlobal('fetch', fetch)
  const result = await api.search({ ...input, filter: [...input.filter] })
  expect(result.hits[0].doc_id).toBe(doc.doc_id)
  expect(result.shard_traces[0].failover).toBe(true)
  expect((await api.get(doc.doc_id, 'EVENTUAL')).doc).toEqual(doc)
  expect((await api.write({ ...doc, replication_mode: 'SYNC' })).replicated).toBe(true)
  expect(JSON.parse(fetch.mock.calls[0][1].body)).toEqual(input)
  expect(JSON.parse(fetch.mock.calls[2][1].body)).toEqual({ ...doc, replication_mode: 'SYNC' })
})

it('拒绝无效响应和 ID，不把异常结果渲染成成功记录', async () => {
  const fetch = vi.fn().mockResolvedValueOnce(Response.json({ found: true, doc: { doc_id: 'x' } }))
    .mockResolvedValueOnce(Response.json({ hits: [], shard_traces: [{}] }))
  vi.stubGlobal('fetch', fetch)
  await expect(api.get('a', 'STRONG')).rejects.toThrow()
  await expect(api.search({ query: 'x', index_type: 'HNSW', top_k: 5, filter: [] })).rejects.toThrow()
  await expect(api.remove('..')).rejects.toThrow('文档 ID')
  expect(fetch).toHaveBeenCalledTimes(2)
})
