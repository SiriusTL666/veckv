import type { Doc, Filter } from './model'

const examples: [string, number, string][] = [
  ['raft', 2026, 'Raft 如何防止脑裂？候选人需要拿到集群的多数票才能当选 Leader。同一任期内，每个节点至多投出一票。'],
  ['raft', 2025, '网络分区时，少数派中的旧 Leader 无法获得多数确认。多数派可以在新任期中重新选主，继续提交日志。'],
  ['raft', 2024, 'Raft 使用递增的 Term 标记任期。收到更高任期的 RPC 时，候选人或旧 Leader 会立即退回 Follower 状态。'],
  ['raft', 2023, '随机选举超时用于减少多个 Follower 同时发起选举的概率，从而减少平票和重复选举。'],
  ['raft', 2026, 'Raft 日志复制通过 AppendEntries 检查前一个日志条目的索引和任期，逐步修复副本间的分歧。'],
  ['raft', 2025, 'In Raft, a leader needs a majority to commit entries from its current term. Two majorities always intersect.'],
  ['kv', 2026, 'KV 节点通过预写日志 WAL 记录更新。副本重启时可以从已应用的序列号开始，拉取缺少的增量记录。'],
  ['kv', 2024, '同步复制在响应前等待指定副本确认。异步复制提前返回，在副本追平前存在读到旧数据的可能。'],
  ['vector', 2026, 'HNSW 通过分层近邻图执行近似向量检索。增大搜索范围往往能提高召回率，同时增加查询耗时。'],
  ['vector', 2025, 'Flat 索引逐条计算向量相似度，适合作为评估近似检索结果 Recall@K 的精确基线。'],
  ['gateway', 2024, '一致性哈希把文档和虚拟节点映射到同一个环上，扩容时只有部分键需要重新分配。'],
  ['gateway', 2026, '网关并行查询各个向量分片，合并局部 Top-K 得到全局候选结果，再从 KV 分片取回文档正文。'],
  ['vector', 2024, '混合检索先通过元数据筛选候选文档，再在候选集合内执行向量相似度搜索。'],
  ['kv', 2025, '主从切换需要限制旧主继续写入。租约和版本检查可以协助存储节点拒绝过期请求。'],
  ['gateway', 2025, 'Snowflake ID combines a timestamp, a machine identifier and a local sequence number.'],
  ['vector', 2025, 'An embedding maps text to a dense vector. Cosine similarity compares the direction of two vectors.'],
]

export const documents: Doc[] = examples.map(([category, year, text], i) => ({
  doc_id: 'doc-' + String(i + 1).padStart(3, '0'),
  text,
  metadata: { category, year, author: ['陈思远', '林清', '周宁', '顾言'][i % 4] },
}))

export function matches(doc: Doc, filters: Filter[]) {
  return filters.every(({ field, op, value }) => {
    if (!Object.hasOwn(doc.metadata, field)) return false
    const actual = doc.metadata[field]
    if (op === 'eq') return String(actual) === value
    if (op === 'ne') return String(actual) !== value
    const a = Number(actual)
    const b = Number(value)
    if (!Number.isFinite(a) || !Number.isFinite(b)) return false
    return op === 'gte' ? a >= b : op === 'gt' ? a > b : op === 'lte' ? a <= b : a < b
  })
}

// Demo ranking only: character overlap plus a few domain synonyms. No vector model runs in the browser.
const topics = [
  /共识|选主|选举|任期|脑裂|raft|leader|多数|quorum|网络分区/i,
  /复制|wal|副本|主从|日志|replica/i, /向量|语义|检索|嵌入|vector|embedding|hnsw|flat/i,
  /分片|路由|哈希|gateway|网关/i,
]
export function similarity(query: string, doc: Doc) {
  const text = doc.text.toLowerCase()
  const units = [...new Set(query.toLowerCase().match(/[a-z0-9]+|[\u4e00-\u9fff]/g) ?? [])]
  const common = units.filter(token => text.includes(token)).length / Math.max(units.length, 1)
  const related = topics.some(t => t.test(query) && t.test(text))
  if (!common && !related) return 0
  return Math.min(0.995, 0.21 + 0.49 * common + (related ? 0.26 : 0) + (text.includes(query.toLowerCase()) ? 0.025 : 0))
}
