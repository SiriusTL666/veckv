import { leader, primary, topology } from './model'
import type { Status } from './model'

export type Tone = 'good' | 'info' | 'warn' | 'bad'
export type Notice = { title: string; detail: string; tone: Tone; kind?: 'promotion' | 'delay' }
export type Entry = Notice & { time: number; id: number }

export function changes(before: Status, after: Status): Notice[] {
  const events: Notice[] = []
  const old = topology(before)
  for (const node of topology(after)) {
    const prev = old.find(n => n.node_id === node.node_id)
    if (!prev) continue
    if (node.alive !== prev.alive) {
      events.push({ title: node.alive ? '节点恢复上线' : '节点离线', detail: node.node_id, tone: node.alive ? 'good' : 'bad' })
    } else if (node.delay_ms !== prev.delay_ms) {
      events.push(node.delay_ms
        ? { title: '已注入网络延迟', detail: node.node_id + ' · +' + node.delay_ms + ' ms', tone: 'warn', kind: 'delay' }
        : { title: '已清除网络延迟', detail: node.node_id, tone: 'good' })
    }
  }
  const elected = leader(after)
  if (elected && (elected.node_id !== leader(before)?.node_id || elected.term !== leader(before)?.term)) {
    events.push({ title: 'Raft 选举完成', detail: elected.node_id + ' 当选 Leader · Term ' + elected.term, tone: 'warn' })
  } else if (!elected && leader(before)) {
    events.push({ title: 'Raft 暂无 Leader', detail: '等待多数派选举', tone: 'warn' })
  }
  for (const s of after.shards) {
    const prev = before.shards.find(p => p.shard_id === s.shard_id)
    if (!prev) continue
    for (const pool of ['kv', 'vector'] as const) {
      const main = primary(s[pool])
      const oldMain = prev[pool].find(n => n.role === 'Primary')
      if (main && main.node_id !== oldMain?.node_id) {
        events.push({ title: (pool === 'kv' ? 'KV' : '向量') + ' 主从切换', detail: s.shard_id + ' → ' + main.node_id, tone: 'info', kind: 'promotion' })
      }
      const replica = s[pool].find(n => n.role === 'Replica' && n.alive)
      const oldReplica = prev[pool].find(n => n.node_id === replica?.node_id)
      if (main && replica && oldReplica && oldReplica.last_seq < main.last_seq &&
          oldMain?.last_seq === main.last_seq && replica.last_seq === main.last_seq) {
        events.push({ title: '副本序列号已追平', detail: replica.node_id + ' · Seq ' + main.last_seq, tone: 'good' })
      }
    }
  }
  if (before.config.index_type !== after.config.index_type || before.config.replication_mode !== after.config.replication_mode) {
    events.push({ title: '集群配置已更新', detail: after.config.replication_mode + ' · ' + after.config.index_type, tone: 'info' })
  }
  return events
}

export function startup(status: Status, mock: boolean): Notice[] {
  const main = leader(status)
  const events: Notice[] = [{ title: mock ? '模拟集群已启动' : '已连接 Gateway', detail: '每秒同步一次集群状态', tone: 'info' }]
  if (main) events.push({ title: mock ? 'Raft 选举完成' : '当前 Raft Leader', detail: main.node_id + ' · Term ' + main.term, tone: mock ? 'warn' : 'info' })
  if (mock) {
    events.push({ title: '分片副本同步完成', detail: 'Shard-1 与 Shard-2 数据已追平', tone: 'good' })
    const vectors = status.shards.reduce((n, shard) => n + shard.vector_count, 0)
    events.push({ title: '向量索引就绪', detail: status.config.index_type + ' · ' + vectors + ' 条向量', tone: 'info' })
    events.push({ title: '集群运行正常', detail: '全部 ' + topology(status).length + ' 个拓扑节点在线', tone: 'good' })
  }
  return events
}
