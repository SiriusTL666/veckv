import { useEffect, useRef, useState } from 'react'
import type { FormEvent } from 'react'
import { ArrowRight, BookOpen, Braces, CheckCircle2, ChevronRight, Database, FilePlus2, Filter as FilterIcon, GitFork, List, LoaderCircle, Search, Trash2, Waypoints, X } from 'lucide-react'
import type { Cluster } from './useCluster'
import { message, operators } from './model'
import type { Filter, IndexType, Lookup, Metadata, Query, ReadMode, Receipt, Result } from './model'
import { Confirm, Segments } from './ui'
import { QueryInput } from './QueryInput'

type Props = { c: Cluster }
const examples = ['Raft 如何防止脑裂？', '副本如何追平日志？', 'HNSW 与 Flat 的区别', 'What is an embedding?']

function Tags({ data }: { data: Metadata }) {
  return <div className="tags">{Object.entries(data || {}).map(([key, value]) =>
    <span key={key}>{key} <b>{typeof value === 'object' ? JSON.stringify(value) : String(value)}</b></span>)}</div>
}

function TracePanel({ result }: { result?: Result }) {
  const total = Math.max(result?.total_latency_ms || 0, .001)
  const embed = result?.embed_latency_ms ?? 0
  const longest = Math.max(0, ...(result?.shard_traces.map(t => t.latency_ms) ?? []))
  return <section className="panel trace-panel">
    <div className="panel-head"><h2><GitFork />链路追踪</h2>{result && <span className="mode-tag">{result.index_type}</span>}</div>
    {!result ? <div className="placeholder"><Waypoints />等待检索</div> :
      <div className="trace">
        <div className="trace-total"><span>总耗时</span><strong>{result.total_latency_ms} <small>ms</small></strong></div>
        <div className="trace-step">
          <div><b>文本向量化</b><strong>{embed} ms</strong></div>
          <small>embedder</small>
          <div className="duration"><i style={{ width: embed / total * 100 + '%' }} /></div>
        </div>
        {result.shard_traces.map(t => <div key={t.shard_id} className="trace-step">
          <div><b>{t.shard_id.replace(/^shard/, 'Shard')}</b><strong>{t.latency_ms} ms</strong></div>
          <small>{t.vec_node}{t.failover && <span className="failover">已切换 · Failover</span>}</small>
          <div className="duration"><i style={{ width: t.latency_ms / total * 100 + '%', marginLeft: embed / total * 100 + '%' }} /></div>
        </div>)}
        {result.total_latency_ms >= embed + longest && <div className="trace-step aggregate">
          <div><b>其余耗时</b><strong>{Math.max(0, total - embed - longest).toFixed(1)} ms</strong></div>
          <small>总耗时减去向量化与最慢分片</small>
          <div className="duration"><i style={{ width: (total - embed - longest) / total * 100 + '%', marginLeft: (embed + longest) / total * 100 + '%' }} /></div>
        </div>}
        <div className="hit-distribution">
          <h3>分片命中</h3>
          {result.shard_traces.map(t => {
            const hits = result.hits.filter(h => h.shard_id === t.shard_id)
            return <div className="distribution" key={t.shard_id}>
              <span>{t.shard_id}</span>
              <div className="duration"><i style={{ width: hits.length / Math.max(1, result.hits.length) * 100 + '%' }} /></div>
              <b>{hits.length} / {result.hits.length}</b>
            </div>
          })}
        </div>
      </div>}
  </section>
}

function Hybrid({ c, lookup, active }: Props & { lookup: (id: string) => void; active: boolean }) {
  const mock = c.mode === 'mock'
  const [text, setText] = useState(mock ? examples[0] : '')
  const [history, setHistory] = useState<string[]>([])
  const [topK, setK] = useState('5')
  const [index, setIndex] = useState<IndexType>()
  const [filters, setFilters] = useState<Filter[]>([])
  const [result, setResult] = useState<Result>()
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState('')
  const indexType = index ?? c.status?.config.index_type ?? 'HNSW'
  const last = useRef<Query>()

  async function submit(queryText: string) {
    const query = queryText.trim()
    if (!query || busy) return
    const filter = filters.map(f => ({ ...f, field: f.field.trim(), value: f.value.trim() }))
    if (filter.some(f => !f.field || !f.value)) return setError('请填完筛选条件，或移除空行')
    if (!Number.isInteger(+topK) || +topK < 1 || +topK > 100) return setError('Top-K 请输入 1 到 100 之间的整数')
    await run({ query, top_k: +topK, index_type: indexType, filter })
  }
  async function run(request: Query) {
    last.current = request
    setBusy(true)
    setError('')
    try {
      const response = await c.api.search(request)
      setResult(response)
      setHistory(old => [request.query, ...old.filter(q => q !== request.query)].slice(0, 8))
    } catch (e) {
      setResult(undefined)
      setError(message(e))
    } finally { setBusy(false) }
  }
  useEffect(() => {
    if (mock && active) {
      // Re-run only the last submitted demo query so a drill is reflected on return.
      if (last.current) void run(last.current)
      else void submit(examples[0])
    }
  }, [active, mock])
  function update(i: number, changes: Partial<Filter>) {
    setFilters(current => current.map((f, j) => i === j ? { ...f, ...changes } : f))
  }
  return <>
    <form className="panel search-form" onSubmit={e => { e.preventDefault(); void submit(text) }}>
      <div className="search-line">
        <QueryInput text={text} setText={setText} active={active} history={history}
          examples={mock ? examples : []} submit={submit} />
        <button className="btn primary" type="submit" disabled={busy || !text.trim()}>
          {busy ? <LoaderCircle size={16} className="animate-spin" /> : null}检索
        </button>
      </div>
      <div className="parameters">
        <label>Top-K <input aria-label="Top-K" type="number" min="1" max="100" required value={topK} onChange={e => setK(e.target.value)} /></label>
        <div>索引 <Segments<IndexType> label="检索索引" values={['HNSW', 'FLAT']} value={indexType} change={setIndex} /></div>
        <button type="button" className="link" onClick={() => setFilters([...filters, { field: 'year', op: 'gte', value: '2024' }])}>
          <FilterIcon size={15} />添加筛选
        </button>
      </div>
      {filters.map((f, i) => <div className="filter-line" key={i}>
        <span>{i ? '且' : '条件'}</span>
        <input list="fieldNames" aria-label="元数据字段" value={f.field} placeholder="字段名" required onChange={e => update(i, { field: e.target.value })} />
        <select aria-label="比较方式" value={f.op} onChange={e => update(i, { op: e.target.value as Filter['op'] })}>
          {Object.entries(operators).map(([key, op]) => <option value={key} key={key}>{op}</option>)}
        </select>
        <input aria-label="筛选值" value={f.value} placeholder="值" required onChange={e => update(i, { value: e.target.value })} />
        <button className="icon-btn" aria-label="移除筛选" type="button" onClick={() => setFilters(filters.filter((_, j) => i !== j))}><X size={16} /></button>
      </div>)}
      <datalist id="fieldNames"><option value="year" /><option value="category" /><option value="author" /></datalist>
      {error && <p className="form-error" role="alert">{error}</p>}
    </form>
    <div className="workspace-grid">
      <section className="panel results">
        <div className="panel-head"><h2><List />检索结果{result && <span className="mode-tag">{result.hits.length}</span>}</h2>
          <span className="help">{mock ? '关键词匹配' : '相似度排序'}</span>
        </div>
        {result && result.query !== text.trim() && <p className="query-note">上次检索 · {result.query}</p>}
        {!result || !result.hits.length ? <div className="placeholder"><BookOpen />{result ? '没有匹配文档' : '输入检索内容'}</div> :
          result.hits.map((hit, i) => <article className="hit" key={hit.doc_id}>
            <div className="hit-header">
              <span className="hit-rank">{String(i + 1).padStart(2, '0')}</span>
              <button className="link" onClick={() => lookup(hit.doc_id)} title="按 ID 查询此文档">{hit.doc_id}<ChevronRight size={14} /></button>
              <span className="shard-tag">{hit.shard_id}</span>
              <div className="score" title="相似度分数"><span><i style={{ width: Math.min(100, Math.max(0, hit.score * 100)) + '%' }} /></span>{Number(hit.score).toFixed(3)}</div>
            </div>
            <p>{hit.text}</p>
            <Tags data={hit.metadata} />
          </article>)}
      </section>
      <TracePanel result={result} />
    </div>
  </>
}

function Docs({ c, request }: Props & { request?: { id: string } }) {
  const mock = c.mode === 'mock'
  const [id, setId] = useState('')
  const [content, setContent] = useState('')
  const [json, setJson] = useState('{}')
  const [mode, setMode] = useState<ReadMode>('STRONG')
  const [key, setKey] = useState(mock ? 'doc-001' : '')
  const [receipt, setReceipt] = useState<Receipt>()
  const [result, setResult] = useState<Lookup>()
  const [writeError, setWriteError] = useState('')
  const [readError, setReadError] = useState('')
  const [busy, setBusy] = useState(false)
  const [deleting, setDeleting] = useState(false)
  const [overwriting, setOverwriting] = useState(false)
  const replication = c.status?.config.replication_mode ?? 'SYNC'
  useEffect(() => {
    if (request) {
      setKey(request.id)
      void read(request.id)
    }
  }, [request])
  async function read(docId: string) {
    if (busy || !docId.trim()) return
    setBusy(true); setReadError(''); setResult(undefined)
    try { setResult(await c.api.get(docId.trim(), mode)) }
    catch (e) { setReadError(message(e)) }
    finally { setBusy(false) }
  }
  async function remove() {
    setDeleting(false)
    if (!result?.doc || busy) return
    const docId = result.doc.doc_id
    setBusy(true); setReadError('')
    try {
      await c.api.remove(docId)
      setResult(undefined)
      if (receipt?.doc_id === docId) setReceipt(undefined)
      c.log({ title: '文档已删除', detail: docId, tone: 'good' })
      void c.refresh(true)
    } catch (e) { setReadError(message(e)) }
    finally { setBusy(false) }
  }
  async function write(e?: FormEvent) {
    e?.preventDefault()
    if (!content.trim() || busy) return
    setWriteError('')
    let metadata
    try {
      metadata = JSON.parse(json)
      if (!metadata || typeof metadata !== 'object' || Array.isArray(metadata)) throw Error()
    } catch { return setWriteError('元数据必须是 JSON 对象，例如 {"year":2026}') }
    if (!mock && id.trim() && !overwriting) return setOverwriting(true)
    setOverwriting(false)
    setReceipt(undefined); setBusy(true)
    try {
      const saved = await c.api.write({ ...(id.trim() && { doc_id: id.trim() }), text: content.trim(), metadata, replication_mode: replication })
      setKey(saved.doc_id); setResult(undefined); setReadError(''); setReceipt(saved)
      c.log({ title: '文档已写入', detail: saved.doc_id + ' · ' + saved.shard_id, tone: 'good' })
      void c.refresh(true)
    } catch (e) { setWriteError(message(e)) }
    finally { setBusy(false) }
  }
  function seed() {
    setId(''); setContent('Raft 通过选举多数派和任期检查，避免网络分区后两个主节点同时提交冲突日志。')
    setJson(JSON.stringify({ year: 2026, category: 'raft', author: '张三' }, null, 2))
    setReceipt(undefined); setWriteError('')
  }
  return <div className="workspace-grid doc-panels">
    <section className="panel">
      <div className="panel-head"><h2><FilePlus2 />写入文档</h2><button className="link text-xs" onClick={seed}>填入示例</button></div>
      <form className="doc-form" onSubmit={write}>
        <label>文档 ID<input placeholder="留空自动生成" value={id} onChange={e => setId(e.target.value)} /></label>
        <label>文档正文<textarea rows={4} placeholder="输入正文" required value={content} onChange={e => setContent(e.target.value)} /></label>
        <label><span className="flex items-center gap-2"><Braces size={16} />元数据 JSON</span>
          <textarea className="font-mono" spellCheck="false" rows={5} value={json} onChange={e => setJson(e.target.value)} /></label>
        <div className="flex items-center justify-between gap-2">
          <span className="help">复制模式 · {replication}</span>
          <button className="btn primary" disabled={!content.trim() || busy}><ArrowRight size={16} />写入文档</button>
        </div>
        {writeError && <p className="form-error" role="alert">{writeError}</p>}
        {receipt && <div className="box">
          <b className="flex items-center gap-2 good"><CheckCircle2 size={16} />已写入 {receipt.doc_id}</b>
          <p className="help mt-2">{receipt.shard_id} · {receipt.kv_node} / {receipt.vec_node} · {receipt.latency_ms} ms</p>
          <p className="help">{receipt.replicated ? '已复制到副本' : '尚未确认副本同步'}</p>
        </div>}
      </form>
    </section>
    <section className="panel">
      <div className="panel-head"><h2><Database />KV 精确查询</h2></div>
      <form className="doc-form" onSubmit={e => { e.preventDefault(); void read(key) }}>
        <div className="read-key"><div className="flex flex-wrap gap-2 items-center">读取模式
          <Segments<ReadMode> label="读取模式" values={['STRONG', 'EVENTUAL']} value={mode} change={v => { setMode(v); setResult(undefined) }} disabled={busy} hints={['强一致读', '最终一致读']} />
        </div>
        <div className="flex items-center gap-2">
          <input className="flex-1" aria-label="查询文档 ID" placeholder="输入文档 ID" required disabled={busy} value={key} onChange={e => { setKey(e.target.value); setResult(undefined) }} />
          <button className="btn primary" disabled={!key.trim() || busy}><Search size={16} />查询</button>
        </div>
        </div>
        {readError && <p className="form-error" role="alert">{readError}</p>}
        {result && result.found && result.doc ? <div className="box record">
          <strong>{result.doc.doc_id}</strong>
          <p className="help mt-2">{result.shard_id} · {result.served_by} · {result.latency_ms} ms {result.doc.seq != null && ' · Seq ' + result.doc.seq}</p>
          <p className="my-4 whitespace-pre-wrap">{result.doc.text}</p><Tags data={result.doc.metadata} />
          <div className="flex mt-4">
            <button type="button" className="link" onClick={() => {
              setId(result.doc!.doc_id); setContent(result.doc!.text); setJson(JSON.stringify(result.doc!.metadata, null, 2)); setReceipt(undefined)
            }}>载入编辑</button>
            <button type="button" className="kill" disabled={busy} onClick={() => setDeleting(true)}><Trash2 size={14} />删除文档</button>
          </div>
        </div> : <div className="placeholder"><Database />{result ? '未找到该文档' : '输入文档 ID'}</div>}
      </form>
    </section>
    {deleting && <Confirm title="删除文档" label="确认删除" close={() => setDeleting(false)} accept={remove}>
      将同时删除 {result?.doc?.doc_id} 的 KV 记录和向量索引。此操作无法撤销。
    </Confirm>}
    {overwriting && <Confirm title="确认写入真实集群" label="确认写入" close={() => setOverwriting(false)} accept={() => write()}>
      如果 {id.trim()} 已存在，此次写入将覆盖原文档及元数据。
    </Confirm>}
  </div>
}

export function Workspace({ c, active }: Props & { active: boolean }) {
  const [docs, setDocs] = useState(false)
  const [request, setRequest] = useState<{ id: string }>()
  return <>
    <div className="page-heading">
      <h1>检索工作台</h1>
      <div className="work-tabs"><Segments label="工作台视图" values={['混合检索', '文档管理']}
        panels={['search-results', 'document-management']} value={docs ? '文档管理' : '混合检索'} change={v => setDocs(v === '文档管理')} /></div>
    </div>
    <div className="u416-pn" id="search-results" hidden={docs}><Hybrid c={c} active={active && !docs} lookup={id => { setRequest({ id }); setDocs(true) }} /></div>
    <div className="u416-pn" id="document-management" hidden={!docs}><Docs c={c} request={request} /></div>
  </>
}
