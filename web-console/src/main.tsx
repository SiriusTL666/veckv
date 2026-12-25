import { StrictMode, useEffect, useState } from 'react'
import { createRoot } from 'react-dom/client'
import { Box, Check, ChevronDown, Clock3, Database, FlaskConical, LayoutDashboard, Maximize, Minimize, Search, TriangleAlert } from 'lucide-react'
import '@fontsource/jetbrains-mono/latin-500.css'
import './styles.css'
import './lucian.css'
import './dashboard.css'
import './workspace.css'
import { chaosUrl, gatewayUrl, initialMode } from './api'
import { useCluster } from './useCluster'
import { timeOf } from './model'
import type { Mode } from './model'
import { Dialog, Toast } from './ui'
import { Dashboard } from './Dashboard'
import { Workspace } from './Workspace'

function Clock() {
  const [now, setNow] = useState(Date.now)
  useEffect(() => {
    const t = setInterval(() => setNow(Date.now()), 1000)
    return () => clearInterval(t)
  }, [])
  return <span className="clock"><Clock3 size={15} />{timeOf(now)}</span>
}

function Source({ mode, switchMode, close }: { mode: Mode; switchMode: (m: Mode) => void; close: () => void }) {
  const [next, setNext] = useState(mode)
  return <Dialog title="数据源" close={close}>
    <div className="source-options">
      <button aria-pressed={next === 'mock'} onClick={() => setNext('mock')}>
        <FlaskConical size={21} /><span><b>模拟数据</b><small>本地演练，刷新或切换后重置。</small></span>
        {next === 'mock' && <Check size={17} />}
      </button>
      <button aria-pressed={next === 'live'} onClick={() => setNext('live')}>
        <Database size={21} /><span><b>真实集群</b><small>Gateway · {gatewayUrl}<br />Chaos · {chaosUrl}</small></span>
        {next === 'live' && <Check size={17} />}
      </button>
    </div>
    <p className="help mt-4">{next === 'mock' ? '本地关键词检索，性能指标为模拟值。' : '写入、配置和故障操作将影响真实服务。'}</p>
    <div className="flex justify-end gap-2 mt-4">
      <button className="btn" onClick={close}>取消</button>
      <button className="btn primary" disabled={next === mode} onClick={() => switchMode(next)}>切换数据源</button>
    </div>
  </Dialog>
}

function Console({ mode, switchMode }: { mode: Mode; switchMode: (m: Mode) => void }) {
  const c = useCluster(mode)
  const [tab, setTab] = useState<'monitor' | 'search'>('monitor')
  const [showSource, setShowSource] = useState(false)
  const [full, setFull] = useState(!!document.fullscreenElement)
  const [visited, setVisited] = useState(false)
  useEffect(() => {
    const onFull = () => setFull(!!document.fullscreenElement)
    document.addEventListener('fullscreenchange', onFull)
    return () => document.removeEventListener('fullscreenchange', onFull)
  }, [])
  useEffect(() => { document.title = 'VecKV · ' + (tab === 'monitor' ? '集群监控' : '检索工作台') }, [tab])
  async function fullscreen() {
    try {
      if (full) await document.exitFullscreen()
      else await document.documentElement.requestFullscreen()
    } catch {
      c.log({ title: '无法进入全屏', detail: '请使用浏览器的全屏功能', tone: 'warn' })
    }
  }
  return <>
    <header className="topbar">
      <div className="frame top-content">
        <div className="brand"><img alt="" src="/logo.svg" width="32" height="32" />VecKV</div>
        <nav aria-label="主导航">
          <button aria-current={tab === 'monitor' ? 'page' : undefined} onClick={() => setTab('monitor')}><LayoutDashboard size={17} />集群监控</button>
          <button aria-current={tab === 'search' ? 'page' : undefined} onClick={() => { setVisited(true); setTab('search') }}><Search size={18} />检索工作台</button>
        </nav>
        <div className="top-tools">
          <button onClick={() => setShowSource(true)} className={'source-btn ' + mode} disabled={c.busy}>
            {mode === 'mock' ? <FlaskConical size={15} /> : <Box size={15} />}
            {mode === 'mock' ? '模拟数据' : '真实集群'}<ChevronDown size={14} />
          </button>
          <Clock />
          {document.fullscreenEnabled && <button className="icon-btn" aria-label={full ? '退出全屏' : '全屏展示'} title={full ? '退出全屏' : '全屏展示'} onClick={fullscreen}>
            {full ? <Minimize size={18} /> : <Maximize size={18} />}
          </button>}
        </div>
      </div>
    </header>
    <main className="frame">
      {c.error && <div className="banner" role="alert">
        <TriangleAlert size={18} />{c.error}。{c.updated ? '最近同步 ' + timeOf(c.updated) + '。' : '正在重试。'}
        <button onClick={() => setShowSource(true)}>切换数据源</button>
      </div>}
      {tab === 'monitor' && <Dashboard c={c} />}
      {visited && <div hidden={tab !== 'search'}><Workspace c={c} active={tab === 'search'} /></div>}
    </main>
    {showSource && <Source mode={mode} close={() => setShowSource(false)} switchMode={switchMode} />}
    <Toast entry={c.toast} dismiss={c.dismiss} />
  </>
}

function App() {
  const [mode, setMode] = useState<Mode>(initialMode)
  return <Console key={mode} mode={mode} switchMode={setMode} />
}

createRoot(document.getElementById('root')!).render(<StrictMode><App /></StrictMode>)
