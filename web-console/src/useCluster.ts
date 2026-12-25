import { useCallback, useEffect, useRef, useState } from 'react'
import { LiveApi } from './api'
import { changes, startup } from './events'
import type { Entry, Notice } from './events'
import { MockApi, traffic } from './mock'
import { message, topology } from './model'
import type { Action, Agent, Api, Config, Mode, Sample, Status } from './model'

export function useCluster(mode: Mode) {
  const [api] = useState<Api>(() => mode === 'mock' ? new MockApi() : new LiveApi())
  const [status, setStatus] = useState<Status>()
  const [agents, setAgents] = useState<Agent[]>([])
  const [samples, setSamples] = useState<Sample[]>(() => {
    const now = Math.floor(Date.now() / 1000)
    return mode === 'live' ? [] : Array.from({ length: 119 }, (_, i) => {
      const second = now - 119 + i
      return { time: second * 1000, ...traffic(second) }
    })
  })
  const [events, setEvents] = useState<Entry[]>([])
  const [toast, setToast] = useState<Entry>()
  const [error, setError] = useState('')
  const [chaosError, setChaosError] = useState('')
  const [busy, setBusy] = useState(false)
  const [updated, setUpdated] = useState(0)
  const previous = useRef<Status>()
  const nextId = useRef(0)
  const generation = useRef(0)
  const polling = useRef(false)
  const locked = useRef(false)
  const lastError = useRef('')
  const demoTimer = useRef<number>()

  const log = useCallback((item: Notice, notify = true, time = Date.now()) => {
    const entry = { ...item, time, id: ++nextId.current }
    setEvents(old => [entry, ...old].slice(0, 120))
    if (notify) setToast(entry)
  }, [])
  useEffect(() => {
    if (!toast) return
    const id = setTimeout(() => setToast(undefined), 3200)
    return () => clearTimeout(id)
  }, [toast])

  const refresh = useCallback(async (force = false) => {
    if (!force && polling.current) return
    const id = ++generation.current
    polling.current = true
    const [snapshot, containers] = await Promise.allSettled([api.status(), api.containers()])
    if (generation.current !== id) return
    polling.current = false
    const agents = containers.status === 'fulfilled' ? containers.value : []
    setAgents(agents)
    setChaosError(containers.status === 'rejected' ? message(containers.reason) : '')
    if (snapshot.status === 'rejected') {
      const reason = message(snapshot.reason)
      if (lastError.current !== reason) log({ title: '状态同步失败', detail: reason, tone: 'bad' }, false)
      lastError.current = reason
      setError(reason)
      return
    }
    if (lastError.current) log({ title: '状态同步恢复', detail: '已重新连接 Gateway', tone: 'good' })
    lastError.current = ''
    setError('')
    const current = snapshot.value
    for (const n of topology(current)) {
      const container = agents.find(a => a.node_id === n.node_id)
      if (container) n.delay_ms = container.delay_ms
    }
    const now = Date.now()
    if (!previous.current) {
      const entries = startup(current, mode === 'mock')
      entries.forEach((e, i) => log(e, false, now - (mode === 'mock' ? (entries.length - i - 1) * 3200 : 0)))
    } else {
      for (const entry of changes(previous.current, current)) log(entry)
    }
    previous.current = current
    setStatus(current)
    setUpdated(now)
    const time = Math.floor(now / 1000) * 1000
    setSamples(old => [...old.filter(s => s.time < time && time - s.time < 120000), { time, ...current.metrics }])
  }, [api, log, mode])

  useEffect(() => {
    void refresh(true)
    const timer = setInterval(() => { void refresh() }, 1000)
    return () => { clearInterval(timer); clearTimeout(demoTimer.current); generation.current++ }
  }, [refresh])

  async function execute(fn: () => Promise<void>) {
    if (locked.current) return false
    locked.current = true
    setBusy(true)
    try {
      await fn()
      return true
    } catch (e) {
      log({ title: '操作失败', detail: message(e), tone: 'bad' })
      return false
    } finally {
      await refresh(true)
      locked.current = false
      setBusy(false)
    }
  }

  // Only manage topology nodes and the embedder, never the console or chaos agent itself.
  const managed = (status ? topology(status) : []).map(n => {
    const container = agents.find(a => a.node_id === n.node_id)
    return container && !container.alive ? { ...n, alive: false } : n
  })
  for (const agent of agents) {
    if (/^(gateway|embedder|meta-\d+|(?:kv|vec)-s\d+-[pr])$/.test(agent.node_id) &&
        !managed.some(n => n.node_id === agent.node_id)) managed.push(agent)
  }
  const damaged = managed.filter(n => !n.alive || n.delay_ms > 0)
  const restore = () => execute(async () => {
    const failures: string[] = []
    for (const n of damaged) {
      try {
        if (!n.alive) await api.chaos({ action: 'restart', target: n.node_id })
        if (n.delay_ms) await api.chaos({ action: 'delay', target: n.node_id, delay_ms: 0, loss_pct: 0 })
      } catch (e) { failures.push(n.node_id + ' · ' + message(e)) }
    }
    if (failures.length) throw Error(failures.join('，'))
    log({ title: '恢复指令已执行', detail: damaged.length + ' 个节点，等待状态同步', tone: 'info' })
  })
  return {
    api, mode, status, error, chaosError, managed, damaged, samples, busy, updated, toast, events, log, refresh,
    clear: () => setEvents([]), dismiss: () => setToast(undefined), restore,
    configure: (config: Config) => execute(() => api.configure(config)),
    send: (command: Action) => execute(async () => {
      await api.chaos(command)
      if (mode === 'mock' && command.action === 'kill') {
        // Sample the simulated election once it completes, independent of the poll's phase.
        clearTimeout(demoTimer.current)
        demoTimer.current = window.setTimeout(() => { void refresh() }, 970)
      }
      if (command.target === 'embedder' || mode === 'live') {
        log({ title: '演练指令已发送', detail: command.target + ' · ' + command.action, tone: 'info' })
      }
    }),
  }
}
export type Cluster = ReturnType<typeof useCluster>
