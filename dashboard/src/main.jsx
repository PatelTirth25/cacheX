import React, { useCallback, useEffect, useMemo, useState } from 'react'
import { createRoot } from 'react-dom/client'
import './styles.css'

const initialOverview = {
  node: { id: '—', address: '—', keys: 0, memory_bytes: 0, uptime_secs: 0 },
  nodes: [],
  replication_factor: 1,
  partitioner: '—',
  capacity: 0,
  aof_path: '—',
}

const initialServerForm = {
  node_id: 'node-1',
  address: '127.0.0.1:7000',
  dashboard_address: '127.0.0.1:7601',
  aof_path: 'node-1.aof',
  nodes: 'node-1=127.0.0.1:7000',
  partitioner: 'consistent',
  replication_factor: '1',
  capacity: '10000',
  heartbeat_interval_ms: '1000',
}

const initialMetrics = {
  requests: 0,
  requests_per_sec: 0,
  hit_rate: 0,
  hits: 0,
  misses: 0,
  sets: 0,
  deletes: 0,
  evictions: 0,
  keys: 0,
  memory_bytes: 0,
  uptime_secs: 0,
  latency_us: { p50: 0, p95: 0, p99: 0 },
}

function formatBytes(bytes) {
  if (!bytes) return '0 B'
  const units = ['B', 'KB', 'MB', 'GB']
  const index = Math.min(Math.floor(Math.log(bytes) / Math.log(1024)), units.length - 1)
  return `${(bytes / 1024 ** index).toFixed(index ? 1 : 0)} ${units[index]}`
}

function formatUptime(seconds) {
  const hours = Math.floor(seconds / 3600)
  const minutes = Math.floor((seconds % 3600) / 60)
  return hours ? `${hours}h ${minutes}m` : `${minutes}m ${seconds % 60}s`
}

function responseLabel(response) {
  if (!response) return ''
  if (typeof response === 'string') return response.toUpperCase()
  if (response.Ok !== undefined) return 'OK'
  if (response.Pong !== undefined) return 'PONG'
  if (response.Error) return `ERROR: ${response.Error}`
  if (response.Value !== undefined) return response.Value ? `VALUE ${new TextDecoder().decode(new Uint8Array(response.Value))}` : '(nil)'
  return JSON.stringify(response)
}

function App() {
  const [apiBase, setApiBase] = useState(() => localStorage.getItem('cachex-api') || 'http://127.0.0.1:7600')
  const [dataApiBase, setDataApiBase] = useState(null)
  const [connectedEndpoint, setConnectedEndpoint] = useState(null)
  const [overview, setOverview] = useState(initialOverview)
  const [history, setHistory] = useState([])
  const [activeView, setActiveView] = useState('overview')
  const [connected, setConnected] = useState(false)
  const [loading, setLoading] = useState(false)
  const [lastUpdated, setLastUpdated] = useState(null)
  const [operation, setOperation] = useState('GET')
  const [key, setKey] = useState('')
  const [value, setValue] = useState('')
  const [ttl, setTtl] = useState('')
  const [result, setResult] = useState('')
  const [servers, setServers] = useState([])
  const [serverForm, setServerForm] = useState(initialServerForm)
  const [serverLoading, setServerLoading] = useState(false)
  const [telemetry, setTelemetry] = useState(initialMetrics)
  const [metricHistory, setMetricHistory] = useState([])
  const [clusterMetrics, setClusterMetrics] = useState([])

  const fetchOverview = useCallback(async () => {
    setLoading(true)
    try {
      const managerBase = apiBase.replace(/\/$/, '')
      let managed = []
      try {
        const managedResponse = await fetch(`${managerBase}/api/servers`)
        if (managedResponse.ok) managed = (await managedResponse.json()).servers || []
      } catch { /* A directly connected cache node can still provide its own overview. */ }
      setServers(managed)

      const candidates = [...new Set([
        ...managed.map((server) => `http://${server.dashboard_address}`),
        managerBase,
      ])]
      const activeOverviews = []
      for (const endpoint of candidates) {
        try {
          const response = await fetch(`${endpoint}/api/overview`)
          if (!response.ok) continue
          const next = await response.json()
          if (next.node?.id !== 'dashboard-manager') activeOverviews.push({ endpoint, overview: next })
        } catch { /* Try the next active node. */ }
      }
      if (activeOverviews.length === 0) {
        const response = await fetch(`${managerBase}/api/overview`)
        if (response.ok && (await response.json()).node?.id === 'dashboard-manager') {
          setOverview(initialOverview)
          setDataApiBase(null)
          setConnected(true)
          setConnectedEndpoint(managerBase)
          setLastUpdated(new Date())
          return
        }
        throw new Error('No active CacheX node is reachable')
      }
      activeOverviews.sort((left, right) => right.overview.nodes.length - left.overview.nodes.length)
      const primary = activeOverviews[0]
      const nodes = new Map()
      activeOverviews.forEach(({ overview: nodeOverview }) => {
        nodeOverview.nodes.forEach((node) => nodes.set(node.id, { ...nodes.get(node.id), ...node }))
        nodes.set(nodeOverview.node.id, {
          ...nodes.get(nodeOverview.node.id), id: nodeOverview.node.id,
          address: nodeOverview.node.address, status: 'healthy', local: nodeOverview.node.id === primary.overview.node.id,
        })
      })
      setOverview({ ...primary.overview, nodes: [...nodes.values()] })
      setDataApiBase(primary.endpoint)
      setConnected(true)
      setConnectedEndpoint(managerBase)
      setLastUpdated(new Date())
    } catch (error) {
      setConnected(false)
      setConnectedEndpoint(null)
      setDataApiBase(null)
    } finally {
      setLoading(false)
    }
  }, [apiBase])

  const fetchServers = useCallback(async () => {
    try {
      const response = await fetch(`${apiBase.replace(/\/$/, '')}/api/servers`)
      if (!response.ok) throw new Error(`HTTP ${response.status}`)
      setServers((await response.json()).servers || [])
    } catch {
      setServers([])
    }
  }, [apiBase])

  const fetchMetrics = useCallback(async () => {
    if (!dataApiBase) return
    try {
      const response = await fetch(`${dataApiBase.replace(/\/$/, '')}/api/metrics`)
      if (!response.ok) throw new Error(`HTTP ${response.status}`)
      const nextMetrics = await response.json()
      setTelemetry(nextMetrics)
      setMetricHistory((history) => [...history, { time: new Date(), ...nextMetrics }].slice(-60))
    } catch {
      // Overview connectivity owns the connection indicator; metrics can briefly lag.
    }
  }, [apiBase, dataApiBase])

  const fetchClusterMetrics = useCallback(async () => {
    if (!dataApiBase) return
    try {
      const response = await fetch(`${dataApiBase.replace(/\/$/, '')}/api/cluster-metrics`)
      if (!response.ok) throw new Error(`HTTP ${response.status}`)
      setClusterMetrics((await response.json()).nodes || [])
    } catch {
      setClusterMetrics([])
    }
  }, [apiBase, dataApiBase])

  useEffect(() => {
    fetchOverview()
    fetchServers()
    fetchMetrics()
    fetchClusterMetrics()
    const timer = setInterval(fetchOverview, 5000)
    const serverTimer = setInterval(fetchServers, 3000)
    const metricsTimer = setInterval(fetchMetrics, 1000)
    const clusterMetricsTimer = setInterval(fetchClusterMetrics, 5000)
    return () => {
      clearInterval(timer)
      clearInterval(serverTimer)
      clearInterval(metricsTimer)
      clearInterval(clusterMetricsTimer)
    }
  }, [fetchOverview, fetchServers, fetchMetrics, fetchClusterMetrics])

  const metrics = useMemo(() => [
    { label: 'Nodes', value: `${overview.nodes.filter((node) => node.status === 'healthy').length} / ${overview.nodes.length || '—'}`, note: overview.nodes.some((node) => node.status !== 'healthy') ? 'degraded' : 'all healthy', tone: overview.nodes.some((node) => node.status !== 'healthy') ? 'red' : 'green' },
    { label: 'Requests/sec', value: telemetry.requests_per_sec.toFixed(1), note: `${telemetry.requests.toLocaleString()} total`, tone: 'blue' },
    { label: 'Hit rate', value: `${telemetry.hit_rate.toFixed(1)}%`, note: `${telemetry.hits.toLocaleString()} hits · ${telemetry.misses.toLocaleString()} misses`, tone: 'purple' },
    { label: 'P99 latency', value: `${telemetry.latency_us.p99.toLocaleString()} μs`, note: `P50 ${telemetry.latency_us.p50.toLocaleString()} μs`, tone: 'orange' },
  ], [connected, overview, telemetry])

  async function runOperation(event) {
    event.preventDefault()
    if (!dataApiBase) return setResult('No active CacheX node is available. Start a server in Server manager first.')
    if (!key.trim()) return setResult('Enter a key first.')
    const payload = { operation, key: key.trim() }
    if (operation === 'SET') {
      if (!value) return setResult('Enter a value for SET.')
      payload.value = value
      if (ttl) payload.ttl_secs = Number(ttl)
    }
    try {
      const response = await fetch(`${dataApiBase.replace(/\/$/, '')}/api/command`, {
        method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(payload),
      })
      const data = await response.json()
      const label = data.response ? responseLabel(data.response) : data.error
      const route = data.route?.primary
        ? `Hash owner ${data.route.primary.id}; replicas ${data.route.replicas.length ? data.route.replicas.map((node) => node.id).join(', ') : 'none'}`
        : ''
      const displayResult = route ? `${label} · ${route}` : label
      setResult(displayResult)
      setHistory((items) => [{ operation, key, result: displayResult, time: new Date() }, ...items].slice(0, 6))
      fetchOverview()
    } catch (error) {
      setResult(`Request failed: ${error.message}`)
    }
  }

  function saveEndpoint(event) {
    event.preventDefault()
    localStorage.setItem('cachex-api', apiBase)
    fetchOverview()
  }

  function updateEndpoint(event) {
    const nextEndpoint = event.target.value
    setApiBase(nextEndpoint)
    if (nextEndpoint.replace(/\/$/, '') !== connectedEndpoint) {
      setConnected(false)
      setMetricHistory([])
      setClusterMetrics([])
    }
  }

  function updateServerField(event) {
    const { name, value: fieldValue } = event.target
    if (name === 'node_id') {
      const cachePort = 7000 + servers.length
      const dashboardPort = 7601 + servers.length
      const clusterNodes = new Map(servers.map((server) => [server.node_id, server.address]))
      if (fieldValue.trim()) clusterNodes.set(fieldValue.trim(), `127.0.0.1:${cachePort}`)
      setServerForm((form) => ({
        ...form,
        node_id: fieldValue,
        address: `127.0.0.1:${cachePort}`,
        dashboard_address: `127.0.0.1:${dashboardPort}`,
        aof_path: `${fieldValue.trim() || 'node'}.aof`,
        nodes: [...clusterNodes].map(([id, address]) => `${id}=${address}`).join(','),
      }))
      return
    }
    setServerForm((form) => ({ ...form, [name]: fieldValue }))
  }

  async function startServer(event) {
    event.preventDefault()
    setServerLoading(true)
    try {
      const reusedAddress = servers.find((server) => server.address === serverForm.address.trim())
      if (reusedAddress) throw new Error(`Cache address ${serverForm.address} is already used by ${reusedAddress.node_id}. Change the node ID or choose a free cache address.`)
      const reusedDashboard = servers.find((server) => server.dashboard_address === serverForm.dashboard_address.trim())
      if (reusedDashboard) throw new Error(`Dashboard address ${serverForm.dashboard_address} is already used by ${reusedDashboard.node_id}. Choose a free dashboard address.`)
      const clusterNodes = new Map(serverForm.nodes.split(',').flatMap((entry) => {
        const [id, address] = entry.split('=')
        return id?.trim() && address?.trim() ? [[id.trim(), address.trim()]] : []
      }))
      servers.forEach((server) => {
        if (!clusterNodes.has(server.node_id)) clusterNodes.set(server.node_id, server.address)
      })
      clusterNodes.set(serverForm.node_id.trim(), serverForm.address.trim())
      const topologyNodes = [...clusterNodes].map(([id, address]) => `${id}=${address}`).join(',')
      const response = await fetch(`${apiBase.replace(/\/$/, '')}/api/servers/start`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          ...serverForm,
          nodes: topologyNodes,
          replication_factor: Number(serverForm.replication_factor),
          capacity: Number(serverForm.capacity),
          heartbeat_interval_ms: Number(serverForm.heartbeat_interval_ms),
        }),
      })
      const data = await response.json()
      if (!response.ok) throw new Error(data.error || `HTTP ${response.status}`)
      setResult(`Started ${data.server.node_id} (PID ${data.server.pid})`)
      fetchServers()
      window.setTimeout(fetchOverview, 1000)
    } catch (error) {
      setResult(`Server start failed: ${error.message}`)
    } finally {
      setServerLoading(false)
    }
  }

  async function stopServer(nodeId) {
    try {
      const response = await fetch(`${apiBase.replace(/\/$/, '')}/api/servers/stop`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ node_id: nodeId }),
      })
      const data = await response.json()
      if (!response.ok) throw new Error(data.error || `HTTP ${response.status}`)
      setResult(`Stopped ${data.server.node_id}`)
      fetchServers()
      fetchOverview()
    } catch (error) {
      setResult(`Server stop failed: ${error.message}`)
    }
  }

  return (
    <div className="app-shell">
      <aside className="sidebar">
        <div className="brand"><span className="brand-mark">CX</span><span>CacheX</span></div>
        <div className="eyebrow">CONTROL ROOM</div>
        <nav>
          <button className={activeView === 'overview' ? 'nav-item active' : 'nav-item'} onClick={() => setActiveView('overview')}><span>⌂</span> Overview</button>
          <button className={activeView === 'explorer' ? 'nav-item active' : 'nav-item'} onClick={() => setActiveView('explorer')}><span>⌕</span> Key explorer</button>
          <button className={activeView === 'nodes' ? 'nav-item active' : 'nav-item'} onClick={() => setActiveView('nodes')}><span>◈</span> Cluster nodes</button>
          <button className={activeView === 'servers' ? 'nav-item active' : 'nav-item'} onClick={() => setActiveView('servers')}><span>＋</span> Server manager</button>
        </nav>
        <div className="sidebar-footer"><span className={connected ? 'status-dot live' : 'status-dot'}></span><span>{connected ? 'Live connection' : 'Disconnected'}</span></div>
      </aside>

      <main className="main-content">
        <header className="topbar">
          <div><p className="kicker">DISTRIBUTED CACHE / PHASE 5</p><h1>{activeView === 'overview' ? 'System overview' : activeView === 'explorer' ? 'Key explorer' : activeView === 'nodes' ? 'Cluster nodes' : 'Server manager'}</h1></div>
          <div className="topbar-actions"><span className="last-sync">{lastUpdated ? `Updated ${lastUpdated.toLocaleTimeString()}` : 'Waiting for sync'}</span><button className="icon-button" onClick={fetchOverview} aria-label="Refresh dashboard">↻</button></div>
        </header>

        {activeView === 'overview' && <>
          <section className="hero-panel"><div><p className="kicker accent">REPLICATION MONITOR</p><h2>Keep every byte<br /><em>within reach.</em></h2><p className="hero-copy">A clear view of CacheX health, capacity, and node coordination.</p></div><div className="pulse-visual"><div className="pulse-ring ring-one"></div><div className="pulse-ring ring-two"></div><div className="pulse-core"><span>{overview.replication_factor}×</span><small>copies</small></div></div></section>
          <section className="metric-grid">{metrics.map((metric) => <article className="metric-card" key={metric.label}><div className={`metric-icon ${metric.tone}`}></div><p>{metric.label}</p><strong>{metric.value}</strong><span>{metric.note}</span></article>)}</section>
          <section className="chart-grid"><ChartCard title="Throughput (req/sec)" color="#70a9ff" values={metricHistory.map((sample) => sample.requests_per_sec)} suffix=" req/s" /><ChartCard title="Cache hit ratio" color="#54d2ba" values={metricHistory.map((sample) => sample.hit_rate)} suffix="%" max={100} /><ChartCard title="GET latency (P50 / P95 / P99)" color="#ff8c70" values={metricHistory.map((sample) => sample.latency_us.p99)} suffix=" μs" /></section>
          <NodeMetricsTable nodes={overview.nodes} localNode={overview.node} telemetry={telemetry} clusterMetrics={clusterMetrics} />
          <section className="panel activity-panel overview-activity"><div className="panel-heading"><div><p className="kicker">RECENT ACTIVITY</p><h3>Command trail</h3></div><span className="count-badge">{history.length}</span></div>{history.length === 0 ? <div className="empty-state"><span>✦</span><p>Your command history will appear here.</p></div> : <div className="activity-list">{history.map((item, index) => <div className="activity-row" key={`${item.time.toISOString()}-${index}`}><span className={`activity-method ${item.operation.toLowerCase()}`}>{item.operation}</span><span className="activity-key">{item.key}</span><span className="activity-result">{item.result}</span></div>)}</div>}</section>
        </>}

        {activeView === 'explorer' && <section className="panel full-panel"><div className="panel-heading"><div><p className="kicker">KEY EXPLORER</p><h3>Run a cache operation</h3></div></div><p className="section-copy">Use the operation console to read, write, and delete values through the dashboard HTTP bridge.</p><form className="explorer-form" onSubmit={runOperation}><div className="segmented">{['GET', 'SET', 'DELETE'].map((item) => <button type="button" className={operation === item ? 'selected' : ''} onClick={() => setOperation(item)} key={item}>{item}</button>)}</div><label>Key<input value={key} onChange={(event) => setKey(event.target.value)} placeholder="session:42" /></label>{operation === 'SET' && <><label>Value<input value={value} onChange={(event) => setValue(event.target.value)} placeholder="value" /></label><label>TTL in seconds<input type="number" min="1" value={ttl} onChange={(event) => setTtl(event.target.value)} placeholder="optional" /></label></>}<button className="primary-button">Run operation</button>{result && <div className="result-box">{result}</div>}</form></section>}

        {activeView === 'nodes' && <NodeTable nodes={overview.nodes} localNode={overview.node} />}

        {activeView === 'servers' && <section className="panel full-panel"><div className="panel-heading"><div><p className="kicker">LOCAL SUPERVISOR</p><h3>Start a CacheX server</h3></div><span className="live-pill"><span className="status-dot live"></span>{servers.length} managed</span></div><p className="section-copy">Connect to a standalone CacheX supervisor to start your first server, or use a running server dashboard API to manage additional nodes.</p><form className="server-form" onSubmit={startServer}><div className="server-form-grid"><label>Node ID<input name="node_id" value={serverForm.node_id} onChange={updateServerField} placeholder="node-b" /></label><label>Cache address (client TCP)<input name="address" value={serverForm.address} onChange={updateServerField} placeholder="127.0.0.1:7002" /></label><label>Dashboard address (HTTP API)<input name="dashboard_address" value={serverForm.dashboard_address} onChange={updateServerField} placeholder="127.0.0.1:7602" /></label><label>AOF path<input name="aof_path" value={serverForm.aof_path} onChange={updateServerField} placeholder="node-b.aof" /></label><label className="server-form-wide">Cluster nodes<input name="nodes" value={serverForm.nodes} onChange={updateServerField} placeholder="node-a=127.0.0.1:7001,node-b=127.0.0.1:7002" /></label><label>Partitioner<select name="partitioner" value={serverForm.partitioner} onChange={updateServerField}><option value="consistent">Consistent hashing</option><option value="modulo">Modulo</option></select></label><label>Replication factor<input name="replication_factor" type="number" min="1" max="2" value={serverForm.replication_factor} onChange={updateServerField} /></label><label>Capacity<input name="capacity" type="number" min="1" value={serverForm.capacity} onChange={updateServerField} /></label><label>Heartbeat interval (ms)<input name="heartbeat_interval_ms" type="number" min="100" value={serverForm.heartbeat_interval_ms} onChange={updateServerField} /></label></div><p className="section-copy">Factor 1 stores one copy, so GET fails if the key owner is down even when another node is running. Factor 2 needs two nodes in the topology. Replication applies to new writes; it does not backfill keys already stored in an AOF.</p><button className="primary-button" disabled={serverLoading}>{serverLoading ? 'Starting…' : `Start ${serverForm.node_id || 'server'}`}</button>{result && activeView === 'servers' && <div className={result.includes('failed') ? 'result-box error' : 'result-box'}>{result}</div>}</form><div className="managed-server-list"><div className="panel-heading"><div><p className="kicker">CHILD PROCESSES</p><h3>Managed servers</h3></div></div>{servers.length === 0 ? <div className="empty-state"><span>＋</span><p>No child servers are managed by this dashboard yet.</p></div> : servers.map((server) => <div className="managed-server-row" key={server.node_id}><div><strong>{server.node_id}</strong><span className="mono">Cache {server.address} · API {server.dashboard_address} · RF {server.replication_factor} · topology {server.nodes}</span></div><span className="node-status healthy"><span className="status-dot live"></span>{server.status} · PID {server.pid}</span><button className="danger-button" type="button" onClick={() => stopServer(server.node_id)}>Stop</button></div>)}</div></section>}

        <section className="endpoint-bar"><div><span className="endpoint-label">DASHBOARD API</span><span className="endpoint-hint">{connected ? `Connected to ${connectedEndpoint}` : 'Connect this view to any CacheX node'}</span></div><form onSubmit={saveEndpoint}><input value={apiBase} onChange={updateEndpoint} aria-label="Dashboard API endpoint" /><button type="submit" disabled={connected && connectedEndpoint === apiBase.replace(/\/$/, '')}>{connected && connectedEndpoint === apiBase.replace(/\/$/, '') ? 'Connected' : 'Connect'}</button></form></section>
      </main>
    </div>
  )
}

function ChartCard({ title, color, values, suffix, max }) {
  const width = 280
  const height = 112
  const chartValues = values.length ? values : [0]
  const ceiling = max || Math.max(...chartValues, 1)
  const points = chartValues.map((value, index) => {
    const x = chartValues.length === 1 ? width / 2 : (index / (chartValues.length - 1)) * width
    const y = height - Math.min(value / ceiling, 1) * (height - 10) - 5
    return `${x},${y}`
  }).join(' ')
  const latest = chartValues[chartValues.length - 1]
  return <section className="panel chart-card"><div className="chart-title"><span>{title}</span><strong>{latest.toFixed(latest < 10 ? 1 : 0)}{suffix}</strong></div><svg className="sparkline" viewBox={`0 0 ${width} ${height}`} role="img" aria-label={`${title} chart`}><line x1="0" y1="25" x2={width} y2="25" /><line x1="0" y1="60" x2={width} y2="60" /><line x1="0" y1="95" x2={width} y2="95" /><polyline points={points} fill="none" stroke={color} strokeWidth="2" /></svg><div className="chart-axis"><span>−60s</span><span>now</span></div></section>
}

function NodeMetricsTable({ nodes, localNode, telemetry, clusterMetrics }) {
  return <section className="panel node-metrics-panel"><div className="panel-heading"><div><p className="kicker">NODES</p><h3>Live cluster</h3></div><span className="live-pill"><span className="status-dot live"></span>{nodes.length} configured</span></div><div className="metrics-table"><div className="metrics-table-head"><span>Node</span><span>Status</span><span>Memory</span><span>Req/s</span><span>Hit rate</span><span>Keys</span><span>Evictions</span><span>Uptime</span></div>{nodes.map((node) => { const local = node.id === localNode.id; const row = clusterMetrics.find((item) => item.id === node.id); const nodeMetrics = local ? telemetry : row?.metrics; return <div className="metrics-table-row" key={node.id}><span className="mono">{node.address}</span><span className={`node-status ${node.status}`}><span className={`status-dot ${node.status === 'healthy' ? 'live' : ''}`}></span>{node.status}</span><span>{nodeMetrics ? formatBytes(nodeMetrics.memory_bytes) : '—'}</span><span>{nodeMetrics ? Number(nodeMetrics.requests_per_sec).toFixed(1) : '—'}</span><span>{nodeMetrics ? `${Number(nodeMetrics.hit_rate).toFixed(1)}%` : '—'}</span><span>{nodeMetrics ? Number(nodeMetrics.keys).toLocaleString() : '—'}</span><span>{nodeMetrics ? Number(nodeMetrics.evictions).toLocaleString() : '—'}</span><span>{nodeMetrics ? formatUptime(nodeMetrics.uptime_secs) : '—'}</span></div>})}</div></section>
}

function NodeTable({ nodes }) {
  return <section className="panel full-panel"><div className="panel-heading"><div><p className="kicker">TOPOLOGY</p><h3>Cluster nodes</h3></div><span className="live-pill"><span className="status-dot live"></span>{nodes.length} configured</span></div><div className="node-table"><div className="node-table-head"><span>Node</span><span>Address</span><span>Role</span><span>Status</span></div>{nodes.map((node) => <div className="node-row" key={node.id}><span className="node-name"><span className="node-avatar">{node.id.slice(-1).toUpperCase()}</span>{node.id}{node.local && <small> local</small>}</span><span className="mono">{node.address}</span><span>{node.local ? 'Serving API' : 'Replica candidate'}</span><span className={`node-status ${node.status}`}><span className={`status-dot ${node.status === 'healthy' ? 'live' : ''}`}></span>{node.status}{node.failure_count ? ` · ${node.failure_count} failures` : ''}</span></div>)}</div></section>
}

createRoot(document.getElementById('root')).render(<App />)
