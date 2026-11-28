import React, { useCallback, useEffect, useMemo, useState } from 'react'
import { createRoot } from 'react-dom/client'
import { ResearchLab } from './research-lab'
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
  server_count: '1',
  node_id: 'node-1',
  address: '127.0.0.1:7000',
  dashboard_address: '127.0.0.1:8000',
  aof_path: 'node-1.aof',
  data_dir: 'cachex-cluster',
  nodes: '',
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
  const [pollingPaused, setPollingPaused] = useState(false)
  const startingCluster = Number(serverForm.server_count) > 1
  const viewTitles = {
    overview: 'System overview',
    explorer: 'Key explorer',
    nodes: 'Cluster nodes',
    servers: 'Server manager',
    workloads: 'Cluster control & load',
    experiments: 'Experiments',
    results: 'Research results',
  }

  const fetchOverview = useCallback(async () => {
    setLoading(true)
    try {
      const managerBase = apiBase.replace(/\/$/, '')
      let managed = []
      try {
        const managedResponse = await fetch(`${managerBase}/api/servers`, { signal: AbortSignal.timeout(2000) })
        if (managedResponse.ok) managed = (await managedResponse.json()).servers || []
      } catch { /* A directly connected cache node can still provide its own overview. */ }
      setServers(managed)

      const candidates = [...new Set([
        ...managed.map((server) => `http://${server.dashboard_address}`),
        managerBase,
      ])]
      for (const endpoint of candidates) {
        try {
          const response = await fetch(`${endpoint}/api/overview`, { signal: AbortSignal.timeout(2000) })
          if (!response.ok) continue
          const next = await response.json()
          const managerOnly = next.node?.id === 'dashboard-manager'
          setOverview(managerOnly ? initialOverview : next)
          setDataApiBase(managerOnly ? null : endpoint)
          setConnected(true)
          setConnectedEndpoint(managerBase)
          setLastUpdated(new Date())
          return
        } catch { /* Try the next active node. */ }
      }
      throw new Error('No active CacheX node is reachable')
    } catch (error) {
      setConnected(false)
      setConnectedEndpoint(null)
      setDataApiBase(null)
    } finally {
      setLoading(false)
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
  }, [dataApiBase])

  const fetchClusterMetrics = useCallback(async () => {
    if (!dataApiBase) return
    try {
      const response = await fetch(`${dataApiBase.replace(/\/$/, '')}/api/cluster-metrics`)
      if (!response.ok) throw new Error(`HTTP ${response.status}`)
      const { nodes = [] } = await response.json()
      const endpoints = new Map(servers.map((server) => [server.node_id, server.dashboard_address]))
      const rows = await Promise.all(nodes.map(async (node) => {
        const endpoint = endpoints.get(node.id)
        if (node.metrics || !endpoint) return node
        try {
          const remote = await fetch(`http://${endpoint}/api/metrics`, { signal: AbortSignal.timeout(1000) })
          if (remote.ok) {
            const metrics = await remote.json()
            if (metrics.node?.id === node.id) return { ...node, metrics }
          }
        } catch { /* Keep the node visible while its metrics are unavailable. */ }
        return node
      }))
      setClusterMetrics(rows)
    } catch {
      setClusterMetrics([])
    }
  }, [dataApiBase, servers])

  useEffect(() => {
    if (pollingPaused) return undefined
    fetchOverview()
    const timer = setInterval(fetchOverview, 5000)
    return () => clearInterval(timer)
  }, [fetchOverview, pollingPaused])

  useEffect(() => {
    if (pollingPaused) return undefined
    fetchMetrics()
    const metricsTimer = setInterval(fetchMetrics, 1000)
    return () => clearInterval(metricsTimer)
  }, [fetchMetrics, pollingPaused])

  useEffect(() => {
    if (pollingPaused) return undefined
    fetchClusterMetrics()
    const clusterMetricsTimer = setInterval(fetchClusterMetrics, 5000)
    return () => clearInterval(clusterMetricsTimer)
  }, [fetchClusterMetrics, pollingPaused])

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
      setServerForm((form) => ({
        ...form,
        node_id: fieldValue,
        address: overview.nodes.find((node) => node.id === fieldValue.trim())?.address || form.address,
        aof_path: `${fieldValue.trim() || 'node'}.aof`,
        nodes: overview.nodes.length ? overview.nodes.map(({ id, address }) => `${id}=${address}`).join(',') : form.nodes,
        partitioner: overview.nodes.length ? overview.partitioner : form.partitioner,
        replication_factor: overview.nodes.length ? String(overview.replication_factor) : form.replication_factor,
      }))
      return
    }
    setServerForm((form) => ({ ...form, [name]: fieldValue }))
  }

  async function startServer(event) {
    event.preventDefault()
    setServerLoading(true)
    try {
      const { address, dashboard_address, partitioner, replication_factor, capacity, heartbeat_interval_ms } = serverForm
      const payload = {
        address: address.trim(),
        dashboard_address: dashboard_address.trim(),
        partitioner,
        replication_factor: Number(replication_factor),
        capacity: Number(capacity),
        heartbeat_interval_ms: Number(heartbeat_interval_ms),
      }
      if (startingCluster) {
        payload.server_count = Number(serverForm.server_count)
        payload.data_dir = serverForm.data_dir.trim()
      } else {
        payload.node_id = serverForm.node_id.trim()
        payload.aof_path = serverForm.aof_path.trim()
        payload.nodes = serverForm.nodes.trim() || `${payload.node_id}=${payload.address}`
      }
      const action = startingCluster ? 'start-cluster' : 'start'
      const response = await fetch(`${apiBase.replace(/\/$/, '')}/api/servers/${action}`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(payload),
      })
      const data = await response.json()
      if (!response.ok) throw new Error(data.error || `HTTP ${response.status}`)
      setResult(startingCluster ? `${data.servers.length} cache servers running` : `Started ${data.server.node_id} (PID ${data.server.pid})`)
      fetchOverview()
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
          <button className={activeView === 'workloads' ? 'nav-item active' : 'nav-item'} onClick={() => setActiveView('workloads')}><span>⌁</span> Workloads</button>
          <button className={activeView === 'experiments' ? 'nav-item active' : 'nav-item'} onClick={() => setActiveView('experiments')}><span>◇</span> Experiments</button>
          <button className={activeView === 'results' ? 'nav-item active' : 'nav-item'} onClick={() => setActiveView('results')}><span>▥</span> Results</button>
        </nav>
        <div className="sidebar-footer"><span className={connected ? 'status-dot live' : 'status-dot'}></span><span>{connected ? 'Live connection' : 'Disconnected'}</span></div>
      </aside>

      <main className="main-content">
        <header className="topbar">
          <div><p className="kicker">DISTRIBUTED CACHE / PHASE 5</p><h1>{viewTitles[activeView]}</h1></div>
          <div className="topbar-actions"><span className="last-sync">{pollingPaused ? 'Live polling paused' : lastUpdated ? `Updated ${lastUpdated.toLocaleTimeString()}` : 'Waiting for sync'}</span><button className="pause-button" onClick={() => setPollingPaused((paused) => !paused)}>{pollingPaused ? 'Resume' : 'Pause'}</button><button className="icon-button" onClick={fetchOverview} aria-label="Refresh dashboard">↻</button></div>
        </header>

        {activeView === 'overview' && <>
          <section className="hero-panel"><div><p className="kicker accent">REPLICATION MONITOR</p><h2>Keep every byte<br /><em>within reach.</em></h2><p className="hero-copy">A clear view of CacheX health, capacity, and node coordination.</p></div><div className="pulse-visual"><div className="pulse-ring ring-one"></div><div className="pulse-ring ring-two"></div><div className="pulse-core"><span>{overview.replication_factor}×</span><small>copies</small></div></div></section>
          <section className="metric-grid">{metrics.map((metric) => <article className="metric-card" key={metric.label}><div className={`metric-icon ${metric.tone}`}></div><p>{metric.label}</p><strong>{metric.value}</strong><span>{metric.note}</span></article>)}</section>
          <section className="chart-grid"><ChartCard title="Throughput (req/sec)" color="#70a9ff" values={metricHistory.map((sample) => sample.requests_per_sec)} suffix=" req/s" /><ChartCard title="Cache hit ratio" color="#54d2ba" values={metricHistory.map((sample) => sample.hit_rate)} suffix="%" max={100} /><LatencyChartCard samples={metricHistory} /></section>
          <ClusterRing nodes={overview.nodes} replicationFactor={overview.replication_factor} />
          <NodeMetricsTable nodes={overview.nodes} localNode={overview.node} telemetry={telemetry} clusterMetrics={clusterMetrics} />
          <section className="panel activity-panel overview-activity"><div className="panel-heading"><div><p className="kicker">RECENT ACTIVITY</p><h3>Command trail</h3></div><span className="count-badge">{history.length}</span></div>{history.length === 0 ? <div className="empty-state"><span>✦</span><p>Your command history will appear here.</p></div> : <div className="activity-list">{history.map((item, index) => <div className="activity-row" key={`${item.time.toISOString()}-${index}`}><span className={`activity-method ${item.operation.toLowerCase()}`}>{item.operation}</span><span className="activity-key">{item.key}</span><span className="activity-result">{item.result}</span></div>)}</div>}</section>
        </>}

        {activeView === 'explorer' && <section className="panel full-panel"><div className="panel-heading"><div><p className="kicker">KEY EXPLORER</p><h3>Run a cache operation</h3></div></div><p className="section-copy">Use the operation console to read, write, and delete values through the dashboard HTTP bridge.</p><form className="explorer-form" onSubmit={runOperation}><div className="segmented">{['GET', 'SET', 'DELETE'].map((item) => <button type="button" className={operation === item ? 'selected' : ''} onClick={() => setOperation(item)} key={item}>{item}</button>)}</div><label>Key<input value={key} onChange={(event) => setKey(event.target.value)} placeholder="session:42" /></label>{operation === 'SET' && <><label>Value<input value={value} onChange={(event) => setValue(event.target.value)} placeholder="value" /></label><label>TTL in seconds<input type="number" min="1" value={ttl} onChange={(event) => setTtl(event.target.value)} placeholder="optional" /></label></>}<button className="primary-button">Run operation</button>{result && <div className="result-box">{result}</div>}</form></section>}

        {activeView === 'nodes' && <NodeTable nodes={overview.nodes} localNode={overview.node} />}

        {activeView === 'servers' && <section className="panel full-panel">
          <div className="panel-heading"><h3>Launch cache servers</h3><span className="live-pill">{servers.length} running</span></div>
          <form className="server-form" onSubmit={startServer}>
            <div className="server-form-grid">
              <label>Server count<input name="server_count" type="number" min="1" value={serverForm.server_count} onChange={updateServerField} required /></label>
              {!startingCluster && <label>Node ID<input name="node_id" value={serverForm.node_id} onChange={updateServerField} required /></label>}
              <label>{startingCluster ? 'First cache address' : 'Cache address (TCP)'}<input name="address" value={serverForm.address} onChange={updateServerField} required /></label>
              <label>{startingCluster ? 'First dashboard address' : 'Dashboard address (HTTP)'}<input name="dashboard_address" value={serverForm.dashboard_address} onChange={updateServerField} required /></label>
              {startingCluster ? (
                <label className="server-form-wide">Data directory<input name="data_dir" value={serverForm.data_dir} onChange={updateServerField} required /></label>
              ) : (<>
                <label>AOF path<input name="aof_path" value={serverForm.aof_path} onChange={updateServerField} required /></label>
                <label className="server-form-wide">Cluster nodes<input name="nodes" value={serverForm.nodes} onChange={updateServerField} placeholder="Optional for a standalone server" /></label>
              </>)}
              <label>Partitioner<select name="partitioner" value={serverForm.partitioner} onChange={updateServerField}><option value="consistent">Consistent hashing</option><option value="modulo">Modulo</option></select></label>
              <label>Copies per key<input name="replication_factor" type="number" min="1" max={startingCluster ? serverForm.server_count : serverForm.nodes.trim().split(',').length} value={serverForm.replication_factor} onChange={updateServerField} required /></label>
              <label>Capacity per server<input name="capacity" type="number" min="1" value={serverForm.capacity} onChange={updateServerField} required /></label>
              <label>Heartbeat interval (ms)<input name="heartbeat_interval_ms" type="number" min="100" value={serverForm.heartbeat_interval_ms} onChange={updateServerField} required /></label>
            </div>
            <p className="section-copy">{startingCluster
              ? 'Use the standalone supervisor to launch the cluster. Each server uses the next cache and dashboard port. Use the same settings to restart stopped servers.'
              : 'To start a member of an existing cluster, enter its address and the same ordered node list, partitioner, and copy count as the other members.'}</p>
            <button className="primary-button" disabled={serverLoading}>{serverLoading ? 'Starting…' : startingCluster ? 'Start cluster' : 'Start server'}</button>
            {result && <div className={result.includes('failed') ? 'result-box error' : 'result-box'}>{result}</div>}
          </form>
          <div className="managed-server-list">
            <div className="panel-heading"><h3>Managed servers</h3></div>
            {servers.length === 0 ? <div className="empty-state"><p>No child servers are running.</p></div> : servers.map((server) => (
              <div className="managed-server-row" key={server.node_id}>
                <div><strong>{server.node_id}</strong><span className="mono">Cache {server.address} · API {server.dashboard_address} · {server.replication_factor} copies</span></div>
                <span className="node-status healthy"><span className="status-dot live" />{server.status} · PID {server.pid}</span>
                <button className="danger-button" type="button" onClick={() => stopServer(server.node_id)}>Stop</button>
              </div>
            ))}
          </div>
        </section>}

        <ResearchLab activeView={activeView} apiBase={apiBase} dataApiBase={dataApiBase} servers={servers} overview={overview} onRefresh={fetchOverview} />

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

function linePoints(values, width, height, ceiling) {
  const chartValues = values.length ? values : [0]
  return chartValues.map((value, index) => {
    const x = chartValues.length === 1 ? width / 2 : (index / (chartValues.length - 1)) * width
    const y = height - Math.min(value / ceiling, 1) * (height - 10) - 5
    return `${x},${y}`
  }).join(' ')
}

function LatencyChartCard({ samples }) {
  const width = 280
  const height = 112
  const p50 = samples.map((sample) => sample.latency_us.p50)
  const p95 = samples.map((sample) => sample.latency_us.p95)
  const p99 = samples.map((sample) => sample.latency_us.p99)
  const ceiling = Math.max(...p99, 1)
  const latest = p99[p99.length - 1] || 0
  return <section className="panel chart-card"><div className="chart-title"><span>GET latency</span><strong>{latest.toFixed(0)} μs p99</strong></div><svg className="sparkline latency-sparkline" viewBox={`0 0 ${width} ${height}`} role="img" aria-label="GET latency p50 p95 and p99 chart"><line x1="0" y1="25" x2={width} y2="25" /><line x1="0" y1="60" x2={width} y2="60" /><line x1="0" y1="95" x2={width} y2="95" /><polyline points={linePoints(p50, width, height, ceiling)} fill="none" stroke="#94a3b8" strokeWidth="1.25" /><polyline points={linePoints(p95, width, height, ceiling)} fill="none" stroke="#f4c267" strokeWidth="1.5" /><polyline points={linePoints(p99, width, height, ceiling)} fill="none" stroke="#ff8c70" strokeWidth="2" /></svg><div className="chart-legend"><span className="p50">p50</span><span className="p95">p95</span><span className="p99">p99</span><span className="legend-time">−60s → now</span></div></section>
}

function ClusterRing({ nodes, replicationFactor }) {
  return <section className="panel cluster-ring-panel"><div className="panel-heading"><div><p className="kicker">HASH RING</p><h3>Placement map</h3></div><span className="live-pill">{replicationFactor} copies per key</span></div><div className="cluster-ring">{nodes.length === 0 ? <div className="empty-state"><p>Start a cluster to populate the ring.</p></div> : nodes.map((node) => <div className={`ring-node ${node.status}`} key={node.id}><span className="node-avatar">{node.id.slice(-1).toUpperCase()}</span><strong>{node.id}</strong><small>{node.address}</small><em>{node.status}</em></div>)}</div></section>
}

function NodeMetricsTable({ nodes, localNode, telemetry, clusterMetrics }) {
  return <section className="panel node-metrics-panel"><div className="panel-heading"><div><p className="kicker">NODES</p><h3>Live cluster</h3></div><span className="live-pill"><span className="status-dot live"></span>{nodes.length} configured</span></div><div className="metrics-table"><div className="metrics-table-head"><span>Node</span><span>Status</span><span>Memory</span><span>Req/s</span><span>Hit rate</span><span>Keys</span><span>Evictions</span><span>Uptime</span></div>{nodes.map((node) => { const local = node.id === localNode.id; const row = clusterMetrics.find((item) => item.id === node.id); const nodeMetrics = local ? telemetry : row?.metrics; return <div className="metrics-table-row" key={node.id}><span className="mono">{node.address}</span><span className={`node-status ${node.status}`}><span className={`status-dot ${node.status === 'healthy' ? 'live' : ''}`}></span>{node.status}</span><span>{nodeMetrics ? formatBytes(nodeMetrics.memory_bytes) : '—'}</span><span>{nodeMetrics ? Number(nodeMetrics.requests_per_sec).toFixed(1) : '—'}</span><span>{nodeMetrics ? `${Number(nodeMetrics.hit_rate).toFixed(1)}%` : '—'}</span><span>{nodeMetrics ? Number(nodeMetrics.keys).toLocaleString() : '—'}</span><span>{nodeMetrics ? Number(nodeMetrics.evictions).toLocaleString() : '—'}</span><span>{nodeMetrics ? formatUptime(nodeMetrics.uptime_secs) : '—'}</span></div>})}</div></section>
}

function NodeTable({ nodes }) {
  return <section className="panel full-panel"><div className="panel-heading"><div><p className="kicker">TOPOLOGY</p><h3>Cluster nodes</h3></div><span className="live-pill"><span className="status-dot live"></span>{nodes.length} configured</span></div><div className="node-table"><div className="node-table-head"><span>Node</span><span>Address</span><span>Role</span><span>Status</span></div>{nodes.map((node) => <div className="node-row" key={node.id}><span className="node-name"><span className="node-avatar">{node.id.slice(-1).toUpperCase()}</span>{node.id}{node.local && <small> local</small>}</span><span className="mono">{node.address}</span><span>{node.local ? 'Serving API' : 'Replica candidate'}</span><span className={`node-status ${node.status}`}><span className={`status-dot ${node.status === 'healthy' ? 'live' : ''}`}></span>{node.status}{node.failure_count ? ` · ${node.failure_count} failures` : ''}</span></div>)}</div></section>
}

createRoot(document.getElementById('root')).render(<App />)
