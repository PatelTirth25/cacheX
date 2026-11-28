import React, { useEffect, useMemo, useRef, useState } from 'react'

const DEFAULT_LOAD = {
  clients: 8,
  operations: 5000,
  getRatio: 90,
  keys: 500,
  valueSize: 128,
  ttl: 0,
  warm: true,
}

const sleep = (milliseconds) => new Promise((resolve) => setTimeout(resolve, milliseconds))
const percentile = (values, percent) => values.length ? values[Math.min(values.length - 1, Math.floor((values.length - 1) * percent / 100))] : 0

async function jsonRequest(base, path, init) {
  const response = await fetch(`${base.replace(/\/$/, '')}${path}`, {
    ...init,
    headers: { 'Content-Type': 'application/json', ...(init?.headers || {}) },
    signal: init?.signal || AbortSignal.timeout(15000),
  })
  const body = await response.json().catch(() => ({}))
  if (!response.ok) throw new Error(body.error || `HTTP ${response.status}`)
  return body
}

const postJson = (base, path, payload) => jsonRequest(base, path, { method: 'POST', body: JSON.stringify(payload) })

function dataDirectory(path) {
  if (!path) return 'cachex-cluster'
  const parts = path.split(/[\\/]/)
  parts.pop()
  return parts.join('\\') || 'cachex-cluster'
}

function launchPlan(servers, overview, changes = {}) {
  const first = servers[0] || {}
  const configuredCount = Math.max(servers.length, overview.nodes?.length || 0, 1)
  return {
    server_count: changes.serverCount || configuredCount,
    address: first.address || overview.nodes?.[0]?.address || '127.0.0.1:7000',
    dashboard_address: first.dashboard_address || '127.0.0.1:8000',
    data_dir: dataDirectory(first.aof_path || overview.aof_path),
    partitioner: first.partitioner || overview.partitioner || 'consistent',
    replication_factor: changes.replicationFactor || first.replication_factor || overview.replication_factor || 1,
    capacity: first.capacity || overview.capacity || 10000,
    heartbeat_interval_ms: first.heartbeat_interval_ms || 1000,
  }
}

function stableHash(value) {
  let hash = 0xcbf29ce484222325n
  for (const byte of new TextEncoder().encode(value)) {
    hash ^= BigInt(byte)
    hash = BigInt.asUintN(64, hash * 0x100000001b3n)
  }
  return hash
}

function buildRing(nodes, virtualNodes) {
  const ring = []
  for (const node of nodes) {
    for (let replica = 0; replica < virtualNodes; replica += 1) {
      ring.push([stableHash(`${node}#${replica}`), node])
    }
  }
  ring.sort((left, right) => left[0] < right[0] ? -1 : left[0] > right[0] ? 1 : 0)
  return ring
}

function consistentOwner(key, ring) {
  const keyHash = stableHash(key)
  let low = 0
  let high = ring.length
  while (low < high) {
    const middle = Math.floor((low + high) / 2)
    if (ring[middle][0] < keyHash) low = middle + 1
    else high = middle
  }
  return ring[low === ring.length ? 0 : low][1]
}

function hashingExperiment(keys, virtualNodes) {
  const before = ['node-1', 'node-2', 'node-3']
  const after = [...before, 'node-4']
  const beforeRing = buildRing(before, virtualNodes)
  const afterRing = buildRing(after, virtualNodes)
  let moduloMoved = 0
  let consistentMoved = 0
  for (let index = 0; index < keys; index += 1) {
    const key = `experiment:${index}`
    const hash = stableHash(key)
    if (before[Number(hash % 3n)] !== after[Number(hash % 4n)]) moduloMoved += 1
    if (consistentOwner(key, beforeRing) !== consistentOwner(key, afterRing)) consistentMoved += 1
  }
  return {
    name: 'Hash redistribution',
    keys,
    virtual_nodes: virtualNodes,
    modulo_moved: moduloMoved,
    modulo_moved_pct: moduloMoved / keys * 100,
    consistent_moved: consistentMoved,
    consistent_moved_pct: consistentMoved / keys * 100,
    finding: `Consistent hashing moved ${((1 - consistentMoved / moduloMoved) * 100).toFixed(1)}% fewer keys than modulo routing.`,
  }
}

function responseIsHit(response) {
  return response?.response?.Value !== undefined && response.response.Value !== null
}

async function command(endpoint, payload) {
  return postJson(endpoint, '/api/command', payload)
}

async function clusterMetrics(endpoint) {
  const response = await jsonRequest(endpoint, '/api/cluster-metrics')
  const rows = response.nodes || []
  return rows.reduce((total, row) => {
    const metrics = row.metrics || {}
    total.keys += Number(metrics.keys || 0)
    total.memory += Number(metrics.memory_bytes || 0)
    total.evictions += Number(metrics.evictions || 0)
    return total
  }, { keys: 0, memory: 0, evictions: 0 })
}

function Report({ report }) {
  if (!report) return <div className="empty-state"><p>No completed result yet.</p></div>
  const entries = Object.entries(report).filter(([, value]) => ['string', 'number', 'boolean'].includes(typeof value))
  return <div className="research-report">
    <div className="report-grid">{entries.map(([key, value]) => <div className="report-cell" key={key}><span>{key.replaceAll('_', ' ')}</span><strong>{typeof value === 'number' ? Number(value.toFixed(2)).toLocaleString() : String(value)}</strong></div>)}</div>
    {report.finding && <div className="finding"><span>Finding</span>{report.finding}</div>}
    {Array.isArray(report.points) && <div className="result-table">{report.points.map((point, index) => <div className="result-table-row" key={index}>{Object.entries(point).map(([key, value]) => <span key={key}><small>{key.replaceAll('_', ' ')}</small><b>{typeof value === 'number' ? Number(value.toFixed(2)).toLocaleString() : String(value)}</b></span>)}</div>)}</div>}
  </div>
}

function Timeline({ events, clear }) {
  return <section className="panel timeline-panel"><div className="panel-heading"><div><p className="kicker">LIVE ACTIVITY</p><h3>Control timeline</h3></div><button className="secondary-button" onClick={clear} disabled={!events.length}>Clear</button></div>
    <div className="timeline-list">{events.length === 0 ? <div className="empty-state"><p>Cluster actions and experiments will appear here.</p></div> : events.map((event) => <div className={`timeline-row ${event.tone}`} key={event.id}><span className="timeline-mark" /><span>{event.label}</span><time>{event.time}</time></div>)}</div>
  </section>
}

export function ResearchLab({ activeView, apiBase, dataApiBase, servers, overview, onRefresh }) {
  const [events, setEvents] = useState([])
  const [latestResult, setLatestResult] = useState(null)
  const [reports, setReports] = useState([])
  const [busy, setBusy] = useState('')
  const [error, setError] = useState('')
  const [load, setLoad] = useState(DEFAULT_LOAD)
  const [progress, setProgress] = useState(0)
  const [clusterCount, setClusterCount] = useState(3)
  const [replicationFactor, setReplicationFactor] = useState(2)
  const previousServers = useRef([])

  const addEvent = (label, tone = 'info') => setEvents((items) => [...items, { id: `${Date.now()}-${Math.random()}`, label, tone, time: new Date().toLocaleTimeString() }].slice(-80))
  const remember = (result) => {
    setLatestResult(result)
    setReports((items) => [{ ...result, completed_at: new Date().toLocaleTimeString() }, ...items].slice(0, 12))
  }

  useEffect(() => {
    if (!servers.length) return
    setClusterCount(Math.max(servers.length, overview.nodes?.length || 0))
    setReplicationFactor(servers[0]?.replication_factor || overview.replication_factor || 1)
  }, [servers, overview.nodes?.length, overview.replication_factor])

  useEffect(() => {
    const previous = new Set(previousServers.current)
    const current = new Set(servers.map((server) => server.node_id))
    for (const node of current) if (!previous.has(node)) addEvent(`${node} is running`, 'ok')
    for (const node of previous) if (!current.has(node)) addEvent(`${node} stopped`, 'warn')
    previousServers.current = [...current]
  }, [servers])

  const plan = useMemo(() => launchPlan(servers, overview, { serverCount: clusterCount, replicationFactor }), [servers, overview, clusterCount, replicationFactor])

  async function liveServers() {
    return (await jsonRequest(apiBase, '/api/servers')).servers || []
  }

  async function liveEndpoint(excluded = '') {
    const running = await liveServers()
    const server = running.find((item) => item.node_id !== excluded)
    if (server) return `http://${server.dashboard_address}`
    if (dataApiBase && !excluded) return dataApiBase
    throw new Error('No active cache server is available')
  }

  async function stopNode(nodeId) {
    await postJson(apiBase, '/api/servers/stop', { node_id: nodeId })
    addEvent(`${nodeId} was stopped`, 'warn')
    await onRefresh()
  }

  async function stopAll() {
    const running = await liveServers()
    for (const server of running) await postJson(apiBase, '/api/servers/stop', { node_id: server.node_id })
    addEvent(`Stopped ${running.length} managed server${running.length === 1 ? '' : 's'}`, 'warn')
    await onRefresh()
  }

  async function startPlan(nextPlan = plan) {
    const response = await postJson(apiBase, '/api/servers/start-cluster', nextPlan)
    addEvent(`Cluster ready: ${response.servers.length} nodes, RF=${nextPlan.replication_factor}`, 'ok')
    await onRefresh()
    const first = response.servers[0]
    return first ? `http://${first.dashboard_address}` : liveEndpoint()
  }

  async function reconfigure(nextCount, nextFactor) {
    const nextPlan = launchPlan(servers, overview, { serverCount: nextCount, replicationFactor: nextFactor })
    await stopAll()
    return startPlan(nextPlan)
  }

  async function withAction(name, task) {
    setBusy(name)
    setError('')
    try {
      return await task()
    } catch (actionError) {
      const message = actionError instanceof Error ? actionError.message : String(actionError)
      setError(message)
      addEvent(`${name} failed: ${message}`, 'error')
      return null
    } finally {
      setBusy('')
    }
  }

  async function runWorkload(params = load, options = {}) {
    const endpoint = options.endpoint || await liveEndpoint()
    const prefix = options.prefix || `lab:${Date.now()}`
    const keyCount = Math.max(1, Number(params.keys))
    const operations = Math.max(1, Number(params.operations))
    const clients = Math.max(1, Number(params.clients))
    const getRatio = Math.max(0, Math.min(100, Number(params.getRatio)))
    const value = 'x'.repeat(Math.max(1, Math.min(65536, Number(params.valueSize))))
    const stats = { gets: 0, sets: 0, hits: 0, misses: 0, errors: 0 }
    const latencies = []
    let cursor = 0

    if (params.warm && !options.skipWarm) {
      const warmCount = Math.min(keyCount, 2000)
      for (let index = 0; index < warmCount; index += 1) {
        await command(endpoint, { operation: 'SET', key: `${prefix}:${index}`, value, ...(params.ttl ? { ttl_secs: Number(params.ttl) } : {}) })
      }
    }

    const started = performance.now()
    async function worker(workerIndex) {
      while (true) {
        const operationIndex = cursor++
        if (operationIndex >= operations) return
        const keyIndex = (operationIndex * 1103515245 + workerIndex * 12345) % keyCount
        const isGet = ((operationIndex * 2654435761) >>> 0) % 100 < getRatio
        const requestStarted = performance.now()
        try {
          if (isGet) {
            stats.gets += 1
            const response = await command(endpoint, { operation: 'GET', key: `${prefix}:${keyIndex}` })
            if (responseIsHit(response)) stats.hits += 1
            else stats.misses += 1
          } else {
            stats.sets += 1
            await command(endpoint, { operation: 'SET', key: `${prefix}:${keyIndex}`, value, ...(params.ttl ? { ttl_secs: Number(params.ttl) } : {}) })
          }
        } catch {
          stats.errors += 1
        }
        latencies.push((performance.now() - requestStarted) * 1000)
        if (operationIndex % Math.max(1, Math.floor(operations / 100)) === 0) setProgress(Math.min(99, operationIndex / operations * 100))
      }
    }
    await Promise.all(Array.from({ length: clients }, (_, index) => worker(index)))
    const elapsed = (performance.now() - started) / 1000
    latencies.sort((left, right) => left - right)
    setProgress(100)
    return {
      name: options.name || 'Browser workload',
      clients,
      operations,
      gets: stats.gets,
      sets: stats.sets,
      hits: stats.hits,
      misses: stats.misses,
      errors: stats.errors,
      hit_rate_pct: stats.gets ? stats.hits / stats.gets * 100 : 0,
      elapsed_secs: elapsed,
      ops_per_sec: operations / elapsed,
      p50_us: percentile(latencies, 50),
      p95_us: percentile(latencies, 95),
      p99_us: percentile(latencies, 99),
    }
  }

  async function workloadAction() {
    await withAction('workload', async () => {
      setProgress(0)
      addEvent(`Starting ${Number(load.operations).toLocaleString()} operations with ${load.clients} clients`, 'accent')
      const report = await runWorkload(load)
      remember({ ...report, finding: `${report.ops_per_sec.toFixed(0)} ops/s with ${report.p99_us.toFixed(0)} μs p99 browser-to-server latency.` })
      addEvent(`Workload completed at ${report.ops_per_sec.toFixed(0)} ops/s`, 'ok')
    })
  }

  async function hashAction() {
    await withAction('hashing experiment', async () => {
      const result = hashingExperiment(20000, 128)
      remember(result)
      addEvent('Hash redistribution experiment completed', 'ok')
    })
  }

  async function evictionAction() {
    await withAction('eviction experiment', async () => {
      const endpoint = await liveEndpoint()
      const before = await clusterMetrics(endpoint)
      const writes = Math.min(20000, Math.max(500, Number(overview.capacity || 500) * Math.max(1, overview.nodes?.length || 1) + 100))
      const report = await runWorkload({ ...load, operations: writes, clients: 12, getRatio: 0, keys: writes, warm: false }, { endpoint, prefix: `eviction:${Date.now()}`, skipWarm: true, name: 'Eviction pressure' })
      const after = await clusterMetrics(endpoint)
      remember({ name: 'LRU eviction', writes, evictions: after.evictions - before.evictions, resident_keys: after.keys, memory_bytes: after.memory, ops_per_sec: report.ops_per_sec, finding: after.evictions > before.evictions ? 'The write set exceeded configured entry capacity and LRU eviction activated.' : 'No eviction occurred. Lower server capacity or increase the write count to cross the configured limit.' })
      addEvent('Eviction experiment completed', 'ok')
    })
  }

  async function ttlAction() {
    await withAction('TTL experiment', async () => {
      const endpoint = await liveEndpoint()
      const prefix = `ttl:${Date.now()}`
      const keys = 100
      const ttlSeconds = 2
      for (let index = 0; index < keys; index += 1) await command(endpoint, { operation: 'SET', key: `${prefix}:${index}`, value: 'expires', ttl_secs: ttlSeconds })
      addEvent(`Waiting ${ttlSeconds}s for ${keys} TTL keys`, 'accent')
      await sleep(ttlSeconds * 1000 + 300)
      let remaining = 0
      for (let index = 0; index < keys; index += 1) if (responseIsHit(await command(endpoint, { operation: 'GET', key: `${prefix}:${index}` }))) remaining += 1
      remember({ name: 'TTL expiry', keys, ttl_seconds: ttlSeconds, remaining, expired: keys - remaining, finding: remaining === 0 ? 'All sampled TTL keys expired as expected.' : `${remaining} keys remained visible after the expiry window.` })
      addEvent('TTL experiment completed', remaining ? 'warn' : 'ok')
    })
  }

  async function replicationAction() {
    await withAction('replication experiment', async () => {
      const count = Math.max(clusterCount, overview.nodes?.length || 0)
      if (count < 2) throw new Error('Replication comparison requires at least two servers')
      addEvent('Reconfiguring cluster to RF=1', 'warn')
      let endpoint = await reconfigure(count, 1)
      const rf1 = await runWorkload({ ...load, operations: 2000, clients: 8, getRatio: 20 }, { endpoint, prefix: `rf1:${Date.now()}`, name: 'RF=1' })
      const rf1Metrics = await clusterMetrics(endpoint)
      addEvent('Reconfiguring cluster to RF=2', 'warn')
      endpoint = await reconfigure(count, 2)
      const rf2 = await runWorkload({ ...load, operations: 2000, clients: 8, getRatio: 20 }, { endpoint, prefix: `rf2:${Date.now()}`, name: 'RF=2' })
      const rf2Metrics = await clusterMetrics(endpoint)
      setReplicationFactor(2)
      remember({ name: 'Replication comparison', rf1_ops_per_sec: rf1.ops_per_sec, rf2_ops_per_sec: rf2.ops_per_sec, throughput_change_pct: (rf2.ops_per_sec / rf1.ops_per_sec - 1) * 100, rf1_memory_bytes: rf1Metrics.memory, rf2_memory_bytes: rf2Metrics.memory, finding: 'RF=2 trades write throughput and memory for a second copy of each key.' })
      addEvent('Replication comparison completed; cluster left at RF=2', 'ok')
    })
  }

  async function scalabilityAction() {
    await withAction('scalability experiment', async () => {
      const endpoint = await liveEndpoint()
      const points = []
      for (const clients of [1, 4, 16]) {
        addEvent(`Scalability run: ${clients} client${clients === 1 ? '' : 's'}`, 'accent')
        const report = await runWorkload({ ...load, operations: 2000, clients, getRatio: 80 }, { endpoint, prefix: `scale:${clients}:${Date.now()}`, name: `${clients} clients` })
        points.push({ clients, ops_per_sec: report.ops_per_sec, p99_us: report.p99_us, errors: report.errors })
      }
      const peak = points.reduce((best, point) => point.ops_per_sec > best.ops_per_sec ? point : best, points[0])
      remember({ name: 'Client scalability', peak_clients: peak.clients, peak_ops_per_sec: peak.ops_per_sec, points, finding: `Peak browser-driven throughput occurred at ${peak.clients} concurrent clients.` })
      addEvent('Scalability experiment completed', 'ok')
    })
  }

  async function failureAction() {
    await withAction('failure experiment', async () => {
      const running = await liveServers()
      if (running.length < 2) throw new Error('Failure experiment requires at least two running servers')
      const target = running[0]
      const endpoint = `http://${running[1].dashboard_address}`
      const prefix = `failure:${Date.now()}`
      for (let index = 0; index < 100; index += 1) await command(endpoint, { operation: 'SET', key: `${prefix}:${index}`, value: 'survives' })
      const failedAt = performance.now()
      await stopNode(target.node_id)
      const report = await runWorkload({ ...load, operations: 500, clients: 8, getRatio: 100, keys: 100, warm: false }, { endpoint, prefix, skipWarm: true, name: 'Failure window' })
      await startPlan(launchPlan(running, overview, { serverCount: Math.max(running.length, overview.nodes?.length || 0), replicationFactor: replicationFactor }))
      const recoverySeconds = (performance.now() - failedAt) / 1000
      remember({ name: 'Node failure and recovery', failed_node: target.node_id, recovery_seconds: recoverySeconds, requests: report.operations, errors: report.errors, hit_rate_pct: report.hit_rate_pct, finding: report.errors === 0 ? 'Replica routing served the browser workload while one node was offline.' : `${report.errors} requests failed during the outage window.` })
      addEvent(`${target.node_id} restarted after failure exercise`, 'ok')
    })
  }

  if (!['workloads', 'experiments', 'results'].includes(activeView)) return null

  return <>
    {error && <div className="result-box error lab-error">{error}</div>}
    {activeView === 'workloads' && <div className="research-layout">
      <section className="panel"><div className="panel-heading"><div><p className="kicker">CLUSTER CONTROL</p><h3>Operate the topology</h3></div><span className="live-pill">{servers.length} running</span></div>
        <div className="control-summary"><div><span>Configured nodes</span><strong>{overview.nodes?.length || clusterCount}</strong></div><div><span>Running children</span><strong>{servers.length}</strong></div><div><span>Copies per key</span><strong>{overview.replication_factor || replicationFactor}</strong></div></div>
        <div className="lab-form-grid"><label>Target nodes<input type="number" min="1" value={clusterCount} onChange={(event) => setClusterCount(Number(event.target.value))} /></label><label>Replication factor<input type="number" min="1" max={clusterCount} value={replicationFactor} onChange={(event) => setReplicationFactor(Number(event.target.value))} /></label></div>
        <div className="button-row"><button className="primary-button compact" disabled={!!busy} onClick={() => withAction('start cluster', () => startPlan())}>Start / restart missing</button><button className="secondary-button" disabled={!!busy} onClick={() => withAction('reconfigure cluster', () => reconfigure(clusterCount, replicationFactor))}>Apply topology</button><button className="danger-button" disabled={!!busy || !servers.length} onClick={() => withAction('stop cluster', stopAll)}>Stop all</button></div>
        <div className="managed-server-list compact-list">{servers.map((server) => <div className="managed-server-row" key={server.node_id}><div><strong>{server.node_id}</strong><span className="mono">{server.address} · PID {server.pid}</span></div><button className="danger-button" disabled={!!busy} onClick={() => withAction(`stop ${server.node_id}`, () => stopNode(server.node_id))}>Kill</button></div>)}</div>
      </section>
      <section className="panel"><div className="panel-heading"><div><p className="kicker">LOAD GENERATOR</p><h3>Drive the live cluster</h3></div>{busy === 'workload' && <span className="live-pill">{progress.toFixed(0)}%</span>}</div>
        <div className="lab-form-grid three">{[['clients', 'Clients'], ['operations', 'Operations'], ['getRatio', 'GET ratio %'], ['keys', 'Keyspace'], ['valueSize', 'Value bytes'], ['ttl', 'TTL seconds']].map(([name, label]) => <label key={name}>{label}<input type="number" min="0" name={name} value={load[name]} onChange={(event) => setLoad((current) => ({ ...current, [name]: Number(event.target.value) }))} /></label>)}</div>
        <label className="check-field"><input type="checkbox" checked={load.warm} onChange={(event) => setLoad((current) => ({ ...current, warm: event.target.checked }))} />Warm the keyspace before measuring</label>
        <button className="primary-button" disabled={!!busy || !servers.length} onClick={workloadAction}>{busy === 'workload' ? `Running ${progress.toFixed(0)}%` : 'Start load'}</button>
        <p className="section-copy">This browser workload uses CacheX’s HTTP command bridge, so its latency includes HTTP and browser scheduling. Use the Rust benchmark crate for publication-grade measurements.</p>
      </section>
    </div>}

    {activeView === 'experiments' && <section className="experiment-grid">
      <ExperimentCard title="Hash redistribution" description="Compare modulo routing with CacheX’s 128-vnode consistent hash ring during a 3 → 4 node resize." action="Run hashing" busy={busy} onRun={hashAction} />
      <ExperimentCard title="LRU eviction" description="Write beyond configured cluster capacity and observe resident keys, memory, and eviction deltas." action="Run eviction" busy={busy} onRun={evictionAction} />
      <ExperimentCard title="TTL expiry" description="Create expiring keys, wait through their TTL window, then verify that they disappear." action="Run TTL" busy={busy} onRun={ttlAction} />
      <ExperimentCard title="Replication cost" description="Restart the cluster at RF=1 and RF=2, run equal workloads, and compare throughput and memory." action="Compare RF" busy={busy} onRun={replicationAction} destructive />
      <ExperimentCard title="Client scalability" description="Run the same workload at 1, 4, and 16 concurrent browser clients." action="Run scaling" busy={busy} onRun={scalabilityAction} />
      <ExperimentCard title="Failure recovery" description="Warm replicated keys, stop one node, measure reads through a survivor, and restart the missing node." action="Run failure" busy={busy} onRun={failureAction} destructive />
    </section>}

    {activeView === 'results' && <div className="research-layout results-layout"><section className="panel"><div className="panel-heading"><div><p className="kicker">LATEST RESULT</p><h3>{latestResult?.name || 'No experiment yet'}</h3></div></div><Report report={latestResult} /></section><section className="panel"><div className="panel-heading"><div><p className="kicker">RUN HISTORY</p><h3>Completed reports</h3></div><span className="count-badge">{reports.length}</span></div><div className="report-history">{reports.length ? reports.map((report, index) => <button key={`${report.completed_at}-${index}`} onClick={() => setLatestResult(report)}><span>{report.name}</span><time>{report.completed_at}</time></button>) : <div className="empty-state"><p>Run a workload or experiment to build a result history.</p></div>}</div></section></div>}
    <Timeline events={events} clear={() => setEvents([])} />
  </>
}

function ExperimentCard({ title, description, action, busy, onRun, destructive }) {
  return <article className="panel experiment-card"><div className={`experiment-mark ${destructive ? 'warn' : ''}`} /><p className="kicker">EXPERIMENT</p><h3>{title}</h3><p>{description}</p>{destructive && <small>Restarts managed servers and preserves their AOF files.</small>}<button className={destructive ? 'secondary-button' : 'primary-button compact'} disabled={!!busy} onClick={onRun}>{busy === title.toLowerCase() ? 'Running…' : action}</button></article>
}
