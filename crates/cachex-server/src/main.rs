mod manager;

use std::collections::HashMap;
use std::collections::VecDeque;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex as StdMutex, MutexGuard};
use std::time::{Duration, Instant};

use cachex_client::{
    ClusterClient, Node, parse_nodes, partitioner_from_env, stable_hash,
    validate_replication_factor,
};
use cachex_protocol::{Command, Response, read_framed, write_framed};
use cachex_server::storage::{Aof, SharedStore, Store};
use manager::{ClusterConfig, ServerConfig, SharedManagedServers};
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Mutex;
use tokio::task::JoinSet;
use tokio::time::timeout;

const DEFAULT_ADDR: &str = "127.0.0.1:7000";
const DEFAULT_CAPACITY: usize = 10_000;
const DEFAULT_NODE_ID: &str = "node-1";
const AOF_PATH: &str = "cachex.aof";

type SharedHealth = Arc<Mutex<HashMap<String, NodeHealth>>>;
type SharedMetrics = Arc<RuntimeMetrics>;
type MutationLocks = [Mutex<()>; 64];

struct RuntimeMetrics {
    requests: AtomicU64,
    hits: AtomicU64,
    misses: AtomicU64,
    sets: AtomicU64,
    deletes: AtomicU64,
    recent: StdMutex<VecDeque<(Instant, u64)>>,
}

impl RuntimeMetrics {
    fn new() -> Self {
        Self {
            requests: AtomicU64::new(0),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            sets: AtomicU64::new(0),
            deletes: AtomicU64::new(0),
            recent: StdMutex::new(VecDeque::new()),
        }
    }

    fn record(&self, command: &Command, response: &Response, latency_us: u64) {
        if matches!(
            command,
            Command::Heartbeat
                | Command::Info
                | Command::ReplicateSet { .. }
                | Command::ReplicateDelete { .. }
        ) {
            return;
        }
        self.requests.fetch_add(1, Ordering::Relaxed);
        match command {
            Command::Get { .. } => {
                if matches!(response, Response::Value(Some(_))) {
                    self.hits.fetch_add(1, Ordering::Relaxed);
                } else if matches!(response, Response::Value(None)) {
                    self.misses.fetch_add(1, Ordering::Relaxed);
                }
            }
            Command::Set { .. } => {
                self.sets.fetch_add(1, Ordering::Relaxed);
            }
            Command::Delete { .. } => {
                self.deletes.fetch_add(1, Ordering::Relaxed);
            }
            _ => {}
        }
        let mut recent = lock_metrics(&self.recent);
        let now = Instant::now();
        recent.push_back((now, latency_us));
        while recent
            .front()
            .is_some_and(|(timestamp, _)| now.duration_since(*timestamp) > Duration::from_secs(60))
        {
            recent.pop_front();
        }
    }

    fn snapshot(&self) -> MetricSnapshot {
        let now = Instant::now();
        let mut recent = lock_metrics(&self.recent);
        while recent
            .front()
            .is_some_and(|(timestamp, _)| now.duration_since(*timestamp) > Duration::from_secs(60))
        {
            recent.pop_front();
        }
        let mut latencies: Vec<u64> = recent.iter().map(|(_, latency)| *latency).collect();
        latencies.sort_unstable();
        let percentile = |percent: usize| -> u64 {
            if latencies.is_empty() {
                return 0;
            }
            let index = ((latencies.len() - 1) * percent / 100).min(latencies.len() - 1);
            latencies[index]
        };
        let requests_last_10s = recent
            .iter()
            .filter(|(timestamp, _)| now.duration_since(*timestamp) <= Duration::from_secs(10))
            .count() as u64;
        MetricSnapshot {
            requests: self.requests.load(Ordering::Relaxed),
            requests_per_sec: requests_last_10s as f64 / 10.0,
            hits: self.hits.load(Ordering::Relaxed),
            misses: self.misses.load(Ordering::Relaxed),
            sets: self.sets.load(Ordering::Relaxed),
            deletes: self.deletes.load(Ordering::Relaxed),
            p50_us: percentile(50),
            p95_us: percentile(95),
            p99_us: percentile(99),
        }
    }
}

struct MetricSnapshot {
    requests: u64,
    requests_per_sec: f64,
    hits: u64,
    misses: u64,
    sets: u64,
    deletes: u64,
    p50_us: u64,
    p95_us: u64,
    p99_us: u64,
}

fn lock_metrics<T>(mutex: &StdMutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

struct Dashboard {
    store: SharedStore,
    topology: Arc<ClusterClient>,
    health: SharedHealth,
    managed_servers: SharedManagedServers,
    metrics: SharedMetrics,
    local: Option<ServerConfig>,
}

#[derive(Clone, Copy)]
struct NodeHealth {
    failures: u32,
    state: NodeState,
}

impl NodeHealth {
    fn record_probe(&mut self, node_id: &str, healthy: bool) {
        if healthy {
            if matches!(self.state, NodeState::Suspect | NodeState::Dead) {
                eprintln!("heartbeat: node {node_id} RECOVERED");
            }
            self.failures = 0;
            self.state = NodeState::Healthy;
            return;
        }
        self.failures = self.failures.saturating_add(1);
        match self.failures {
            1 => {
                self.state = NodeState::Suspect;
                eprintln!("heartbeat: node {node_id} SUSPECT");
            }
            3 => {
                self.state = NodeState::Dead;
                eprintln!("heartbeat: node {node_id} DEAD");
            }
            _ => {}
        }
    }
}

#[derive(Clone, Copy)]
enum NodeState {
    Starting,
    Healthy,
    Suspect,
    Dead,
}

impl NodeState {
    fn as_str(self) -> &'static str {
        match self {
            Self::Starting => "starting",
            Self::Healthy => "healthy",
            Self::Suspect => "suspect",
            Self::Dead => "dead",
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();
    if args.iter().any(|arg| arg == "--help" || arg == "-h") {
        print_usage();
        return Ok(());
    }
    if args.iter().any(|arg| arg == "--manager-only") {
        return run_manager_only(&args).await;
    }
    let addr = option(&args, "--addr", "CACHEX_ADDR", DEFAULT_ADDR);
    let capacity = option(
        &args,
        "--capacity",
        "CACHEX_CAPACITY",
        &DEFAULT_CAPACITY.to_string(),
    )
    .parse::<usize>()?;
    let node_id = option(&args, "--node-id", "CACHEX_NODE_ID", DEFAULT_NODE_ID);
    let aof_path = option(&args, "--aof-path", "CACHEX_AOF_PATH", AOF_PATH);
    let dashboard_default = default_dashboard_addr(&addr);
    let dashboard_addr = option(
        &args,
        "--dashboard-addr",
        "CACHEX_DASHBOARD_ADDR",
        &dashboard_default,
    );
    let replication_factor = option(
        &args,
        "--replication-factor",
        "CACHEX_REPLICATION_FACTOR",
        "1",
    )
    .parse::<usize>()?;
    let partitioner_name = option(&args, "--partitioner", "CACHEX_PARTITIONER", "consistent");
    let partitioner = partitioner_from_env(&partitioner_name)?;
    let nodes = match option_optional(&args, "--nodes", "CACHEX_NODES") {
        Some(value) => parse_nodes(&value)?,
        None => vec![Node {
            id: node_id.clone(),
            address: addr.clone(),
        }],
    };
    if !nodes
        .iter()
        .any(|node| node.id == node_id && node.address == addr)
    {
        return Err(
            format!("CACHEX_NODE_ID/address ({node_id}={addr}) is not in CACHEX_NODES").into(),
        );
    }
    validate_replication_factor(replication_factor, nodes.len())?;
    let heartbeat_interval_ms = option(
        &args,
        "--heartbeat-interval-ms",
        "CACHEX_HEARTBEAT_INTERVAL_MS",
        "1000",
    )
    .parse::<u64>()?;
    if heartbeat_interval_ms == 0 {
        return Err("heartbeat interval must be positive".into());
    }
    let topology = Arc::new(ClusterClient::new_with_replication_factor(
        nodes.clone(),
        partitioner,
        replication_factor,
    )?);
    let health: SharedHealth = Arc::new(Mutex::new(
        topology
            .nodes()
            .iter()
            .map(|node| {
                (
                    node.id.clone(),
                    NodeHealth {
                        failures: 0,
                        state: NodeState::Starting,
                    },
                )
            })
            .collect(),
    ));
    let listener = TcpListener::bind(&addr).await?;
    let dashboard_listener = TcpListener::bind(&dashboard_addr).await?;
    let store: SharedStore = Arc::new(Mutex::new(Store::recover(
        &aof_path,
        capacity,
        node_id.clone(),
        addr.clone(),
    )));
    store.lock().await.set_aof(Aof::open(&aof_path));
    let dashboard = Arc::new(Dashboard {
        store,
        topology,
        health,
        managed_servers: Arc::default(),
        metrics: Arc::new(RuntimeMetrics::new()),
        local: Some(ServerConfig {
            node_id,
            address: addr.clone(),
            dashboard_address: dashboard_addr.clone(),
            aof_path,
            cluster: Arc::new(ClusterConfig {
                nodes,
                partitioner,
                replication_factor,
            }),
            capacity,
            heartbeat_interval_ms,
        }),
    });
    println!(
        "CacheX server running on {} (capacity: {}, replication factor: {})",
        addr, capacity, replication_factor
    );
    spawn_heartbeat(
        Arc::clone(&dashboard.topology),
        heartbeat_interval_ms,
        Arc::clone(&dashboard.health),
    );
    println!("Dashboard API available at http://{}", dashboard_addr);
    let result = tokio::select! {
        result = dashboard_loop(dashboard_listener, Arc::clone(&dashboard)) => result,
        result = serve_cache(listener, Arc::clone(&dashboard)) => result,
        signal = tokio::signal::ctrl_c() => signal.map_err(Into::into),
    };
    manager::shutdown(&dashboard.managed_servers).await;
    result
}

async fn serve_cache(
    listener: TcpListener,
    dashboard: Arc<Dashboard>,
) -> Result<(), Box<dyn std::error::Error>> {
    let mutation_locks: Arc<MutationLocks> = Arc::new(std::array::from_fn(|_| Mutex::new(())));
    loop {
        let (stream, peer) = listener.accept().await?;
        let dashboard = Arc::clone(&dashboard);
        let mutation_locks = Arc::clone(&mutation_locks);
        tokio::spawn(async move {
            if let Err(error) = handle_connection(stream, peer, &dashboard, &mutation_locks).await {
                eprintln!("Connection error: {error}");
            }
        });
    }
}

async fn run_manager_only(args: &[String]) -> Result<(), Box<dyn std::error::Error>> {
    let dashboard_addr = option(
        args,
        "--dashboard-addr",
        "CACHEX_DASHBOARD_ADDR",
        "127.0.0.1:7600",
    );
    let listener = TcpListener::bind(&dashboard_addr).await?;
    let node_id = "dashboard-manager".to_string();
    let address = "127.0.0.1:0".to_string();
    let topology = Arc::new(ClusterClient::new(
        vec![Node {
            id: node_id.clone(),
            address: address.clone(),
        }],
        cachex_client::PartitionerKind::Consistent,
    )?);
    let dashboard = Arc::new(Dashboard {
        store: Arc::new(Mutex::new(Store::new(1, node_id, address))),
        topology,
        health: Arc::default(),
        managed_servers: Arc::default(),
        metrics: Arc::new(RuntimeMetrics::new()),
        local: None,
    });
    println!(
        "CacheX dashboard supervisor running at http://{}",
        dashboard_addr
    );
    let result = tokio::select! {
        result = dashboard_loop(listener, Arc::clone(&dashboard)) => result,
        signal = tokio::signal::ctrl_c() => signal.map_err(Into::into),
    };
    manager::shutdown(&dashboard.managed_servers).await;
    result
}

fn option(args: &[String], flag: &str, env_name: &str, default: &str) -> String {
    option_optional(args, flag, env_name).unwrap_or_else(|| default.to_string())
}

fn default_dashboard_addr(cache_addr: &str) -> String {
    cache_addr
        .parse::<SocketAddr>()
        .map(|mut address| {
            address.set_port(address.port().saturating_add(1000));
            address.to_string()
        })
        .unwrap_or_else(|_| "127.0.0.1:8000".into())
}

fn option_optional(args: &[String], flag: &str, env_name: &str) -> Option<String> {
    args.windows(2)
        .find(|pair| pair[0] == flag)
        .map(|pair| pair[1].clone())
        .or_else(|| std::env::var(env_name).ok())
}

fn print_usage() {
    println!("CacheX server options:");
    println!("  --node-id <id>                  Node identity");
    println!("  --addr <host:port>              Listen address");
    println!("  --aof-path <path>               AOF file path");
    println!("  --nodes <id=addr,...>           Static cluster topology");
    println!("  --partitioner <consistent|modulo>");
    println!("  --replication-factor <copies>  Between 1 and the number of nodes");
    println!("  --capacity <number>");
    println!("  --heartbeat-interval-ms <ms>");
    println!("  --dashboard-addr <host:port>");
    println!("  --manager-only                  Run supervisor API without a cache node");
}

async fn dashboard_loop(
    listener: TcpListener,
    dashboard: Arc<Dashboard>,
) -> Result<(), Box<dyn std::error::Error>> {
    loop {
        let (stream, _) = listener.accept().await?;
        let dashboard = Arc::clone(&dashboard);
        tokio::spawn(async move {
            if let Err(error) = handle_dashboard_request(stream, &dashboard).await {
                eprintln!("Dashboard request error: {error}");
            }
        });
    }
}

async fn handle_dashboard_request(
    mut stream: TcpStream,
    dashboard: &Dashboard,
) -> Result<(), Box<dyn std::error::Error>> {
    let request = read_http_request(&mut stream).await?;
    let mut lines = request.splitn(2, "\r\n");
    let request_line = lines.next().unwrap_or_default();
    let rest = lines.next().unwrap_or_default();
    let mut request_parts = request_line.split_whitespace();
    let method = request_parts.next().unwrap_or_default();
    let path = request_parts.next().unwrap_or_default();
    let body = rest
        .split_once("\r\n\r\n")
        .map(|(_, body)| body)
        .unwrap_or_default();

    if method == "OPTIONS" {
        write_http_response(&mut stream, 204, b"").await?;
        return Ok(());
    }

    match (method, path) {
        ("GET", "/api/health") => {
            write_json_response(
                &mut stream,
                200,
                &json!({"status": "ok", "pid": std::process::id()}),
            )
            .await?;
        }
        ("GET", "/api/overview") => {
            let store = dashboard.store.lock().await;
            let health = dashboard.health.lock().await;
            let nodes: Vec<_> = dashboard
                .topology
                .nodes()
                .iter()
                .map(|node| {
                    let node_health = health.get(&node.id).copied().unwrap_or(NodeHealth {
                        failures: 0,
                        state: NodeState::Starting,
                    });
                    json!({
                        "id": node.id,
                        "address": node.address,
                        "status": node_health.state.as_str(),
                        "failure_count": node_health.failures,
                        "local": node.id == store.node_id(),
                    })
                })
                .collect();
            let overview = json!({
                "node": {
                    "id": store.node_id(),
                    "address": store.address(),
                    "keys": store.keys(),
                    "memory_bytes": store.memory_bytes(),
                    "uptime_secs": store.uptime_secs()
                },
                "nodes": nodes,
                "replication_factor": dashboard.topology.replication_factor(),
                "partitioner": dashboard.local.as_ref().map_or("consistent", |local| local.cluster.partitioner.as_str()),
                "capacity": dashboard.local.as_ref().map_or(0, |local| local.capacity),
                "aof_path": dashboard.local.as_ref().map_or("", |local| local.aof_path.as_str()),
            });
            drop(health);
            drop(store);
            write_json_response(&mut stream, 200, &overview).await?;
        }
        ("GET", "/api/metrics") => {
            let store = dashboard.store.lock().await;
            let payload = metrics_payload(&store, dashboard.metrics.snapshot());
            drop(store);
            write_json_response(&mut stream, 200, &payload).await?;
        }
        ("GET", "/api/cluster-metrics") => {
            let nodes = cluster_metrics(dashboard).await;
            write_json_response(&mut stream, 200, &json!({"nodes": nodes})).await?;
        }
        ("POST", "/api/command") => {
            let payload: serde_json::Value = match serde_json::from_str(body) {
                Ok(value) => value,
                Err(error) => {
                    write_json_response(&mut stream, 400, &json!({"error": error.to_string()}))
                        .await?;
                    return Ok(());
                }
            };
            let command = match dashboard_command(&payload) {
                Ok(command) => command,
                Err(error) => {
                    write_json_response(&mut stream, 400, &json!({"error": error})).await?;
                    return Ok(());
                }
            };
            let route = command_route(&command, &dashboard.topology);
            match dashboard.topology.execute(command).await {
                Ok(response) => {
                    write_json_response(
                        &mut stream,
                        200,
                        &json!({"response": response, "route": route}),
                    )
                    .await?;
                }
                Err(error) => {
                    write_json_response(
                        &mut stream,
                        503,
                        &json!({"error": error.to_string(), "route": route}),
                    )
                    .await?;
                }
            }
        }
        ("GET", "/api/servers") => {
            let servers = manager::statuses(&dashboard.managed_servers).await;
            write_json_response(&mut stream, 200, &json!({"servers": servers})).await?;
        }
        ("POST", "/api/servers/start") => {
            match manager::start_server(body, &dashboard.managed_servers, dashboard.local.as_ref())
                .await
            {
                Ok(server) => {
                    write_json_response(&mut stream, 201, &json!({"server": server})).await?
                }
                Err(error) => {
                    write_json_response(&mut stream, 400, &json!({"error": error})).await?
                }
            }
        }
        ("POST", "/api/servers/start-cluster") => {
            match manager::start_cluster(body, &dashboard.managed_servers, dashboard.local.as_ref())
                .await
            {
                Ok(servers) => {
                    write_json_response(&mut stream, 201, &json!({"servers": servers})).await?
                }
                Err(error) => {
                    write_json_response(&mut stream, 400, &json!({"error": error})).await?
                }
            }
        }
        ("POST", "/api/servers/stop") => {
            match manager::stop(body, &dashboard.managed_servers).await {
                Ok(server) => {
                    write_json_response(&mut stream, 200, &json!({"server": server})).await?
                }
                Err(error) => {
                    write_json_response(&mut stream, 400, &json!({"error": error})).await?
                }
            }
        }
        _ => write_json_response(&mut stream, 404, &json!({"error": "not found"})).await?,
    }
    Ok(())
}

fn metrics_payload(store: &Store, snapshot: MetricSnapshot) -> serde_json::Value {
    let total_gets = snapshot.hits + snapshot.misses;
    let hit_rate = if total_gets == 0 {
        0.0
    } else {
        snapshot.hits as f64 / total_gets as f64 * 100.0
    };
    json!({
        "node": {"id": store.node_id(), "address": store.address()},
        "requests": snapshot.requests,
        "requests_per_sec": snapshot.requests_per_sec,
        "hit_rate": hit_rate,
        "hits": snapshot.hits,
        "misses": snapshot.misses,
        "sets": snapshot.sets,
        "deletes": snapshot.deletes,
        "evictions": store.evictions(),
        "keys": store.keys(),
        "memory_bytes": store.memory_bytes(),
        "uptime_secs": store.uptime_secs(),
        "latency_us": {
            "p50": snapshot.p50_us,
            "p95": snapshot.p95_us,
            "p99": snapshot.p99_us,
        }
    })
}

async fn cluster_metrics(dashboard: &Dashboard) -> Vec<serde_json::Value> {
    let health = dashboard.health.lock().await.clone();
    let store = dashboard.store.lock().await;
    let local_metrics = metrics_payload(&store, dashboard.metrics.snapshot());
    let local_node_id = store.node_id().to_string();
    drop(store);

    let mut probes = JoinSet::new();
    let mut metrics = vec![None; dashboard.topology.nodes().len()];
    for (index, node) in dashboard.topology.nodes().iter().enumerate() {
        if node.id == local_node_id {
            metrics[index] = Some(local_metrics.clone());
        } else {
            let address = default_dashboard_addr(&node.address);
            let expected_id = node.id.clone();
            probes.spawn(async move {
                let remote = get_http_json(&address, "/api/metrics")
                    .await
                    .filter(|payload| payload["node"]["id"] == expected_id);
                (index, remote)
            });
        }
    }
    while let Some(result) = probes.join_next().await {
        if let Ok((index, remote)) = result {
            metrics[index] = remote;
        }
    }
    dashboard
        .topology
        .nodes()
        .iter()
        .zip(metrics)
        .map(|(node, node_metrics)| {
            let node_health = health.get(&node.id).copied().unwrap_or(NodeHealth {
                failures: 0,
                state: NodeState::Starting,
            });
            json!({
                "id": node.id,
                "address": node.address,
                "status": node_health.state.as_str(),
                "failure_count": node_health.failures,
                "metrics": node_metrics,
            })
        })
        .collect()
}

async fn get_http_json(address: &str, path: &str) -> Option<serde_json::Value> {
    timeout(Duration::from_millis(500), async {
        let mut stream = TcpStream::connect(address).await.ok()?;
        let request = format!("GET {path} HTTP/1.1\r\nHost: cachex\r\nConnection: close\r\n\r\n");
        stream.write_all(request.as_bytes()).await.ok()?;
        let mut response = Vec::new();
        stream.read_to_end(&mut response).await.ok()?;
        if !response.starts_with(b"HTTP/1.1 200 ") {
            return None;
        }
        let position = response
            .windows(4)
            .position(|window| window == b"\r\n\r\n")?;
        serde_json::from_slice(&response[position + 4..]).ok()
    })
    .await
    .ok()
    .flatten()
}

fn command_route(command: &Command, topology: &ClusterClient) -> serde_json::Value {
    let Some(key) = (match command {
        Command::Get { key } | Command::Set { key, .. } | Command::Delete { key } => Some(key),
        _ => None,
    }) else {
        return json!({});
    };
    let replicas = topology
        .placement_for_key(key)
        .iter()
        .map(|node| json!({"id": node.id, "address": node.address}))
        .collect::<Vec<_>>();
    let primary = replicas.first().cloned().unwrap_or(serde_json::Value::Null);
    let replica_nodes = replicas.iter().skip(1).cloned().collect::<Vec<_>>();
    json!({
        "key": key,
        "primary": primary,
        "replicas": replica_nodes,
        "placement": replicas,
    })
}

fn dashboard_command(payload: &serde_json::Value) -> Result<Command, String> {
    let operation = payload
        .get("operation")
        .and_then(serde_json::Value::as_str)
        .ok_or("operation is required")?;
    let key = payload
        .get("key")
        .and_then(serde_json::Value::as_str)
        .unwrap_or_default()
        .to_string();
    if key.is_empty() {
        return Err("key is required".into());
    }
    match operation.to_ascii_lowercase().as_str() {
        "get" => Ok(Command::Get { key }),
        "delete" => Ok(Command::Delete { key }),
        "set" => {
            let value = payload
                .get("value")
                .and_then(serde_json::Value::as_str)
                .ok_or("value is required")?
                .as_bytes()
                .to_vec();
            let ttl_secs = payload.get("ttl_secs").and_then(serde_json::Value::as_u64);
            Ok(Command::Set {
                key,
                value,
                ttl_secs,
            })
        }
        _ => Err("operation must be GET, SET, or DELETE".into()),
    }
}

async fn read_http_request(stream: &mut TcpStream) -> Result<String, Box<dyn std::error::Error>> {
    let mut buffer = Vec::new();
    let mut chunk = [0u8; 4096];
    let header_end;
    loop {
        let read = stream.read(&mut chunk).await?;
        if read == 0 {
            return Ok(String::from_utf8_lossy(&buffer).into_owned());
        }
        buffer.extend_from_slice(&chunk[..read]);
        if let Some(end) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
            header_end = end + 4;
            break;
        }
        if buffer.len() > 64 * 1024 {
            return Err("HTTP request headers too large".into());
        }
    }
    let headers = String::from_utf8_lossy(&buffer[..header_end]);
    let content_length = headers
        .lines()
        .find_map(|line| {
            line.strip_prefix("Content-Length:")
                .or_else(|| line.strip_prefix("content-length:"))
        })
        .and_then(|value| value.trim().parse::<usize>().ok())
        .unwrap_or(0);
    while buffer.len() < header_end + content_length {
        let read = stream.read(&mut chunk).await?;
        if read == 0 {
            break;
        }
        buffer.extend_from_slice(&chunk[..read]);
    }
    Ok(String::from_utf8_lossy(&buffer).into_owned())
}

async fn write_json_response(
    stream: &mut TcpStream,
    status: u16,
    value: &serde_json::Value,
) -> Result<(), Box<dyn std::error::Error>> {
    let body = serde_json::to_vec(value)?;
    write_http_response(stream, status, &body).await
}

async fn write_http_response(
    stream: &mut TcpStream,
    status: u16,
    body: &[u8],
) -> Result<(), Box<dyn std::error::Error>> {
    let reason = match status {
        200 => "OK",
        201 => "Created",
        204 => "No Content",
        400 => "Bad Request",
        404 => "Not Found",
        503 => "Service Unavailable",
        _ => "Error",
    };
    let response = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nAccess-Control-Allow-Origin: *\r\nAccess-Control-Allow-Headers: Content-Type\r\nAccess-Control-Allow-Methods: GET, POST, OPTIONS\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(response.as_bytes()).await?;
    stream.write_all(body).await?;
    Ok(())
}

fn spawn_heartbeat(topology: Arc<ClusterClient>, interval_ms: u64, health: SharedHealth) {
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_millis(interval_ms));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let probe_timeout = Duration::from_millis((interval_ms / 2).max(100));
        loop {
            ticker.tick().await;
            let mut probes = JoinSet::new();
            for node in topology.nodes().iter().cloned() {
                probes.spawn(async move {
                    let response = timeout(probe_timeout, async {
                        let mut stream = TcpStream::connect(&node.address).await.ok()?;
                        write_framed(&mut stream, &Command::Info).await.ok()?;
                        read_framed::<Response>(&mut stream).await.ok()
                    }).await;
                    let healthy = matches!(response, Ok(Some(Response::Info { node_id, .. })) if node_id == node.id);
                    (node.id, healthy)
                });
            }
            while let Some(Ok((node_id, healthy))) = probes.join_next().await {
                let mut health = health.lock().await;
                if let Some(entry) = health.get_mut(&node_id) {
                    entry.record_probe(&node_id, healthy);
                }
            }
        }
    });
}

async fn handle_connection(
    mut stream: TcpStream,
    peer: SocketAddr,
    dashboard: &Dashboard,
    mutation_locks: &MutationLocks,
) -> Result<(), Box<dyn std::error::Error>> {
    loop {
        let command: Command = match read_framed(&mut stream).await {
            Ok(cmd) => cmd,
            Err(e)
                if e.to_string().contains("unexpected end of file")
                    || e.to_string().contains("early eof") =>
            {
                break;
            }
            Err(e) => return Err(e),
        };
        if !matches!(
            command,
            Command::Info
                | Command::Heartbeat
                | Command::ReplicateSet { .. }
                | Command::ReplicateDelete { .. }
        ) {
            println!("Client command from {}: {}", peer, command_name(&command));
        }
        let metric_command = command.clone();
        let started = Instant::now();
        let response = {
            // Keep same-key writes from reaching replicas in different orders.
            // Replica commands bypass this lock so fan-out can complete.
            let _mutation = match &command {
                Command::Set { key, .. } | Command::Delete { key }
                    if dashboard.topology.replication_factor() > 1 =>
                {
                    let index = stable_hash(key) as usize % mutation_locks.len();
                    Some(mutation_locks[index].lock().await)
                }
                _ => None,
            };
            execute(command, &dashboard.store, &dashboard.topology).await
        };
        dashboard.metrics.record(
            &metric_command,
            &response,
            started.elapsed().as_micros() as u64,
        );
        write_framed(&mut stream, &response).await?;
    }
    Ok(())
}

fn command_name(command: &Command) -> &'static str {
    match command {
        Command::Get { .. } => "GET",
        Command::Set { .. } => "SET",
        Command::Delete { .. } => "DELETE",
        Command::Ping => "PING",
        Command::Info => "INFO",
        Command::ReplicateSet { .. } => "REPLICATE_SET",
        Command::ReplicateDelete { .. } => "REPLICATE_DELETE",
        Command::Heartbeat => "HEARTBEAT",
    }
}

async fn execute(command: Command, store: &SharedStore, topology: &ClusterClient) -> Response {
    match command {
        Command::Get { key } => Response::Value(store.lock().await.get(&key)),
        Command::Set {
            key,
            value,
            ttl_secs,
        } => {
            let local_node_id = store.lock().await.node_id().to_string();
            store.lock().await.set(
                key.clone(),
                value.clone(),
                ttl_secs.map(Duration::from_secs),
            );
            replicate(
                topology,
                &key,
                &local_node_id,
                Command::ReplicateSet {
                    key: key.clone(),
                    value,
                    ttl_secs,
                },
            )
            .await;
            Response::Ok
        }
        Command::Delete { key } => {
            let local_node_id = store.lock().await.node_id().to_string();
            if store.lock().await.delete(&key) {
                replicate(
                    topology,
                    &key,
                    &local_node_id,
                    Command::ReplicateDelete { key: key.clone() },
                )
                .await;
                Response::Ok
            } else {
                Response::Error("key not found".into())
            }
        }
        Command::ReplicateSet {
            key,
            value,
            ttl_secs,
        } => {
            store
                .lock()
                .await
                .set(key, value, ttl_secs.map(Duration::from_secs));
            Response::Ok
        }
        Command::ReplicateDelete { key } => {
            store.lock().await.delete(&key);
            Response::Ok
        }
        Command::Ping | Command::Heartbeat => Response::Pong,
        Command::Info => {
            let s = store.lock().await;
            Response::Info {
                node_id: s.node_id().into(),
                address: s.address().into(),
                keys: s.keys(),
                memory_bytes: s.memory_bytes(),
                uptime_secs: s.uptime_secs(),
            }
        }
    }
}

async fn replicate(topology: &ClusterClient, key: &str, local_node_id: &str, command: Command) {
    if topology.nodes().len() == 1 {
        return;
    }
    let placement = topology.placement_for_key(key);
    let command = Arc::new(command);
    let mut requests = JoinSet::new();
    for node in placement
        .into_iter()
        .filter(|node| node.id != local_node_id)
        .cloned()
    {
        let command = Arc::clone(&command);
        requests.spawn(async move {
            let result = timeout(Duration::from_secs(2), async {
                let mut stream = TcpStream::connect(&node.address).await.ok()?;
                write_framed(&mut stream, command.as_ref()).await.ok()?;
                read_framed::<Response>(&mut stream).await.ok()
            })
            .await;
            if !matches!(result, Ok(Some(Response::Ok))) {
                eprintln!(
                    "replication: node {} did not acknowledge the write",
                    node.id
                );
            }
        });
    }
    while requests.join_next().await.is_some() {}
}
