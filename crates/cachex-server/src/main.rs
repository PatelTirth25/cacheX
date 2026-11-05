use std::collections::HashMap;
use std::collections::VecDeque;
use std::net::SocketAddr;
use std::process::{Child, Command as ProcessCommand, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex as StdMutex, MutexGuard};
use std::time::{Duration, Instant};

use cachex_client::{ClusterClient, Node, parse_nodes, partitioner_from_env};
use cachex_protocol::{Command, Response, read_framed, write_framed};
use cachex_server::storage::{Aof, SharedStore, Store};
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Mutex;
use tokio::time::timeout;

const DEFAULT_ADDR: &str = "127.0.0.1:7000";
const DEFAULT_CAPACITY: usize = 10_000;
const DEFAULT_NODE_ID: &str = "node-1";
const AOF_PATH: &str = "cachex.aof";

type SharedHealth = Arc<Mutex<HashMap<String, NodeHealth>>>;
type SharedManagedServers = Arc<Mutex<HashMap<String, ManagedServer>>>;
type SharedMetrics = Arc<RuntimeMetrics>;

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

struct ManagedServer {
    child: Child,
    address: String,
    dashboard_address: String,
    replication_factor: usize,
    nodes: String,
}

#[derive(Clone, Copy)]
struct NodeHealth {
    failures: u32,
    state: NodeState,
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
    .parse::<usize>()?
    .clamp(1, 2);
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
    if replication_factor > nodes.len() {
        return Err(format!(
            "replication factor {replication_factor} needs at least {replication_factor} nodes in --nodes (got {})",
            nodes.len()
        )
        .into());
    }
    let topology = Arc::new(ClusterClient::new_with_replication_factor(
        nodes,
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
    let managed_servers: SharedManagedServers = Arc::new(Mutex::new(HashMap::new()));
    let metrics: SharedMetrics = Arc::new(RuntimeMetrics::new());
    let store: SharedStore = Arc::new(Mutex::new(Store::recover(
        &aof_path,
        capacity,
        node_id,
        addr.clone(),
    )));
    store.lock().await.set_aof(Aof::open(&aof_path));
    let listener = TcpListener::bind(&addr).await?;
    let dashboard_listener = TcpListener::bind(&dashboard_addr).await?;
    println!(
        "CacheX server running on {} (capacity: {}, replication factor: {})",
        addr, capacity, replication_factor
    );
    let heartbeat_interval_ms = option(
        &args,
        "--heartbeat-interval-ms",
        "CACHEX_HEARTBEAT_INTERVAL_MS",
        "1000",
    )
    .parse::<u64>()?;
    spawn_heartbeat(
        Arc::clone(&topology),
        heartbeat_interval_ms,
        Arc::clone(&health),
    );
    println!("Dashboard API available at http://{}", dashboard_addr);
    let dashboard_store = Arc::clone(&store);
    let dashboard_topology = Arc::clone(&topology);
    let dashboard_health = Arc::clone(&health);
    let dashboard_managed_servers = Arc::clone(&managed_servers);
    let dashboard_metrics = Arc::clone(&metrics);
    let dashboard_node_id = store.lock().await.node_id().to_string();
    tokio::spawn(async move {
        if let Err(error) = dashboard_loop(
            dashboard_listener,
            dashboard_store,
            dashboard_topology,
            dashboard_health,
            dashboard_managed_servers,
            dashboard_metrics,
            dashboard_node_id,
            replication_factor,
            partitioner_name,
            capacity,
            aof_path,
        )
        .await
        {
            eprintln!("Dashboard API stopped: {error}");
        }
    });
    loop {
        let (stream, peer) = listener.accept().await?;
        let store = Arc::clone(&store);
        let topology = Arc::clone(&topology);
        let metrics = Arc::clone(&metrics);
        tokio::spawn(async move {
            if let Err(e) =
                handle_connection(stream, peer, store, topology, metrics, replication_factor).await
            {
                eprintln!("Connection error: {}", e);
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
    let store: SharedStore = Arc::new(Mutex::new(Store::new(1, node_id.clone(), address)));
    let health: SharedHealth = Arc::new(Mutex::new(HashMap::new()));
    let managed_servers: SharedManagedServers = Arc::new(Mutex::new(HashMap::new()));
    let metrics: SharedMetrics = Arc::new(RuntimeMetrics::new());
    println!(
        "CacheX dashboard supervisor running at http://{}",
        dashboard_addr
    );
    dashboard_loop(
        listener,
        store,
        topology,
        health,
        managed_servers,
        metrics,
        node_id,
        1,
        "consistent".into(),
        0,
        String::new(),
    )
    .await
}

fn option(args: &[String], flag: &str, env_name: &str, default: &str) -> String {
    option_optional(args, flag, env_name).unwrap_or_else(|| default.to_string())
}

fn default_dashboard_addr(cache_addr: &str) -> String {
    cache_addr
        .parse::<SocketAddr>()
        .map(|address| format!("{}:{}", address.ip(), address.port().saturating_add(1000)))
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
    println!("  --replication-factor <1|2>");
    println!("  --capacity <number>");
    println!("  --heartbeat-interval-ms <ms>");
    println!("  --dashboard-addr <host:port>");
    println!("  --manager-only                  Run supervisor API without a cache node");
}

async fn dashboard_loop(
    listener: TcpListener,
    store: SharedStore,
    topology: Arc<ClusterClient>,
    health: SharedHealth,
    managed_servers: SharedManagedServers,
    metrics: SharedMetrics,
    local_node_id: String,
    replication_factor: usize,
    partitioner: String,
    capacity: usize,
    aof_path: String,
) -> Result<(), Box<dyn std::error::Error>> {
    loop {
        let (stream, _) = listener.accept().await?;
        let store = Arc::clone(&store);
        let topology = Arc::clone(&topology);
        let health = Arc::clone(&health);
        let managed_servers = Arc::clone(&managed_servers);
        let metrics = Arc::clone(&metrics);
        let local_node_id = local_node_id.clone();
        let partitioner = partitioner.clone();
        let aof_path = aof_path.clone();
        tokio::spawn(async move {
            if let Err(error) = handle_dashboard_request(
                stream,
                store,
                topology,
                health,
                managed_servers,
                metrics,
                local_node_id,
                replication_factor,
                partitioner,
                capacity,
                aof_path,
            )
            .await
            {
                eprintln!("Dashboard request error: {error}");
            }
        });
    }
}

async fn handle_dashboard_request(
    mut stream: TcpStream,
    store: SharedStore,
    topology: Arc<ClusterClient>,
    health: SharedHealth,
    managed_servers: SharedManagedServers,
    metrics: SharedMetrics,
    local_node_id: String,
    replication_factor: usize,
    partitioner: String,
    capacity: usize,
    aof_path: String,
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
            write_json_response(&mut stream, 200, &json!({"status": "ok"})).await?;
        }
        ("GET", "/api/overview") => {
            let store = store.lock().await;
            let health = health.lock().await;
            let nodes: Vec<_> = topology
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
                        "local": node.id == local_node_id,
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
                "replication_factor": replication_factor,
                "partitioner": partitioner,
                "capacity": capacity,
                "aof_path": aof_path,
            });
            write_json_response(&mut stream, 200, &overview).await?;
        }
        ("GET", "/api/metrics") => {
            let store = store.lock().await;
            let snapshot = metrics.snapshot();
            write_json_response(&mut stream, 200, &metrics_payload(&store, snapshot)).await?;
        }
        ("GET", "/api/cluster-metrics") => {
            let nodes = cluster_metrics(&topology, &health, &local_node_id, &store, &metrics).await;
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
            let route = command_route(&command, &topology, replication_factor);
            match topology.execute(command).await {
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
            let servers = managed_server_status(&managed_servers).await;
            write_json_response(&mut stream, 200, &json!({"servers": servers})).await?;
        }
        ("POST", "/api/servers/start") => {
            match start_managed_server(body, &managed_servers).await {
                Ok(server) => {
                    write_json_response(&mut stream, 201, &json!({"server": server})).await?
                }
                Err(error) => {
                    write_json_response(&mut stream, 400, &json!({"error": error})).await?
                }
            }
        }
        ("POST", "/api/servers/stop") => match stop_managed_server(body, &managed_servers).await {
            Ok(server) => write_json_response(&mut stream, 200, &json!({"server": server})).await?,
            Err(error) => write_json_response(&mut stream, 400, &json!({"error": error})).await?,
        },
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

async fn cluster_metrics(
    topology: &ClusterClient,
    health: &SharedHealth,
    local_node_id: &str,
    store: &SharedStore,
    metrics: &SharedMetrics,
) -> Vec<serde_json::Value> {
    let health = health.lock().await.clone();
    let local_store = store.lock().await;
    let local_metrics = metrics_payload(&local_store, metrics.snapshot());
    drop(local_store);
    let mut nodes = Vec::with_capacity(topology.nodes().len());
    for node in topology.nodes() {
        let node_health = health.get(&node.id).copied().unwrap_or(NodeHealth {
            failures: 0,
            state: NodeState::Starting,
        });
        let node_metrics = if node.id == local_node_id {
            Some(local_metrics.clone())
        } else {
            fetch_remote_metrics(&node.address).await
        };
        nodes.push(json!({
            "id": node.id,
            "address": node.address,
            "status": node_health.state.as_str(),
            "failure_count": node_health.failures,
            "metrics": node_metrics,
        }));
    }
    nodes
}

async fn fetch_remote_metrics(cache_address: &str) -> Option<serde_json::Value> {
    let dashboard_address = default_dashboard_addr(cache_address);
    let result = timeout(Duration::from_millis(500), async {
        let mut stream = TcpStream::connect(dashboard_address).await?;
        stream
            .write_all(b"GET /api/metrics HTTP/1.1\r\nHost: cachex\r\nConnection: close\r\n\r\n")
            .await?;
        let mut response = Vec::new();
        stream.read_to_end(&mut response).await?;
        let body = response
            .windows(4)
            .position(|window| window == b"\r\n\r\n")
            .map(|position| &response[position + 4..])
            .ok_or_else(|| std::io::Error::other("invalid metrics response"))?;
        serde_json::from_slice(body).map_err(std::io::Error::other)
    })
    .await;
    result.ok().and_then(Result::ok)
}

async fn managed_server_status(servers: &SharedManagedServers) -> Vec<serde_json::Value> {
    let mut servers = servers.lock().await;
    servers.retain(|_, server| server.child.try_wait().ok().flatten().is_none());
    servers
        .iter()
        .map(|(node_id, server)| {
            json!({
                "node_id": node_id,
                "pid": server.child.id(),
                "address": server.address,
                "dashboard_address": server.dashboard_address,
                "replication_factor": server.replication_factor,
                "nodes": server.nodes,
                "status": "running",
            })
        })
        .collect()
}

async fn start_managed_server(
    body: &str,
    servers: &SharedManagedServers,
) -> Result<serde_json::Value, String> {
    let payload: serde_json::Value =
        serde_json::from_str(body).map_err(|error| error.to_string())?;
    let node_id = required_text(&payload, "node_id")?.to_string();
    let address = required_text(&payload, "address")?.to_string();
    let dashboard_address = required_text(&payload, "dashboard_address")?.to_string();
    let aof_path = required_text(&payload, "aof_path")?.to_string();
    let nodes = required_text(&payload, "nodes")?;
    let partitioner = payload
        .get("partitioner")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("consistent");
    if partitioner_from_env(partitioner).is_err() {
        return Err("partitioner must be consistent or modulo".into());
    }
    let replication_factor = payload
        .get("replication_factor")
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(1)
        .clamp(1, 2);
    let capacity = payload
        .get("capacity")
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(DEFAULT_CAPACITY as u64);
    let heartbeat_interval_ms = payload
        .get("heartbeat_interval_ms")
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(1000);

    let mut parsed_nodes = parse_nodes(nodes).map_err(|error| error.to_string())?;
    if !parsed_nodes
        .iter()
        .any(|node| node.id == node_id && node.address == address)
    {
        return Err("nodes must include the selected node_id and address".into());
    }

    let mut servers = servers.lock().await;
    if servers.contains_key(&node_id) {
        return Err(format!("managed server '{node_id}' is already running"));
    }
    for (managed_id, server) in servers.iter() {
        if let Some(node) = parsed_nodes.iter().find(|node| node.id == *managed_id) {
            if node.address != server.address {
                return Err(format!(
                    "topology address for managed node '{managed_id}' must be {}",
                    server.address
                ));
            }
        } else {
            parsed_nodes.push(Node {
                id: managed_id.clone(),
                address: server.address.clone(),
            });
        }
    }
    let nodes_arg = parsed_nodes
        .iter()
        .map(|node| format!("{}={}", node.id, node.address))
        .collect::<Vec<_>>()
        .join(",");
    if replication_factor as usize > parsed_nodes.len() {
        return Err(format!(
            "replication factor {replication_factor} needs at least {replication_factor} nodes in the cluster topology (got {})",
            parsed_nodes.len()
        ));
    }
    for (label, address) in [
        ("cache", address.as_str()),
        ("dashboard", dashboard_address.as_str()),
    ] {
        let probe = TcpListener::bind(address).await.map_err(|error| {
            format!("cannot start {node_id}: {label} address {address} is unavailable: {error}")
        })?;
        drop(probe);
    }
    let executable = std::env::current_exe().map_err(|error| error.to_string())?;
    let mut child = ProcessCommand::new(executable)
        .args([
            "--node-id",
            &node_id,
            "--addr",
            &address,
            "--aof-path",
            &aof_path,
            "--dashboard-addr",
            &dashboard_address,
            "--nodes",
            &nodes_arg,
            "--partitioner",
            partitioner,
            "--replication-factor",
            &replication_factor.to_string(),
            "--capacity",
            &capacity.to_string(),
            "--heartbeat-interval-ms",
            &heartbeat_interval_ms.to_string(),
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .spawn()
        .map_err(|error| format!("failed to start server: {error}"))?;
    let pid = child.id();
    if let Err(error) = wait_for_server_ready(&mut child, &dashboard_address).await {
        let _ = child.kill();
        let _ = child.wait();
        return Err(error);
    }
    servers.insert(
        node_id.clone(),
        ManagedServer {
            child,
            address: address.clone(),
            dashboard_address: dashboard_address.clone(),
            replication_factor: replication_factor as usize,
            nodes: nodes_arg.clone(),
        },
    );
    Ok(json!({
        "node_id": node_id,
        "pid": pid,
        "address": address,
        "dashboard_address": dashboard_address,
        "replication_factor": replication_factor,
        "nodes": nodes_arg,
        "status": "starting",
    }))
}

async fn wait_for_server_ready(child: &mut Child, dashboard_address: &str) -> Result<(), String> {
    for _ in 0..30 {
        if let Some(status) = child
            .try_wait()
            .map_err(|error| format!("failed to check server startup: {error}"))?
        {
            return Err(format!(
                "server exited during startup ({status}); check for a cache or dashboard address conflict"
            ));
        }
        if let Ok(Ok(mut stream)) = timeout(
            Duration::from_millis(150),
            TcpStream::connect(dashboard_address),
        )
        .await
        {
            let _ = stream
                .write_all(b"GET /api/health HTTP/1.1\r\nHost: cachex\r\nConnection: close\r\n\r\n")
                .await;
            let mut response = Vec::new();
            if timeout(
                Duration::from_millis(150),
                stream.read_to_end(&mut response),
            )
            .await
            .is_ok()
                && response.starts_with(b"HTTP/1.1 200")
            {
                return Ok(());
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    Err("server did not become ready within 3 seconds".into())
}

async fn stop_managed_server(
    body: &str,
    servers: &SharedManagedServers,
) -> Result<serde_json::Value, String> {
    let payload: serde_json::Value =
        serde_json::from_str(body).map_err(|error| error.to_string())?;
    let node_id = required_text(&payload, "node_id")?;
    let mut servers = servers.lock().await;
    let mut server = servers
        .remove(node_id)
        .ok_or_else(|| format!("managed server '{node_id}' was not found"))?;
    server
        .child
        .kill()
        .map_err(|error| format!("failed to stop server '{node_id}': {error}"))?;
    let _ = server.child.wait();
    Ok(json!({"node_id": node_id, "status": "stopped"}))
}

fn required_text<'a>(payload: &'a serde_json::Value, field: &str) -> Result<&'a str, String> {
    payload
        .get(field)
        .and_then(serde_json::Value::as_str)
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| format!("{field} is required"))
}

fn command_route(
    command: &Command,
    topology: &ClusterClient,
    replication_factor: usize,
) -> serde_json::Value {
    let Some(key) = (match command {
        Command::Get { key } | Command::Set { key, .. } | Command::Delete { key } => Some(key),
        _ => None,
    }) else {
        return json!({});
    };
    let replicas = topology
        .replica_nodes_for_key(key, replication_factor)
        .iter()
        .map(|node| json!({"id": node.id, "address": node.address}))
        .collect::<Vec<_>>();
    let primary = replicas.first().cloned().unwrap_or_else(|| json!(null));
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
        204 => "No Content",
        400 => "Bad Request",
        404 => "Not Found",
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
        loop {
            ticker.tick().await;
            for node in topology.nodes() {
                let expected_node_id = node.id.clone();
                let result = timeout(Duration::from_millis((interval_ms / 2).max(100)), async {
                    let mut stream = TcpStream::connect(&node.address).await?;
                    write_framed(&mut stream, &Command::Info)
                        .await
                        .map_err(|e| std::io::Error::other(e.to_string()))?;
                    let response: Response = read_framed(&mut stream)
                        .await
                        .map_err(|e| std::io::Error::other(e.to_string()))?;
                    match response {
                        Response::Info { node_id, .. } if node_id == expected_node_id => Ok(()),
                        Response::Info { node_id, .. } => Err(std::io::Error::other(format!(
                            "expected node {}, received {}",
                            expected_node_id, node_id
                        ))),
                        _ => Err(std::io::Error::other(
                            "heartbeat returned an invalid response",
                        )),
                    }
                })
                .await;
                if !matches!(result, Ok(Ok(()))) {
                    let mut health = health.lock().await;
                    let entry = health.entry(node.id.clone()).or_insert(NodeHealth {
                        failures: 0,
                        state: NodeState::Starting,
                    });
                    entry.failures += 1;
                    if entry.failures == 1 {
                        entry.state = NodeState::Suspect;
                        eprintln!("heartbeat: node {} SUSPECT", node.id);
                    }
                    if entry.failures >= 3 && !matches!(entry.state, NodeState::Dead) {
                        entry.state = NodeState::Dead;
                        eprintln!("heartbeat: node {} DEAD", node.id);
                    }
                } else {
                    let mut health = health.lock().await;
                    let entry = health.entry(node.id.clone()).or_insert(NodeHealth {
                        failures: 0,
                        state: NodeState::Starting,
                    });
                    if !matches!(entry.state, NodeState::Starting | NodeState::Healthy) {
                        eprintln!("heartbeat: node {} RECOVERED", node.id);
                    }
                    *entry = NodeHealth {
                        failures: 0,
                        state: NodeState::Healthy,
                    };
                }
            }
        }
    });
}

async fn handle_connection(
    mut stream: TcpStream,
    peer: SocketAddr,
    store: SharedStore,
    topology: Arc<ClusterClient>,
    metrics: SharedMetrics,
    replication_factor: usize,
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
        let response = execute(command, &store, &topology, replication_factor).await;
        metrics.record(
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

async fn execute(
    command: Command,
    store: &SharedStore,
    topology: &ClusterClient,
    replication_factor: usize,
) -> Response {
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
                replication_factor,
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
                    replication_factor,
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

async fn replicate(
    topology: &ClusterClient,
    key: &str,
    replication_factor: usize,
    local_node_id: &str,
    command: Command,
) {
    for node in topology
        .replica_nodes_for_key(key, replication_factor)
        .into_iter()
        .filter(|node| node.id != local_node_id)
    {
        let result = timeout(Duration::from_secs(2), async {
            let mut stream = TcpStream::connect(&node.address).await?;
            write_framed(&mut stream, &command)
                .await
                .map_err(|e| std::io::Error::other(e.to_string()))?;
            let _: Response = read_framed(&mut stream)
                .await
                .map_err(|e| std::io::Error::other(e.to_string()))?;
            Ok::<(), std::io::Error>(())
        })
        .await;
        if result.is_err() {
            eprintln!("replication: failed to reach {}", node.id);
        }
    }
}
