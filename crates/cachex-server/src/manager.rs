use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use cachex_client::{
    Node, PartitionerKind, parse_nodes, partitioner_from_env, validate_replication_factor,
};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::process::{Child, Command};
use tokio::sync::Mutex;
use tokio::task::JoinSet;
use tokio::time::timeout;

use super::{DEFAULT_CAPACITY, get_http_json};

pub type SharedManagedServers = Arc<Mutex<HashMap<String, ManagedServer>>>;

#[derive(PartialEq, Eq)]
pub struct ClusterConfig {
    pub nodes: Vec<Node>,
    pub partitioner: PartitionerKind,
    pub replication_factor: usize,
}

impl ClusterConfig {
    fn nodes_arg(&self) -> String {
        self.nodes
            .iter()
            .map(|node| format!("{}={}", node.id, node.address))
            .collect::<Vec<_>>()
            .join(",")
    }
}

#[derive(PartialEq, Eq)]
pub struct ServerConfig {
    pub node_id: String,
    pub address: String,
    pub dashboard_address: String,
    pub aof_path: String,
    pub cluster: Arc<ClusterConfig>,
    pub capacity: usize,
    pub heartbeat_interval_ms: u64,
}

pub struct ManagedServer {
    config: ServerConfig,
    aof_path: PathBuf,
    child: Child,
}

impl ManagedServer {
    fn status(&self) -> Value {
        json!({
            "node_id": self.config.node_id,
            "pid": self.child.id(),
            "address": self.config.address,
            "dashboard_address": self.config.dashboard_address,
            "aof_path": self.config.aof_path,
            "partitioner": self.config.cluster.partitioner.as_str(),
            "replication_factor": self.config.cluster.replication_factor,
            "capacity": self.config.capacity,
            "heartbeat_interval_ms": self.config.heartbeat_interval_ms,
            "nodes": self.config.cluster.nodes_arg(),
            "status": "running",
        })
    }
}

#[derive(Deserialize)]
struct ServerRequest {
    node_id: String,
    address: String,
    dashboard_address: String,
    aof_path: String,
    nodes: String,
    #[serde(flatten)]
    options: LaunchOptions,
}

#[derive(Deserialize)]
struct ClusterRequest {
    server_count: usize,
    address: SocketAddr,
    dashboard_address: SocketAddr,
    data_dir: String,
    #[serde(flatten)]
    options: LaunchOptions,
}

#[derive(Deserialize)]
#[serde(default)]
struct LaunchOptions {
    partitioner: String,
    replication_factor: usize,
    capacity: usize,
    heartbeat_interval_ms: u64,
}

impl Default for LaunchOptions {
    fn default() -> Self {
        Self {
            partitioner: "consistent".into(),
            replication_factor: 1,
            capacity: DEFAULT_CAPACITY,
            heartbeat_interval_ms: 1000,
        }
    }
}

impl LaunchOptions {
    fn cluster(&self, nodes: Vec<Node>) -> Result<Arc<ClusterConfig>, String> {
        if self.capacity == 0 || self.heartbeat_interval_ms == 0 {
            return Err("capacity and heartbeat interval must be positive".into());
        }
        validate_replication_factor(self.replication_factor, nodes.len())
            .map_err(|error| error.to_string())?;
        Ok(Arc::new(ClusterConfig {
            nodes,
            partitioner: partitioner_from_env(&self.partitioner)
                .map_err(|error| error.to_string())?,
            replication_factor: self.replication_factor,
        }))
    }

    fn server(
        &self,
        node: Node,
        dashboard_address: String,
        aof_path: String,
        cluster: Arc<ClusterConfig>,
    ) -> ServerConfig {
        ServerConfig {
            node_id: node.id,
            address: node.address,
            dashboard_address,
            aof_path,
            cluster,
            capacity: self.capacity,
            heartbeat_interval_ms: self.heartbeat_interval_ms,
        }
    }
}

pub async fn start_server(
    body: &str,
    servers: &SharedManagedServers,
    local: Option<&ServerConfig>,
) -> Result<Value, String> {
    let request: ServerRequest = serde_json::from_str(body).map_err(|error| error.to_string())?;
    let node = Node {
        id: request.node_id.trim().into(),
        address: request.address.trim().into(),
    };
    let nodes = parse_nodes(&request.nodes).map_err(|error| error.to_string())?;
    if !nodes.contains(&node) {
        return Err("nodes must include the selected node ID and cache address".into());
    }
    let cluster = request.options.cluster(nodes)?;
    let config = request
        .options
        .server(node, request.dashboard_address, request.aof_path, cluster);
    let mut started = launch(vec![config], servers, local, false).await?;
    Ok(started.remove(0))
}

pub async fn start_cluster(
    body: &str,
    servers: &SharedManagedServers,
    local: Option<&ServerConfig>,
) -> Result<Vec<Value>, String> {
    let request: ClusterRequest = serde_json::from_str(body).map_err(|error| error.to_string())?;
    let count = request.server_count;
    let offset = count
        .checked_sub(1)
        .ok_or("server count must be positive")?;
    // Check both ranges before allocating or starting any processes.
    offset_address(request.address, offset)?;
    offset_address(request.dashboard_address, offset)?;
    let nodes = (0..count)
        .map(|index| {
            Ok(Node {
                id: format!("node-{}", index + 1),
                address: offset_address(request.address, index)?.to_string(),
            })
        })
        .collect::<Result<Vec<_>, String>>()?;
    let cluster = request.options.cluster(nodes)?;
    if request.data_dir.trim().is_empty() {
        return Err("data directory is required".into());
    }
    let data_dir = Path::new(&request.data_dir);
    std::fs::create_dir_all(data_dir)
        .map_err(|error| format!("cannot create data directory: {error}"))?;
    let configs = cluster
        .nodes
        .iter()
        .enumerate()
        .map(|(index, node)| {
            Ok(request.options.server(
                node.clone(),
                offset_address(request.dashboard_address, index)?.to_string(),
                data_dir
                    .join(format!("{}.aof", node.id))
                    .to_string_lossy()
                    .into_owned(),
                Arc::clone(&cluster),
            ))
        })
        .collect::<Result<Vec<_>, String>>()?;
    launch(configs, servers, local, true).await
}

fn offset_address(base: SocketAddr, offset: usize) -> Result<SocketAddr, String> {
    let port = u16::try_from(offset)
        .ok()
        .and_then(|offset| base.port().checked_add(offset));
    match port {
        Some(port) if base.port() != 0 => {
            let mut address = base;
            address.set_port(port);
            Ok(address)
        }
        _ => Err(format!(
            "the requested server count does not fit the port range starting at {base}"
        )),
    }
}

async fn launch(
    configs: Vec<ServerConfig>,
    servers: &SharedManagedServers,
    local: Option<&ServerConfig>,
    resume: bool,
) -> Result<Vec<Value>, String> {
    let cluster = &configs[0].cluster;
    let mut servers = servers.lock().await;
    reap_exited(&mut servers);
    if local
        .into_iter()
        .chain(servers.values().map(|server| &server.config))
        .any(|config| config.cluster != *cluster)
    {
        return Err(
            "every server must use the same ordered topology, partitioner, and replication factor"
                .into(),
        );
    }

    let mut aof_paths: HashSet<_> = servers
        .values()
        .map(|server| server.aof_path.clone())
        .collect();
    if let Some(local) = local {
        aof_paths.insert(normalize_aof_path(&local.aof_path)?);
    }
    let mut ports = Vec::new();
    let mut pending = Vec::new();
    let mut statuses = Vec::new();
    for config in configs {
        if let Some(server) = servers.get(&config.node_id) {
            if resume && config == server.config {
                statuses.push(server.status());
                continue;
            }
            return Err(format!(
                "managed server '{}' is already running",
                config.node_id
            ));
        }
        let aof_path = normalize_aof_path(&config.aof_path)?;
        if !aof_paths.insert(aof_path.clone()) {
            return Err(format!("AOF path is already in use: {}", config.aof_path));
        }
        for (label, address) in [
            ("cache", &config.address),
            ("dashboard", &config.dashboard_address),
        ] {
            if address
                .rsplit_once(':')
                .is_some_and(|(_, port)| port.trim() == "0")
            {
                return Err(format!("{label} address must have a nonzero port"));
            }
            let listener = TcpListener::bind(address).await.map_err(|error| {
                format!(
                    "cannot start {}: {label} address {address} is unavailable: {error}",
                    config.node_id
                )
            })?;
            ports.push(listener);
        }
        pending.push((config, aof_path));
    }
    // Keep all addresses reserved through validation to catch collisions within the request.
    drop(ports);

    let executable = std::env::current_exe().map_err(|error| error.to_string())?;
    let mut startup = JoinSet::new();
    for (config, aof_path) in pending {
        let child = spawn(&executable, &config)
            .map_err(|error| format!("failed to start {}: {error}", config.node_id))?;
        startup.spawn(async move {
            let mut server = ManagedServer {
                config,
                aof_path,
                child,
            };
            wait_for_server_ready(&mut server).await?;
            Ok::<_, String>(server)
        });
    }
    // Commit only after all children are ready. On failure, kill_on_drop rolls back this launch.
    let mut started = Vec::new();
    while let Some(result) = startup.join_next().await {
        started.push(result.map_err(|error| error.to_string())??);
    }
    for server in started {
        statuses.push(server.status());
        servers.insert(server.config.node_id.clone(), server);
    }
    Ok(statuses)
}

fn normalize_aof_path(path: &str) -> Result<PathBuf, String> {
    let path = Path::new(path);
    let normalize = || -> std::io::Result<PathBuf> {
        let name = path
            .file_name()
            .ok_or_else(|| std::io::Error::other("a file name is required"))?;
        if path.exists() {
            if !path.is_file() {
                return Err(std::io::Error::other("expected a regular file"));
            }
            return path.canonicalize();
        }
        let parent = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        Ok(parent.canonicalize()?.join(name))
    };
    normalize().map_err(|error| format!("invalid AOF path {}: {error}", path.display()))
}

fn spawn(executable: &Path, config: &ServerConfig) -> std::io::Result<Child> {
    let mut command = Command::new(executable);
    command
        .args([
            "--node-id",
            &config.node_id,
            "--addr",
            &config.address,
            "--aof-path",
            &config.aof_path,
            "--dashboard-addr",
            &config.dashboard_address,
            "--nodes",
            &config.cluster.nodes_arg(),
            "--partitioner",
            config.cluster.partitioner.as_str(),
            "--replication-factor",
            &config.cluster.replication_factor.to_string(),
            "--capacity",
            &config.capacity.to_string(),
            "--heartbeat-interval-ms",
            &config.heartbeat_interval_ms.to_string(),
        ])
        .stdin(Stdio::null())
        .kill_on_drop(true);
    if std::env::var_os("TOKIO_WORKER_THREADS").is_none() {
        command.env("TOKIO_WORKER_THREADS", "2");
    }
    command.spawn()
}

async fn wait_for_server_ready(server: &mut ManagedServer) -> Result<(), String> {
    let id = &server.config.node_id;
    let address = &server.config.dashboard_address;
    let pid = json!(server.child.id());
    timeout(Duration::from_secs(3), async {
        loop {
            if let Some(status) = server.child.try_wait().map_err(|error| error.to_string())? {
                return Err(format!("{id} exited during startup ({status})"));
            }
            if get_http_json(address, "/api/health")
                .await
                .is_some_and(|health| health["pid"] == pid)
            {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .map_err(|_| format!("{id} did not become ready within 3 seconds"))?
}

fn reap_exited(servers: &mut HashMap<String, ManagedServer>) {
    servers.retain(|_, server| !matches!(server.child.try_wait(), Ok(Some(_))));
}

pub async fn statuses(servers: &SharedManagedServers) -> Vec<Value> {
    let mut servers = servers.lock().await;
    reap_exited(&mut servers);
    let mut running: Vec<_> = servers.values().collect();
    running.sort_by(|left, right| left.config.node_id.cmp(&right.config.node_id));
    running.into_iter().map(ManagedServer::status).collect()
}

pub async fn stop(body: &str, servers: &SharedManagedServers) -> Result<Value, String> {
    #[derive(Deserialize)]
    struct StopRequest {
        node_id: String,
    }
    let StopRequest { node_id } = serde_json::from_str(body).map_err(|error| error.to_string())?;
    let mut servers = servers.lock().await;
    let server = servers
        .get_mut(&node_id)
        .ok_or_else(|| format!("managed server '{node_id}' was not found"))?;
    server
        .child
        .kill()
        .await
        .map_err(|error| format!("failed to stop server '{node_id}': {error}"))?;
    servers.remove(&node_id);
    Ok(json!({"node_id": node_id, "status": "stopped"}))
}

pub async fn shutdown(servers: &SharedManagedServers) {
    let mut servers = servers.lock().await;
    for server in servers.values_mut() {
        let _ = server.child.start_kill();
    }
    for (_, mut server) in servers.drain() {
        let _ = server.child.wait().await;
    }
}
