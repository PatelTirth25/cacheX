use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command as ProcessCommand};
use std::time::Duration;

use cachex_client::{ClusterClient, PartitionerKind, parse_nodes};
use cachex_protocol::{Command, Response, read_framed, write_framed};
use serde_json::{Value, json};

const NODE_COUNT: usize = 4;
const IO_TIMEOUT: Duration = Duration::from_secs(5);

fn reserve_ports(count: usize) -> Vec<TcpListener> {
    loop {
        let first = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = first.local_addr().unwrap().port();
        if port.checked_add((count - 1) as u16).is_some()
            && let Ok(remaining) = (1..count)
                .map(|offset| TcpListener::bind(("127.0.0.1", port + offset as u16)))
                .collect::<std::io::Result<Vec<_>>>()
        {
            return std::iter::once(first).chain(remaining).collect();
        }
    }
}

struct Supervisor {
    child: Child,
    address: String,
    workdir: PathBuf,
}

impl Supervisor {
    fn start(listener: TcpListener) -> Self {
        let address = listener.local_addr().unwrap().to_string();
        let workdir = std::env::temp_dir().join(format!(
            "cachex-cluster-test-{}-{}",
            std::process::id(),
            listener.local_addr().unwrap().port()
        ));
        std::fs::create_dir(&workdir).unwrap();
        drop(listener);
        let child = ProcessCommand::new(env!("CARGO_BIN_EXE_cachex-server"))
            .args(["--manager-only", "--dashboard-addr", &address])
            .env("TOKIO_WORKER_THREADS", "2")
            .current_dir(&workdir)
            .spawn()
            .unwrap();
        let supervisor = Self {
            child,
            address,
            workdir,
        };
        for _ in 0..50 {
            if http(&supervisor.address, "GET", "/api/health", "").is_ok() {
                return supervisor;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        panic!("supervisor did not start");
    }

    fn request(&self, path: &str, payload: Value, expected_status: u16) -> Value {
        let (status, response) = http(&self.address, "POST", path, &payload.to_string()).unwrap();
        assert_eq!(status, expected_status, "{response}");
        response
    }
}

impl Drop for Supervisor {
    fn drop(&mut self) {
        for index in 1..=NODE_COUNT {
            let request = json!({"node_id": format!("node-{index}")});
            let _ = http(
                &self.address,
                "POST",
                "/api/servers/stop",
                &request.to_string(),
            );
        }
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_dir_all(&self.workdir);
    }
}

fn http(address: &str, method: &str, path: &str, body: &str) -> std::io::Result<(u16, Value)> {
    let mut stream = TcpStream::connect(address)?;
    stream.set_read_timeout(Some(IO_TIMEOUT))?;
    stream.set_write_timeout(Some(IO_TIMEOUT))?;
    write!(
        stream,
        "{method} {path} HTTP/1.1\r\nHost: cachex\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )?;
    let mut response = String::new();
    stream.read_to_string(&mut response)?;
    let (headers, body) = response.split_once("\r\n\r\n").unwrap();
    let status = headers.split_whitespace().nth(1).unwrap().parse().unwrap();
    Ok((status, serde_json::from_str(body).unwrap()))
}

async fn get_direct(address: &str, key: &str) -> Response {
    tokio::time::timeout(IO_TIMEOUT, async {
        let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
        write_framed(&mut stream, &Command::Get { key: key.into() })
            .await
            .unwrap();
        read_framed(&mut stream).await.unwrap()
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn supervisor_launches_four_servers_and_client_fails_over_to_last_copy() {
    let cache_ports = reserve_ports(NODE_COUNT);
    let mut dashboard_ports = reserve_ports(NODE_COUNT);
    let supervisor = Supervisor::start(reserve_ports(1).remove(0));
    let cache_address = cache_ports[0].local_addr().unwrap().to_string();
    let dashboard_address = dashboard_ports[0].local_addr().unwrap().to_string();
    let mut launch = json!({
        "server_count": NODE_COUNT,
        "address": cache_address,
        "dashboard_address": dashboard_address,
        "data_dir": "cluster",
        "partitioner": "modulo",
        "replication_factor": NODE_COUNT + 1,
    });
    let launch_path = "/api/servers/start-cluster";
    let error = supervisor.request(launch_path, launch.clone(), 400);
    assert!(
        error["error"]
            .as_str()
            .unwrap()
            .contains("replication factor")
    );

    launch["replication_factor"] = json!(NODE_COUNT);
    drop(cache_ports);
    let blocked_port = dashboard_ports.pop().unwrap();
    drop(dashboard_ports);
    // A port collision at the end of the plan must leave every server stopped.
    let error = supervisor.request(launch_path, launch.clone(), 400);
    assert!(error["error"].as_str().unwrap().contains("unavailable"));
    let (_, status) = http(&supervisor.address, "GET", "/api/servers", "").unwrap();
    assert_eq!(status["servers"], json!([]));
    drop(blocked_port);

    let started = supervisor.request(launch_path, launch.clone(), 201);
    let mut different_factor = launch.clone();
    different_factor["replication_factor"] = json!(NODE_COUNT - 1);
    let error = supervisor.request(launch_path, different_factor, 400);
    assert!(
        error["error"]
            .as_str()
            .unwrap()
            .contains("same ordered topology")
    );

    let servers = started["servers"].as_array().unwrap();
    assert_eq!(servers.len(), NODE_COUNT);
    let topology = servers[0]["nodes"].as_str().unwrap();
    for server in servers {
        assert_eq!(server["nodes"], topology);
        assert_eq!(server["partitioner"], "modulo");
        assert_eq!(server["capacity"], 10_000);
        assert_eq!(server["heartbeat_interval_ms"], 1_000);
        assert!(
            server["aof_path"]
                .as_str()
                .is_some_and(|path| path.ends_with(".aof"))
        );
        let address = server["dashboard_address"].as_str().unwrap();
        let (_, overview) = http(address, "GET", "/api/overview", "").unwrap();
        assert_eq!(overview["nodes"].as_array().unwrap().len(), NODE_COUNT);
        assert_eq!(overview["replication_factor"], NODE_COUNT);
    }
    let nodes = parse_nodes(topology).unwrap();
    let client =
        ClusterClient::new_with_replication_factor(nodes, PartitionerKind::Modulo, NODE_COUNT)
            .unwrap();
    let key = (0..)
        .map(|i| format!("retained-{i}"))
        .find(|key| client.node_for_key(key).id == "node-1")
        .unwrap();
    let value = b"four copies".to_vec();
    let get = Command::Get { key: key.clone() };
    let payload = json!({"operation": "SET", "key": key, "value": "four copies"});
    let (status, command) = http(
        servers[0]["dashboard_address"].as_str().unwrap(),
        "POST",
        "/api/command",
        &payload.to_string(),
    )
    .unwrap();
    assert_eq!(status, 200);
    assert_eq!(command["response"], "Ok");
    assert_eq!(command["route"]["primary"]["id"], "node-1");
    assert_eq!(
        command["route"]["replicas"].as_array().unwrap().len(),
        NODE_COUNT - 1
    );

    let set = Command::Set {
        key: "deleted".into(),
        value: value.clone(),
        ttl_secs: None,
    };
    assert_eq!(client.execute(set).await.unwrap(), Response::Ok);
    assert_eq!(
        client
            .execute(Command::Delete {
                key: "deleted".into()
            })
            .await
            .unwrap(),
        Response::Ok
    );
    for node in client.nodes() {
        assert_eq!(
            get_direct(&node.address, &key).await,
            Response::Value(Some(value.clone()))
        );
        assert_eq!(
            get_direct(&node.address, "deleted").await,
            Response::Value(None)
        );
    }

    let surviving = servers
        .iter()
        .find(|server| server["node_id"] == "node-4")
        .unwrap();
    for index in 1..NODE_COUNT {
        supervisor.request(
            "/api/servers/stop",
            json!({"node_id": format!("node-{index}")}),
            200,
        );
    }
    assert_eq!(
        client.execute(get).await.unwrap(),
        Response::Value(Some(value.clone()))
    );

    let resumed = supervisor.request(launch_path, launch, 201);
    let servers = resumed["servers"].as_array().unwrap();
    assert_eq!(servers.len(), NODE_COUNT);
    let still_running = servers
        .iter()
        .find(|server| server["node_id"] == "node-4")
        .unwrap();
    assert_eq!(still_running["pid"], surviving["pid"]);
    for node in client.nodes() {
        assert_eq!(
            get_direct(&node.address, &key).await,
            Response::Value(Some(value.clone()))
        );
    }
}
