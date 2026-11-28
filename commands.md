# CacheX Commands

These commands use command-line options, so they do not require exporting a
large set of environment variables. Run each foreground server in its own
PowerShell window.

## Build and test

```powershell
cargo build -p cachex-server -p cachex-cli
cargo test
```

## Single-node smoke test

Terminal 1:

```powershell
cargo run -p cachex-server -- --node-id node-1 --addr 127.0.0.1:7000 --aof-path single-node.aof --dashboard-addr 127.0.0.1:7600
```

Terminal 2:

```powershell
cargo run -p cachex-cli -- --addr 127.0.0.1:7000
```

Then enter these commands in the CacheX prompt:

```text
PING
SET name Alice
GET name
INFO
DELETE name
GET name
exit
```

Expected values include `PONG`, `VALUE Alice`, `OK`, and `(nil)` after the
delete.

## Start a cluster from the dashboard

Start the standalone supervisor from the repository root. If it already
manages a cluster, stop those members first or reuse their exact launch settings.

```powershell
cargo run -p cachex-server -- --manager-only --dashboard-addr 127.0.0.1:7600
```

In a separate terminal, run `npm run dev` from the `dashboard` directory.
Open `http://localhost:5173`, connect to `http://127.0.0.1:7600`, and open
**Server manager**. Set **Server count** to `4` and **Copies per key** to `3`,
then click **Start cluster**. With the default addresses, the supervisor starts
`node-1` through `node-4` on TCP ports 7000–7003 and dashboard ports 8000–8003.
It gives all four processes the same ordered topology and writes a separate AOF
for each node under `cachex-cluster/`.

Connect the CLI using the same topology, partitioner, and copy count.

```powershell
cargo run -p cachex-cli -- --nodes "node-1=127.0.0.1:7000,node-2=127.0.0.1:7001,node-3=127.0.0.1:7002,node-4=127.0.0.1:7003" --partitioner consistent --replication-factor 3
```

Use **Stop** next to a managed server to take it offline. Submit the same
cluster settings again to restart stopped members with their existing AOFs.
The configured topology stays fixed during a run. Restarted members recover
their own persisted data. They receive new mutations once they are back online.
Use a separate data directory for a different topology or partitioner.

## Start cluster members manually

Use the same ordered `--nodes` list, partitioner, and replication factor for every
server and cluster client. The factor counts the primary copy and can be any
integer from `1` through the number of servers. Start one process per member
with a unique address and AOF path. This example uses two servers and two copies.

Terminal 1, node A:

```powershell
cargo run -p cachex-server -- `
  --node-id node-a `
  --addr 127.0.0.1:7001 `
  --aof-path node-a.aof `
  --dashboard-addr 127.0.0.1:7601 `
  --nodes "node-a=127.0.0.1:7001,node-b=127.0.0.1:7002" `
  --partitioner consistent `
  --replication-factor 2
```

Terminal 2, node B:

```powershell
cargo run -p cachex-server -- `
  --node-id node-b `
  --addr 127.0.0.1:7002 `
  --aof-path node-b.aof `
  --dashboard-addr 127.0.0.1:7602 `
  --nodes "node-a=127.0.0.1:7001,node-b=127.0.0.1:7002" `
  --partitioner consistent `
  --replication-factor 2
```

Terminal 3, client:

```powershell
cargo run -p cachex-cli -- `
  --nodes "node-a=127.0.0.1:7001,node-b=127.0.0.1:7002" `
  --partitioner consistent `
  --replication-factor 2
```

Run:

```text
PING
SET replicated hello
GET replicated
SET counter one
GET counter
```

## React dashboard

From the `dashboard` directory, install the frontend dependencies once and
start the Vite development server:

```powershell
cd dashboard
npm install
npm run dev
```

Open `http://localhost:5173`. For the two-node commands above, enter
`http://127.0.0.1:7601` in the dashboard API field and click **Connect**.
The dashboard reads live overview data from the selected node and can issue
GET, SET, and DELETE operations through `/api/command`.

### Start one server from the dashboard

With **Server count** set to `1`, the manager can launch a standalone server
or start an offline member of a previously configured cluster. To start a
cluster member, enter the shared ordered topology and the member's own
addresses and AOF path.

Keep the supervisor bound to a local address. Its dashboard API remains
available when all cache servers are stopped.

## Failure detection and rerouting

While both servers are running, set a value:

```text
SET failover before-failure
GET failover
```

Stop either server with `Ctrl+C`. Keep the client configured with both nodes,
then run:

```text
GET failover
SET after-failure works
GET after-failure
```

The existing value should remain available and the new write should succeed
through the surviving replica. The surviving server should log `SUSPECT` and
then `DEAD` for the stopped node. Restart the stopped server with its original
command and wait for a `RECOVERED` heartbeat message.

## Replication factor 1

Run both servers with:

```text
--replication-factor 1
```

This stores data only on the primary. Heartbeats and failure detection still
run, but a key that existed only on a failed primary is not expected to be
available on another node.

## Optional heartbeat tuning

Heartbeat probes run every second by default. To reduce console activity:

```powershell
cargo run -p cachex-server -- ... --heartbeat-interval-ms 5000
```

## Help

```powershell
cargo run -p cachex-server -- --help
cargo run -p cachex-cli -- --help
```
