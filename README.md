# Distributed Key-Value Store

A Java-based distributed key-value store that routes keys across multiple independent server processes using consistent hashing. Each node serves requests over TCP using Netty and persists its local data with an append-only log and periodic snapshots.

The repository includes a client library, an interactive command-line client, a local multi-node launcher, and tests for routing, networking, storage, and recovery behavior.

## Features

- **Consistent hashing:** Routes each key to a node using an MD5-based hash ring with 150 virtual nodes per physical node.
- **TCP client-server communication:** Uses Netty for framed request/response communication.
- **Key operations:** Supports `SET`, `GET`, `DELETE`, TTL-aware writes, expiry updates, and TTL queries.
- **Persistence:** Appends mutations to an append-only file (AOF). The `--appendfsync` server option chooses when it is flushed to disk:
  - `always` (default): a write is acknowledged only after an fsync covers it. Concurrent writes share fsyncs.
  - `everysec`: a write is acknowledged once the operating system has it, and the log is fsynced every second. A power or OS failure can lose about the last second of writes, or more on a slow disk.
  - `no`: a write is acknowledged once the operating system has it, and the operating system decides when to flush. A power or OS failure can lose everything not yet flushed, often around 30 seconds of writes on Linux defaults.
- **Snapshots and recovery:** Periodically writes snapshots, truncates log entries covered by a snapshot, and restores state from a snapshot plus subsequent AOF records at startup.
- **Crash recovery safeguards:** Handles incomplete trailing AOF records during replay.
- **Concurrent request handling:** Executes request handlers on a separate Netty executor group so disk operations do not block Netty I/O event-loop threads.
- **Interactive CLI:** Includes commands to inspect key ownership, write and read keys, test TTLs, and check key distribution across nodes.

## Architecture

```text
                  Interactive CLI
                        |
                        v
                  Cluster Client
                        |
             Consistent Hash Ring
              (150 virtual nodes)
                        |
             Routes each key to its
                 owning node
              /         |         \
             v          v          v
         Node n1      Node n2      Node n3
         :9001        :9002        :9003
             |          |          |
             v          v          v
          Netty TCP server on each node
                        |
                Command Handler
                        |
             Persistent Key-Value Store
                 /              \
                v                v
          In-memory store    AOF + snapshots
```

### Main modules

| Module | Responsibility |
| --- | --- |
| `common` | Shared data types and node information. |
| `core` | In-memory key-value store and core storage operations. |
| `persistence` | Append-only log, snapshots, replay, and crash-recovery support. |
| `network` | Netty TCP server/client, command framing, codecs, and request handling. |
| `server` | Server entry point that wires storage, persistence, and networking together. |
| `client` | Cluster client, consistent hash ring, and key-to-node routing. |
| `cli` | Interactive command-line interface for using and inspecting the cluster. |

### Request flow

1. The CLI passes a command and key to the cluster client.
2. The client hashes the key and finds the next node position on the consistent hash ring, wrapping around when necessary.
3. The client sends the request to that node over TCP.
4. The node decodes the request and executes it against its persistent key-value store.
5. For mutations, the operation is appended to the AOF, applied to the in-memory store, and acknowledged according to the `--appendfsync` policy.
6. The node sends a response to the client.

### Persistence and recovery

Each node has its own data directory. Mutations are recorded in an append-only log. Periodic snapshots capture the store state and a log sequence watermark; log records already represented in the snapshot can then be truncated. On startup, the node loads the latest snapshot and replays later log records to rebuild its state.

### Scope and limitations

This is a learning project demonstrating sharding, networked storage, and local durability. Consistent hashing determines where a key should be routed, but it does not replicate the key to other nodes. If a node is unavailable, keys assigned to that node are unavailable until it returns. Adding or removing nodes changes key ownership, but this project does not automatically migrate existing data to new owners. It does not implement consensus or automatic failover.

## Requirements

- JDK 21
- Bash and a Unix-like environment for `scripts/cluster.sh`
- Network access for the first Gradle build so dependencies can be downloaded

The repository includes the Gradle wrapper, so a separate Gradle installation is not required.

Check your Java version:

```bash
java -version
```

## Build

From the repository root:

```bash
chmod +x gradlew scripts/cluster.sh
./gradlew build
```

Run the test suite:

```bash
./gradlew test
```

Build the runnable server and CLI distributions:

```bash
./gradlew :server:installDist :cli:installDist
```

## Run a local three-node cluster

The helper script starts three local server processes on ports `9001`, `9002`, and `9003`. Each node stores its data separately under `/tmp/kv-cluster` by default.

Start all nodes:

```bash
scripts/cluster.sh start
```

Check their status:

```bash
scripts/cluster.sh status
```

Start the interactive CLI in another terminal:

```bash
./cli/build/install/cli/bin/cli
```

The CLI defaults to these nodes:

```text
n1=localhost:9001,n2=localhost:9002,n3=localhost:9003
```

### CLI examples

At the `kv>` prompt:

```text
set user:1 Akash
get user:1
where user:1
setex session:1 30 temporary
get session:1
ttl session:1
expire session:1 60
del user:1
help
exit
```

Values may contain spaces. `setex` accepts a TTL in seconds; `ttl` reports the remaining time in milliseconds. A missing key is displayed as `(nil)`.

To test distribution across the cluster and read the values back:

```text
fill 200 demo
check 200 demo
```

`where <key>` reports the node selected by the hash ring without making a network request.

### Cluster management

```bash
scripts/cluster.sh start       # Start all nodes
scripts/cluster.sh start 2     # Start node 2 only
scripts/cluster.sh stop        # Gracefully stop all nodes
scripts/cluster.sh stop 2      # Gracefully stop node 2
scripts/cluster.sh restart 2   # Restart node 2
scripts/cluster.sh status      # Show node status
scripts/cluster.sh logs 2      # Show recent logs for node 2
scripts/cluster.sh nodes       # Print the CLI node configuration
```

To simulate a hard crash of node 2:

```bash
scripts/cluster.sh kill 2
```

The client can report keys on an unavailable node as unreachable. Since data is not replicated, the cluster does not serve those keys from another node.

To remove the local cluster and **delete all stored node data**:

```bash
scripts/cluster.sh reset
```

Use `reset` only when you are comfortable deleting the local test data.

### Use a custom node list

The CLI accepts an explicit list of node IDs and addresses:

```bash
./cli/build/install/cli/bin/cli --nodes n1=localhost:9001,n2=localhost:9002
```

You can also set the `KV_NODES` environment variable:

```bash
export KV_NODES='n1=localhost:9001,n2=localhost:9002,n3=localhost:9003'
./cli/build/install/cli/bin/cli
```

Node IDs are part of the hash-ring calculation. Every client must use the same IDs for the same logical nodes; changing IDs changes key placement.

## Start a single server manually

After building the server distribution, run a server with a data directory and port:

```bash
./server/build/install/server/bin/server ./data/node1 9001
```

The optional third argument sets the snapshot interval in milliseconds. The default is `30000` (30 seconds):

```bash
./server/build/install/server/bin/server ./data/node1 9001 30000
```

Run each additional server with a different port and data directory. To use the cluster CLI, configure the matching node IDs and addresses with `--nodes` or `KV_NODES`.

## Project structure

```text
.
├── cli/          # Interactive CLI
├── client/       # Cluster client and consistent hashing
├── common/       # Shared data types
├── core/         # In-memory key-value store
├── network/      # Netty protocol, client, and server
├── persistence/  # AOF, snapshots, and recovery
├── server/       # Server entry point
├── scripts/      # Local cluster management script
├── build.gradle.kts
├── settings.gradle.kts
└── gradlew
```

## Testing

Run all module tests with:

```bash
./gradlew test
```

The tests cover key-value operations, consistent hashing, command codecs, client/server behavior, persistence, snapshot handling, and recovery. The persistence module also includes a crash-test harness and a shell script for repeated-kill testing.
