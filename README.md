# mini3-GOMs-virtual-node
Redis run in a stateless cluster with keys distributed across storage nodes 

## Failure model 
These are the following assumption for this project: 
1. Nodes, routers, and the coordinator do not crash
2. A router may be paused and then resume
3. No replication/ backup, only membership change
4. No perseistence and recovery 
5. One membership changes at a time

## How to set up and run 
### Prerequisites

- Rust (stable) with `cargo`.
- `bash`. On Windows use WSL (Ubuntu). Keep the repository inside the Linux file system (for example `~/mini3`) rather than under `/mnt/c`: builds are much faster and file permissions work.
- `redis-cli` (`sudo apt install redis-tools`).
- Optional: `redis-benchmark` (same package) and Python 3 with `matplotlib` for the experiments.

If you cloned the repository on Windows and the scripts fail with `bash\r: No such file or directory`, fix the line endings once:

```
sed -i 's/\r$//' scripts/*.sh
chmod +x scripts/*.sh
```

### Build

```
cargo build --release
```

This builds the programs in `target/release/`: `storage-node`, `coordinator`, `router`, `cluster-ctl`, `experiments` and `mrc-check`.

### Start a cluster

```
bash scripts/start-cluster.sh
```

This starts, all on `127.0.0.1`:

| Process | Port |
|---|---|
| storage nodes | 7001, 7002, 7003 |
| coordinator | 7000 |
| routers | 6379 and 6380 |

Logs and pid files go to `run/`. Stop everything with `bash scripts/stop-cluster.sh`.

Port 6379 is also the default Redis port. If you have a local Redis running, stop it first.

### Talk to it with `redis-cli`

Connect to either router. Both see the same data.

```
$ redis-cli -p 6379 SET name alice
OK
$ redis-cli -p 6380 GET name
"alice"
$ redis-cli -p 6379 RPUSH tasks a b c
(integer) 3
$ redis-cli -p 6379 LRANGE tasks 0 -1
1) "a"
2) "b"
3) "c"
$ redis-cli -p 6379 LLEN tasks
(integer) 3
$ redis-cli -p 6379 EXISTS name tasks nope
(integer) 2
```

`DBSIZE` is not forwarded by the router (a key count only makes sense per node); use `cluster-ctl status` instead. `SELECT 0` succeeds and any other database is an error.

You can also talk to a storage node directly. A node refuses keys it does not own:

```
$ redis-cli -p 7001 GET some-key-it-does-not-own
(error) MOVED 1
```

### `cluster-ctl`

`cluster-ctl` talks to the coordinator (default `127.0.0.1:7000`, or `--coordinator HOST:PORT`).

```
$ target/release/cluster-ctl status

epoch:                1
virtual nodes/node:   100
change in progress:   none

node            keys
--------------  ----
127.0.0.1:7001    60
127.0.0.1:7002    71
127.0.0.1:7003    71
--------------  ----
total            202
```

To add a node, first start a fresh, empty storage node, then add it. The command returns only when the change has finished:

```
$ target/release/storage-node --port 7004 &
$ target/release/cluster-ctl add-node 127.0.0.1:7004
OK 127.0.0.1:7004 added at epoch 2, 57 keys moved (fence 0 ms; writes to moving keys were held 1 ms: ...)
$ target/release/cluster-ctl status
```

To remove a node, which moves all of its keys to the others:

```
$ target/release/cluster-ctl remove-node 127.0.0.1:7001
OK 127.0.0.1:7001 removed at epoch 3, 39 keys moved
```

The removed node's process keeps running, empty, and now refuses every key (`MOVED 3`). Stop it yourself when you are done.

Notes:
- Use the same spelling for an address everywhere (`127.0.0.1:7004`, not `localhost:7004`): the ring hashes the address text.
- `add-node` is refused if the node is already in the cluster, cannot be reached, or already holds keys. `remove-node` is refused for an unknown node or for the last node. A refused change leaves the cluster exactly as it was.

### Run `mrc-check`

The easiest way is the script. It starts a cluster, runs the checker against both routers while nodes are added and removed and a router is paused, then stops everything:

```
bash scripts/run-check.sh --duration 60s --repeat --strict
```

Extra arguments go to `mrc-check`. A passing run ends with `safety checks: no violations found` and `PASS`. The history is written to `run/history.jsonl`.

The script gives the checker `--start-node scripts/start-node.sh` (starts a fresh empty node, ports 7101 and up), `--stop-node scripts/stop-node.sh`, `--ctl "target/release/cluster-ctl --coordinator 127.0.0.1:7000"`, and the router pid files for the pause step.

To run the checker **against a cluster you started yourself and change the membership by hand** (as on demo day), use an empty schedule and run `cluster-ctl` in another terminal on cue:

```
bash scripts/start-cluster.sh
target/release/mrc-check run \
  --router 127.0.0.1:6379 --router 127.0.0.1:6380 \
  --schedule "" --duration 120s --strict
# meanwhile, in another terminal:
target/release/storage-node --port 7004 &
target/release/cluster-ctl add-node 127.0.0.1:7004
target/release/cluster-ctl remove-node 127.0.0.1:7001
```

### Tests

```
cargo test --workspace --exclude mrc-check
```

### Experiments

```
bash scripts/run-experiments.sh        # everything, results in results/
```

or one at a time: `target/release/experiments balance`, `... movement`, `bash scripts/run-latency.sh`, `bash scripts/bench-router.sh`. Plots: `python3 scripts/plot.py`.

### Troubleshooting

| Symptom | Cause and fix |
|---|---|
| `port 7001 did not open` | An old process still holds the port. Run `bash scripts/stop-cluster.sh`, or `pkill storage-node` and try again. |
| `cannot reach the coordinator at 127.0.0.1:7000` | The cluster is not running. Start it. |
| `ERR node 127.0.0.1:700X unreachable` | That storage node is not running. Keys on it cannot be served. |
| `(error) MOVED n` from a node on 7001-7004 | Expected when you talk to a node directly about a key it does not own. Use a router. |
| `ERR unknown command 'dbsize'` from a router | Not forwarded by design. Use `cluster-ctl status`. |
| `ERR ... is not empty` on `add-node` | Add a freshly started node. |

---
## Architecture 
### Processes
Clients only communicate with router(s). Router(s), later forwards each request to storage nodes in which there is a single coordinator on the side. All of them are separate processes that talk over TCP using RESP2 including the messages between the coordinator and the storage nodes.

Following are the specific qualities/roles to each process:
1. Storage node -
2. Coordinator -
3. Router -
4. cluster_ctrl - 

### Inside the ring 
* A key's position is determined by with seed 0
* Each storage node is configured to have 100 virtual nodes
* Its virtual node *i* sits at
* The coordinator

### Storage node 
Every operation takes the lock once and never holds it across _(atomic operations). 

## Ownership 

### A paused router 

### Epoch

## Migration protocol
*Add-node* or *Remove-node* sequence is done using *FREEEZE-COPY-FLIP* strategy:
1. Check whether the new node is empty or not
2. i
3. write the keys
4. copy
5. flip
6. publish
7. The old copies are removed by *XDROP*
Later, _ was added to reduce the 
One lock per node is implemented _. A write is either refused immediately or in the copy.

This plan compared to use _ while _ less bottleneck 
## Testing 

### Multiple routers + freeze test


## Experiments

### Balance 
<img width="825" height="540" alt="image" src="https://github.com/user-attachments/assets/257fa9f9-60b8-4833-a2d5-0a8749d4f71b" />
Figure 1:

Between 1/10/100/1,000 virtual nodes 

### Movement 
<img width="825" height="540" alt="image" src="https://github.com/user-attachments/assets/96dfb4af-4487-4dbe-b17f-f0391c14fa58" />
Figure 2:

compared to the ideal *1/n* moving keys range while the rest are not affected 

### Latency during migration
<img width="1800" height="540" alt="image" src="https://github.com/user-attachments/assets/30a39c87-3f09-4328-923c-ff8c1f1fe4de" />
Figure 3: 


<img width="1800" height="540" alt="image" src="https://github.com/user-attachments/assets/24896538-9647-4078-ad05-21c3d5b2a2ea" />
Figure 4: 

There are 3 different latency checkings as following,  1) p50 average latency, 2) p99 tail latency and also 3) *max* latency for the single slowest request as another stall point measurement. Latency around *add-node* is measured when there are 1) 50,000 keys added and 2) 300,000 keys added.

### Router overhead 
The result shows that talking to *redis-cli* directly can significantly more 
requests (one percent for *Set* requests and ten percents for *Get* requests) and has lower latency, in contrast to _ through multipe routers from network

## AI assistant
### Latency load test
The first latency load test _. A client stucked on a frozen key which affects the speed of the other keys. No requests was finished during the migration at that time. 

The first initial plan The design was fine but it could be improved.
### First version of migration plan
Predicted plan of having parallel copying would cut the pause 3 times compared _. However, from the timing test of each phase showed that, __ because the cost was a per-key round trip instead of _ which was later fixed by batching.

## Limitations 
_ amount of write hold still grows when data moved
