# mini3-GOMs-virtual-node
Redis run in a stateless cluster with keys distributed across storage nodes 

## Section 1: Failure model 
These are the following assumption for this project: 
1. Nodes, routers, and the coordinator do not crash
2. A router may be paused and then resume
3. No replication/ backup, only membership change
4. No perseistence and recovery 
5. One membership changes at a time

## Section 2: How to set up and run 
### 2.1 Prerequisites

- Rust `cargo`.
- `bash`
- `redis-cli` 
- Optional: `redis-benchmark` and Python 3 with `matplotlib` for the experiments.

### 2.2 Build

```
cargo build --release
```

### 2.3 Start a cluster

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

Port 6379 as the same default Redis port. 

### 2.4 Talk to router with `redis-cli`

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

You can also talk to a storage node directly. A node refuses keys it does not own:

```
$ redis-cli -p 7001 GET some-key-it-does-not-own
(error) MOVED 1
```

### 2.5 `cluster-ctl`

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

To add a node, first start a new empty storage node, then add it. The command returns only when the change has finished:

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

In the following, the removed node's process keeps running, empty, and now refuses every key (`MOVED 3`). The process can be stopped once you are done.

Some conditions:
-  the ring hashes the address text everytime (`127.0.0.1:7004`), cannot use 'localhost'.
- `add-node` is refused if the node is already in the cluster, cannot be reached, or already holds keys.
-  `remove-node` is refused for an unknown node or for the last node. 

### 2.6 Run `mrc-check`

The easiest way is the script. It starts a cluster, runs the checker against both routers while nodes are added and removed and a router is paused, then stops everything:

```
bash scripts/run-check.sh --duration 60s --repeat --strict
```

Extra arguments go to `mrc-check`. A passing run ends with `safety checks: no violations found` and `PASS`. The history is written to `run/history.jsonl`.

The script gives the checker `--start-node scripts/start-node.sh` (starts a fresh empty node, ports 7101 and up), `--stop-node scripts/stop-node.sh`, `--ctl "target/release/cluster-ctl --coordinator 127.0.0.1:7000"`, and the router pid files for the pause step.

To run the checker **against a cluster you started yourself and change the membership by hand**, use an empty schedule and run `cluster-ctl` in another terminal:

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

### 2.7 Tests

```
cargo test --workspace --exclude mrc-check
```

### 2.8 Experiments

```
bash scripts/run-experiments.sh        # everything, results in results/
```

or one at a time: `target/release/experiments balance`, `... movement`, `bash scripts/run-latency.sh`, `bash scripts/bench-router.sh`. Plots: `python3 scripts/plot.py`.

### 2.9 Troubleshooting

| Symptom | Cause and fix |
|---|---|
| `port 7001 did not open` | An old process still holds the port. Run `bash scripts/stop-cluster.sh`, or `pkill storage-node` and try again. |
| `cannot reach the coordinator at 127.0.0.1:7000` | The cluster is not running. Start it. |
| `ERR node 127.0.0.1:700X unreachable` | That storage node is not running. Keys on it cannot be served. |
| `(error) MOVED n` from a node on 7001-7004 | Expected when you talk to a node directly about a key it does not own. Use a router. |
| `ERR unknown command 'dbsize'` from a router | Not forwarded by design. Use `cluster-ctl status`. |
| `ERR ... is not empty` on `add-node` | Add a freshly started node. |

---
## Section 3: Architecture 
### 3.1 Processes
Clients only communicate with router(s). Router(s), later forwards each request to storage nodes in which there is a single coordinator on the side. All of them are separate processes that talk over TCP using RESP2 including the messages between the coordinator and the storage nodes.


```
                    ┌────────────┐
   redis-cli  ───►  │  router    │ ─┐
   mrc-check  ───►  │ (6379,     │  │  forwards each command to the
                    │  6380)     │  │  node that owns the key
                    └─────┬──────┘  ▼
                          │      ┌─────────┐ ┌─────────┐ ┌─────────┐
          asks for the    │      │ storage │ │ storage │ │ storage │ ...
          ring (RING)     │      │  7001   │ │  7002   │ │  7003   │
                          ▼      └─────────┘ └─────────┘ └─────────┘
                    ┌────────────┐     ▲
   cluster-ctl ───► │coordinator │ ────┘  installs rings, freezes, copies keys
                    │   (7000)   │        (internal X... commands)
                    └────────────┘
```

Following are the specific qualities/roles to each process:
1. Storage node - holds the data for only keys it owns. It does not hold any information from other nodes
2. Coordinator - Single authority over membership. It contains the nodes list and the epoch data. Answers `RING` and `STATUS`, and runs `ADDNODE` and `REMOVENODE`.
3. Router - fetches the ring from the coordinator, and forwards to the corresponding storage-node. Also hides refusal and migration processes from the client.
4. cluster-ctl - Command-line client of the coordinator: `status`, `add-node`, `remove-node`.

### 3.2 Inside the ring & epoch number

* Each storage node is configured to have 100 virtual nodes as default number. However, it can be configured with `--vnodes`.
* Its virtual node *i* sits at sits at `xxh3_64("<addr>#<i>")`.
* The coordinator never sends the positions: it sends `[epoch, vnodes, node, node, ...]` and every router and storage node builds the identical ring
* The epoch version number starts from 1

### 3.3 List of clients' commands and how router handles it 
| Command | What the router does |
|---|---|
| `PING`, `SELECT 0` | Answered by the router. |
| `GET`, `SET`, `LPUSH`, `RPUSH`, `LRANGE`, `LLEN` | Sent to the owner of the key. The reply is passed back unchanged. |
| `EXISTS k1 k2 ...` | Keys are grouped by owner, one `EXISTS` goes to each owner, and the integer replies are added up. |
| anything else | `ERR unknown command`. |

### 3.4 List of coordinator-only commands and what they do

| Command | Purpose |
|---|---|
| `XEPOCH` | Reply with the epoch of the ring installed. |
| `XRING epoch me vnodes node...` | Install the ring for `epoch`. Refused if older than the current epoch. Ends any freeze at or below that epoch. |
| `XFREEZE epoch vnodes node...` | Record the pending ring: from now on, writes to the keys it takes away from this node get `TRYAGAIN`. |
| `XUNFREEZE` | Cancel a freeze (used when a change is abandoned). |
| `XDUMP` | Reply with a copy of the frozen keys (owned now, owned by someone else after the move). |
| `XLOAD key s value` / `XLOAD key l item...` | Store a moved key, replacing whatever was there. |
| `XDROP` | Delete the keys this node no longer owns. |
| `XFLUSH` | Delete everything (cleanup of a new node after an aborted add). |

## Section 4: Ownership 
### 4.1 Who holds which information

| Party | What it knows | When it learns |
|---|---|---|
| **Coordinator** | The current node list and epoch (the truth). | It is the only one that changes them, at the end of a membership change. |
| **Storage node** | The epoch and ring it was last given, and during a move the pending ring. | From `XRING` and `XFREEZE`, sent by the coordinator. |
| **Router** | A cached ring and its epoch. May be old. | At startup, and after a node answers `MOVED`. |
| **Client** | Nothing about the cluster. | Never. |

Note that: Routers can be wrong, so **storage nodes decide**. 

### 4.2 Refusals

A node that has already been given the ring will check every key command forwarded.
1. *Ownership refusal* - If the node is not the owner of the key under its current ring: reply `MOVED <epoch>` and do nothing.
2. *Write refusal* - if a pending ring says the key is about to move away: reply `TRYAGAIN` and do nothing.
   
For `EXISTS`, one foreign key refuses the whole command. Reads of a moving key are still answered, because while the key is frozen its value cannot change.Any refused command will not be executed so router can send the command again safely.

At the end of a membership change the coordinator first makes every storage node switch to the new ring, and only then publishes the new epoch to routers.

### 4.3 A paused router / staled router 
The checker pauses a router with *SIGSTOP* while a node is added. When it resumes, that particular old cached ring will be the one who serves requests that were waiting in its sockets.

A paused router only affects on the client side whose requests are held until it resumes but not with the coordinator. The router does not block membership change.

### 4.4 Epoch
* Epochs are only created by the coordinator. The epoch increases by exactly one per completed change.
* From `XRING`, a node will refuse any older epoch
  

## Section 5: Migration protocol
`Add-node` or `Remove-node` sequence is done using *FREEEZE-COPY-FLIP* strategy:

*Freeze* --> writes to the keys that are going to move 
*Copy* --> copies as whole values to their new respective owner 
*Flip* --> flips ownership in which storage nodes switch to the new ring and the coordinator published the new epoch number.

### 5.1 Add-node 
```
 coordinator          A (old owner)            N (new)            router / client
     │ XRING e ───────►│
     │ XFREEZE e+1 ───►│  (k is now frozen)
     │                 │ ◄──────────────────────────────────────── SET k v2
     │                 │ ── -TRYAGAIN ──────────────────────────►  (router waits 10 ms)
     │ XDUMP ─────────►│
     │ ◄─ k = v1 ──────│
     │ XLOAD k v1 ─────────────────────────────►│
     │ XRING e+1 ─────────────────────────────►│
     │ XRING e+1 ─────►│  (A: k is now MOVED)
     │ publish epoch e+1
     │                 │ ◄──────────────────────────────────────── SET k v2  (retry)
     │                 │ ── -MOVED e+1 ─────────────────────────►  router fetches RING:
     │                 │                          │ ◄───────────── owner is N: SET k v2
     │                 │                          │ ── +OK ──────►
     │ XDROP ─────────►│  (A deletes its old k)
```
### 5.2 Remove-node

In `remove-node` ,the steps are reversed:
- Only `X` is frozen, because every key of `X` moves, and the new ring is the old one without `X`.
- `XDUMP` is taken once from `X`. The keys are grouped by their new owner and loaded into all new owners at the same time.
- The flip installs the new ring on the nodes that sta* first, and on `X` last. `X` then holds a ring it is not in, so it owns nothing and answers `MOVED` for every key.
- `XDROP` empties `X`. The process keeps running, empty, until someone stops it.

## 5.3 No acknowledged write is lost 

* The freeze, the dump and every write's ownership check run under the same lock on the previous owner. A write acknowledged before the freeze took effect had already changed previous owner's data, so the dump (taken after the freeze) contains it.
  
* `XLOAD` overwrites the key with the dumped string or list. Nothing is replayed. This means that a list item cannot be duplicated, and new storage-node never holds a mix of old and new keys.

* The old copy is deleted only after the flip. `XDROP` runs after the previous owner already refuses key, so nothing can read or write the stale copy, and deleting it loses nothing.

### 5.4 No key is served by two nodes

* The new node can hold a key copy but there will be no router to send it requests. Given that, routers only have information about the new node from the coordinator's published ring. In which, only happens after new node has the ring.
  
* Reads of a moving are served only by the old nodes during *Freeze* process. A read never sees a value older than the earlier reads.
  
* *If something fails before the flip* --> the coordinator sends `XUNFREEZE` to the nodes, drops any copies already loaded elsewhere (`XFLUSH` on a new node, `XDROP` on the receivers for a removal), and reports `aborted, nothing changed`. Writes were going to be only held, not lost.
  
* *If something fails during the flip* --> the coordinator retries each switch for a few seconds. By the failure model nodes do not crash, so this only covers slowness.

### 5.5 Different protocols comparisons 

There were several migration plans that had been considered to be implemented for this project. However, I still decided to go by *FREEZE-COPY-FLIP* strategy after weighing between different pros and cons as following,

* the strategy meets all the requirements while yet not too complicated to follow
*  Only keys that move are affected, writes to the other keys run at normal speed (Explain further below in section 6)
*  It is easier to abort - in which a flush of new node returns everything to the starting state before the FLIP process

<ins>*Alternatives in consideration*:</ins>
1) *Using `hash(key) mod N`* --> More keys have to be copied when moving compared to using ring `1/(N+1)`
2) *Stopping the whole cluster during the change* --> This was the first implementation on my migration protocol. However, it violates the requirement of which *no errors visiblw to clients*, and this version of latency experiment was much more worse compared to the current strategy
3) *Copy while writes continue, record changes and then a brief final FREEZE*--> This plan has the best result for latency experiment. On the other hand, 
version tracking of the node/ write-log/ catch-up loop have to be built additionally on top of the requirements to get this protocol working correctly. It is as well easier to catch bugs with actual testings compared to other plans.

## Section 6: Experiments

### 6.1 Balance 
<img width="825" height="540" alt="image" src="https://github.com/user-attachments/assets/257fa9f9-60b8-4833-a2d5-0a8749d4f71b" />

*Figure 1: how unevenly keys spread over 5 nodes. The y-axis is the fullest node divided by the average (1.0 is perfect).*

With 1 virtual node per node the fullest node holds about 2.3× the average. With 10 it is 1.37×, with 100 1.11×, and with 1,000 1.04×. More virtual nodes balance better but make the ring bigger to build and search. Later, I decided to go with 100 virtual nodes at the end as default number.

### 6.2 Movement 
<img width="825" height="540" alt="image" src="https://github.com/user-attachments/assets/96dfb4af-4487-4dbe-b17f-f0391c14fa58" />

*Figure 2: the fraction of keys that change owner when one node is added, compared with the ideal 1/(N+1).*

The ring moves about the ideal 1/(N+1) of the keys, and the others are untouched. A plain `hash(key) mod N` moves roughly 67% to 91% of the keys, which would mean copying almost the whole data set on every membership change. 

### 6.3 Latency during migration
<img width="1800" height="540" alt="image" src="https://github.com/user-attachments/assets/30a39c87-3f09-4328-923c-ff8c1f1fe4de" />

*Figure 3: p50 and p99 latency while `add-node` runs, split by key class.*


<img width="1800" height="540" alt="image" src="https://github.com/user-attachments/assets/24896538-9647-4078-ad05-21c3d5b2a2ea" />
*Figure 4: the single slowest request (max) in each class.*

Load clients are split into three classes: writes to keys that are about to move, reads of those keys, and keys that do not move. The experiment is run with 50,000 and with 300,000 keys. p50 is the typical request, p99 is the tail, and max is the single slowest request, which is what shows a stall that only a few requests hit.

- **Moving writes** are held during the freeze and copy, then retried. The slowest one waited about 72 ms at 50,000 keys and about 353 ms at 300,000 keys. The wait grows with the amount of data moved.
- **Reads, including reads of moving keys, and writes to keys that do not move** keep their normal p50 (about 0.35 ms). Their max stays small, about 11 to 35 ms.
- p99 hides the stall, because only a few writes are held. 

### 6.4 Router overhead 
`bench-router.sh` was run three times and took the median result. It compares talking to one node directly with talking to the same node through a router.

| | Direct | Through router |
|---|---|---|
| `SET` requests/s | 71,582 | 70,721 (about 1% lower) |
| `GET` requests/s | 70,102 | 76,982 (about 10% higher) |
| p50 latency | | about 0.13 ms higher |

The router overhead issue are not firmly shown since The load generator and the single machine might rather the real limitations instead. The router does add one network hop, which shows up as about 0.13 ms on every request.

## Section 7: AI assistant
### 7.1 Latency load test
The first latency experiment used mixed clients that each did a random read or write on a random key. Because each client waits for its reply before sending the next request, a client whose write hit a frozen key sat waiting, and the other keys it would have served went unmeasured. During the migration almost no requests completed, so the "non-moving keys" latency looked like it also stalled, which was not true.

The fix was to use separate client pools per key class, so that a stalled client can only affect its own class.

### 7.2 Parallel-copy plan 
Claude predicted that copying from all old nodes in parallel would cut the pause by about 3×. The measured improvement was smaller. Timing each phase separately showed that freeze and copy were still most of the time, because the cost was one network round trip per key on `XLOAD`, not the transfer itself. 

The fix was to batch XLOAD: 500 commands are pipelined per round trip. That reduced the pause far more than parallelism had.

## Section 8: Limitations 

* In migration plan design, writing to moving keys has to wait for the whole copy, so the wait also grows with the amount of data moved.
* `XDUMP` returns all frozen keys in a single reply which could affect the performance later when testing with data of bigger sizes. Chunking data might have come into play later.
* One membership change at a time. The coordinator rejects or queues a second change while one is running.
