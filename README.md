# doodle-raft

A shared drawing canvas running on a Raft cluster written from scratch in Go:
crash-safe, tested under network partitions, and checked for linearizability.

Started as a distributed-systems course exercise; this is a complete rewrite.

![The leader n3 is isolated by the chaos panel; n1 and n2 elect n1 in term 2 and drawing continues.](docs/screenshot-partition.jpg)

*The chaos panel has cut off the leader (n3, dashed red links). It stepped
down, pre-vote kept its term from climbing, n1 won term 2, and the stroke
drawn during the partition committed.*

## What it does

- Several people draw on one canvas, live. Every node serves the page and the
  WebSocket; there is no gateway. Followers forward writes to the leader.
- Your own strokes show faded until the cluster commits them, then solid.
- The cluster view shows each node's role, term, log, commit and snapshot
  index, with the messages between nodes animated.
- The chaos panel lets you crash a node (it restarts from its write-ahead
  log), isolate the leader, split the cluster, or make every link slow or lossy.
- If your node dies, the page moves to another node and keeps drawing.
  Retries carry the same sequence number, so no stroke is applied twice.

## Run it

Requirements: Go 1.27+ and GNU Make. Node 20+ only if you change the UI.
Docker is optional.

```bash
make run          # 3 nodes on this machine; open http://localhost:8081
```

```bash
make run5         # 5 nodes
```

```bash
docker compose up --build    # the same in containers, ports 8081-8083
```

Any of the node URLs (8081, 8082, 8083…) serves the same canvas.

## How it is built

```
browser ── WebSocket ──► any node ──(forwards writes)──► leader
                            │
     node = gRPC transport ─ Raft core (pure state machine) ─ WAL ─ snapshots
                            │
                     canvas state machine (applied on every node)

chaos controller (any node's HTTP API) ── link rules, crashes ──► each node's network shim
```

| Package | What it holds |
|---|---|
| `raft/` | The consensus core. No I/O, no clock: messages and ticks in, a `Ready` out (state to persist, messages to send, entries to apply). |
| `wal/` | Write-ahead log: checksummed records, fsync before any reply, torn-tail recovery, atomic snapshot files. |
| `canvas/` | The replicated state machine: strokes, eraser, clear, and client sessions for exactly-once apply. |
| `node/` | One server: driver loop (persist, then send, then apply), gRPC transport, ReadIndex reads, follower forwarding, HTTP and WebSocket API. |
| `chaos/` | Network shim (drop, delay, duplicate, reorder, partition, one-way links) and the controller that plans faults. |
| `sim/` | Deterministic simulator: real cores on real WALs over a crash-modelling in-memory disk, thousands of seeded fault schedules. |
| `lincheck/` | Records client histories on a real cluster under faults and checks them with Porcupine. |
| `web/` | The browser UI in TypeScript, bundled with esbuild into `web/dist` and embedded in the binary. |
| `cmd/doodle-raft` | The one binary every node runs, configured by flags or `DR_*` variables. |
| `tools/` | `devcluster` (local cluster), `bench`, `composesmoke`, `fmtcheck`, `webcheck`. |

## How it stays correct

Each Raft rule lives in the pure core and has a named test that fails if the
rule is broken. The list of mistakes these guard against is in
[docs/raft-pitfalls.md](docs/raft-pitfalls.md).

| Rule | Code | Test |
|---|---|---|
| Persist term, vote and log before replying | `node.processReady`, `wal.Save` | `TestCrashRestartSafety`, `TestSimulatorCatchesForgetfulVotes`, `TestTornTailAtEveryOffset` |
| Vote once per term, only for an up-to-date log | `raft.handleVoteRequest`, `raftLog.isUpToDate` | `TestVoteOnlyOncePerTerm`, `TestVoteRequiresUpToDateLog` |
| Reject stale terms; check prevLogIndex/prevLogTerm | `raft.Step`, `raftLog.maybeAppend` | `TestAppendRejectsStaleTerm`, `TestAppendRejectsLogMismatch` |
| Truncate only conflicting entries | `raftLog.maybeAppend` | `TestAppendKeepsMatchingSuffix`, `TestAppendTruncatesConflicts` |
| Follower commit = min(leaderCommit, last new entry) | `raft.handleAppend` | `TestFollowerCommitBoundedByLastNewEntry` |
| Commit by counting only entries of the current term | `raft.maybeCommit`, no-op in `becomeLeader` | `TestLeaderDoesNotCommitPreviousTermByCounting` |
| Never lower a term; losing candidates keep their timer | `raft.becomeFollower` | `TestTermNeverDecreases`, `TestLostElectionKeepsTimer` |
| Heartbeats are AppendEntries | `raft.bcastHeartbeat` | `TestHeartbeatIsAppendEntries`, `TestHeartbeatAdvancesFollowerCommit` |
| Every node applies; exactly-once client sessions | `canvas.Apply`, `replica.apply` | `TestDuplicateSequenceAppliedOnce`, `TestRetryAppliedOnce`, `TestLeaderCrashKeepsDrawing` |
| Acknowledge only after commit and apply | proposal waiters in `node/node.go` | `TestAckOnlyAfterCommit` |
| Linearizable reads via ReadIndex | `raft.ReadIndex`, `Node.Read` | `TestReadIndexNeedsMajorityAck`, `TestReadIndexStalledInMinority`, `lincheck` |
| Snapshots, compaction, InstallSnapshot | `raft.Compact`, `sendSnapshot`, `wal.SaveSnapshot` | `TestCompactionLaggingFollowerGetsSnapshot`, `TestLaggingFollowerGetsSnapshot` |
| Pre-vote, check-quorum, leader lease | `raft.campaign`, `raft.Tick`, `raft.Step` | `TestPreVoteStopsTermInflation`, `TestCheckQuorumLeaderStepsDown`, `TestScenarioStaleNodeRejoins` |

### Verification

- **Deterministic simulation.** `sim/` runs 5-node clusters through crashes
  (some tearing a WAL write in half), restarts, partitions (including one-way
  ones), message loss, duplication, delay and reordering, and checks election
  safety, log matching, leader completeness and state machine safety after
  every step. A failing seed replays exactly:
  `go test ./sim -run TestReplay -sim.seed=N -v`. `make check` runs 150 seeds;
  `make verify` runs 5,000.
- **Linearizability.** `lincheck/` drives a real 3-node cluster with
  concurrent clients while partitions, isolations, crashes and lossy links
  come and go, then checks the history with
  [Porcupine](https://github.com/anishathalye/porcupine). Writes whose
  outcome is unknown are modelled as possibly taking effect later.
- **End-to-end.** `node/` tests start real clusters over gRPC: killing the
  leader mid-stream loses no acknowledged stroke and doubles none; a minority
  leader acknowledges nothing; a lagging follower rejoins through a snapshot.

## Numbers

From [bench/results/latest.md](bench/results/latest.md), produced by
`make bench` (one process, localhost gRPC, WAL with fsync, default timing:
50 ms tick, 500-1000 ms election timeout).

| Measurement | Result |
|---|---|
| New leader after the leader is killed (3 nodes, 40 kills) | p50 763 ms, p99 1,250 ms |
| Commit latency, 3 nodes, 32 clients | p50 8.8 ms, p99 84 ms, 3,011 writes/s |
| Commit latency, 5 nodes, 32 clients | p50 13.1 ms, p99 110 ms, 2,038 writes/s |
| Follower that missed 10,000 entries rejoins via snapshot | 248 ms |

Election time is dominated by the election timeout itself: followers must
first stop hearing heartbeats before anyone may campaign.

## Developer commands

| Command | What it does |
|---|---|
| `make check` | gofmt, vet, all tests (including 150 simulator seeds and a linearizability run), UI type-check and bundle check |
| `make verify` | `check`, plus 5,000 simulator seeds and five 15-second linearizability runs |
| `make race` | the tests under the race detector, in a Linux container (skips the long linearizability run, which `check` and `verify` cover) |
| `make run` / `make run5` | a local 3- or 5-node cluster |
| `make bench` | the measurements above, written to `bench/results/` |
| `make compose-smoke` | `docker compose up`, kill the leader's container, check recovery, tear down |
| `make web` | rebuild the UI bundle after editing `web/src` |

## Documents

- [docs/spec.md](docs/spec.md): every behaviour and pitfall, with the test that proves it
- [docs/raft-pitfalls.md](docs/raft-pitfalls.md): ten ways a Raft demo is wrong, and the fixes

## Licence

MIT, see [LICENSE](LICENSE).
