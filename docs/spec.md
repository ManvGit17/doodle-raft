# doodle-raft specification

This file is the acceptance checklist. Each behaviour and each known Raft
pitfall names the test that proves it. Every test named here exists and
passes under `make check` (or `make verify` for the long runs).

## A. Behaviour

| # | Behaviour | Proven by |
|---|---|---|
| A1 | Several people draw on one shared canvas in the browser, live | `node/e2e_test.go` TestTwoClientsSeeEachOther |
| A2 | A cluster view shows each node's role, term, log length and commit index, and which node leads | `node/e2e_test.go` TestClusterStatus |
| A3 | Killing a node triggers a new election; drawing continues while a majority is up | `node/e2e_test.go` TestLeaderCrashKeepsDrawing |
| A4 | A late joiner sees the full current canvas | `node/e2e_test.go` TestLateJoinerSeesCanvas |
| A5 | Colour, brush size, eraser, clear-all; clear goes through consensus | `canvas/canvas_test.go`, `node/e2e_test.go` TestClearReplicates |
| A6 | Touch and pointer input; dark interface | `web/src` (pointer events), manual check |
| A7 | `docker compose up` starts everything | `make compose-smoke` |
| A8 | Any node can serve the UI; a browser moves to another node when its node dies | `node/e2e_test.go` TestAnyNodeServesCanvas, `web/src/net.ts` |

## B. Raft pitfalls and the tests that catch them

| # | Pitfall | Correct rule | Proven by |
|---|---|---|---|
| B1 | Term, vote and log kept only in memory: a restarted node can vote twice in a term, giving two leaders | Persist term, vote and log before answering any RPC | `wal/wal_test.go`, `sim` TestCrashRestartSafety, TestSimulatorCatchesForgetfulVotes |
| B2 | A side channel overwrites a follower's log with no term or log-matching check | Only AppendEntries changes the log, after the prevLogIndex/prevLogTerm check; stale terms are rejected | `raft` TestAppendRejectsStaleTerm, TestAppendRejectsLogMismatch, TestAppendKeepsMatchingSuffix |
| B3 | Follower sets commit to min(leaderCommit, last log index) | min(leaderCommit, index of last new entry) | `raft` TestFollowerCommitBoundedByLastNewEntry |
| B4 | A candidate that loses an election lowers its term and stops its election timer | Never lower a term; keep the election timer running | `raft` TestLostElectionKeepsTimer, TestTermNeverDecreases |
| B5 | Heartbeats skip the log check and do not carry the commit index | Heartbeats are empty AppendEntries | `raft` TestHeartbeatIsAppendEntries, TestHeartbeatAdvancesFollowerCommit |
| B6 | Only the leader applies entries; retries cause duplicate strokes | Every node applies the committed log; client id plus sequence number gives exactly-once apply | `canvas` TestDuplicateSequenceAppliedOnce, `node/e2e_test.go` TestRetryAppliedOnce |
| B7 | The leader acknowledges a write before it is committed | Reply only after commit and apply | `node/e2e_test.go` TestAckOnlyAfterCommit |
| B8 | A single gateway process holds the canvas | Every node serves clients from its own replicated state | `node/e2e_test.go` TestAnyNodeServesCanvas |
| B9 | The log grows forever | Snapshots and log compaction; InstallSnapshot for lagging followers | `raft` TestCompaction*, `node/e2e_test.go` TestLaggingFollowerGetsSnapshot |
| B10 | Duplicated node code and dev tooling in containers | One binary configured by flags or environment | `cmd/doodle-raft`, `Dockerfile` |
| B11 | No tests | This file | `make check`, `make verify` |

## C. Safety properties checked by the simulator

Checked after every simulated step (`sim/`), over thousands of seeded fault schedules:

1. **Election safety**: at most one leader per term.
2. **Log matching**: if two logs hold an entry with the same index and term, the logs are identical up to that index.
3. **Leader completeness**: a committed entry is in the log of every leader of a later term.
4. **State machine safety**: no two nodes apply different entries at the same index.

## D. Linearizability

Client histories recorded against a real cluster under injected faults are
checked with Porcupine (`lincheck/`). Writes are strokes; reads return the
ordered list of stroke ids.
