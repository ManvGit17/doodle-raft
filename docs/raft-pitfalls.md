# Raft pitfalls a demo never shows you

A Raft cluster can elect leaders, replicate entries and draw a nice picture
while being wrong in ways that only show up after a crash, a retry or a
partition. These are the common ones, how each breaks safety, and where
doodle-raft prevents it. Each has a test that fails if the mistake is put
back.

## 1. Keeping term, vote and log only in memory

**What goes wrong.** A node votes for A in term 5, crashes, restarts with
no memory of the vote, and votes for B in term 5. A and B each have a
majority: two leaders in one term. Worse, if a majority restarts, entries
that were committed are simply gone.

**The rule.** `currentTerm`, `votedFor` and the log are written to stable
storage *before* the node answers any RPC (Raft paper, Figure 2).

**Here.** The driver persists every `Ready` with fsync before sending its
messages (`node/node.go`, `processReady`). The WAL (`wal/`) checksums every
record and recovers from a torn final write.
**Tests.** `wal` torn-tail tests at every byte offset; `sim`
`TestCrashRestartSafety` (thousands of crashes, some in the middle of a WAL
write); `TestSimulatorCatchesForgetfulVotes` wipes a node's disk on restart
and the simulator reports the violation.

## 2. A side channel that overwrites a follower's log

**What goes wrong.** A "sync" endpoint that copies the leader's log onto a
follower, with no term check, lets a deposed leader that has not noticed yet
overwrite entries the new leader already committed.

**The rule.** Only AppendEntries changes a follower's log, and only after
rejecting stale terms and passing the `prevLogIndex`/`prevLogTerm` check. A
follower truncates only at a *conflicting* entry, never because a message is
shorter than its log.

**Here.** `raft/log.go` `maybeAppend`; `raft/raft.go` `Step` rejects stale
terms. **Tests.** `TestAppendRejectsStaleTerm`, `TestAppendRejectsLogMismatch`,
`TestAppendKeepsMatchingSuffix`, `TestTruncatingCommittedEntryPanics`.

## 3. The wrong commit index on followers

**What goes wrong.** `commit = min(leaderCommit, lastLogIndex)` marks
entries committed that this AppendEntries never checked. A follower with a
stale tail from an old term can apply entries that the leader will overwrite.

**The rule.** `commit = min(leaderCommit, index of the last new entry)`.

**Here.** `raft/raft.go` `handleAppend`. **Test.**
`TestFollowerCommitBoundedByLastNewEntry` (the buggy rule gives 5, the right
one 2).

## 4. Losing an election by lowering the term

**What goes wrong.** A candidate that loses "steps back" to `term - 1` or
stops its timer. If every candidate does this the cluster can sit with no
leader and no timer running.

**The rule.** Terms never go down. A losing candidate stays in its term as a
follower and its election timer keeps running.

**Here.** `becomeFollower` panics if asked to lower the term. **Tests.**
`TestLostElectionKeepsTimer`, `TestTermNeverDecreases`.

## 5. Heartbeats as a separate RPC

**What goes wrong.** A heartbeat that skips the log check and does not carry
the commit index means followers learn about commits late, and there are two
code paths for one job, which drift apart.

**The rule.** A heartbeat is an AppendEntries with no entries.

**Here.** `bcastHeartbeat` sends ordinary `MsgApp`s; for followers in
replicate state it resends unacknowledged entries, which also repairs dropped
messages. **Tests.** `TestHeartbeatIsAppendEntries`,
`TestHeartbeatAdvancesFollowerCommit`, `TestDroppedAppendRecoveredByHeartbeat`.

## 6. Applying only on the leader, and applying retries twice

**What goes wrong.** If only the leader applies entries and pushes results
somewhere, a new leader re-sends what the old one already pushed. Clients
that retry after a timeout get their write applied twice.

**The rule.** Every node applies the committed log to its own state machine.
Each client command carries a client id and sequence number; the state
machine remembers the last sequence number per client and answers a repeat
with the original result (Raft thesis, section 6.3).

**Here.** `canvas/canvas.go` `Apply`. **Tests.**
`TestDuplicateSequenceAppliedOnce`, `TestRetryAppliedOnce`,
`TestLeaderCrashKeepsDrawing` (no acknowledged stroke lost or doubled while
the leader is killed).

## 7. Acknowledging before commit

**What goes wrong.** The leader says "ok" as soon as it appends. If it then
loses leadership, the entry is overwritten and the client was lied to.

**The rule.** Reply only after the entry is committed *and applied*, and
check the entry at that index still has the term it was proposed in.

**Here.** Proposal waiters in `node/node.go` resolve on apply and return
`ErrLost` if another leader's entry took the index. **Test.**
`TestAckOnlyAfterCommit`.

## 8. Reads from the leader's memory

**What goes wrong.** A leader cut off in a minority does not know it has been
replaced. Serving reads from its memory returns stale data while the real
leader accepts writes.

**The rule.** ReadIndex: record the commit index, confirm leadership with a
heartbeat round to a majority, wait until that index is applied, then read.
A new leader first commits an entry of its own term.

**Here.** `Raft.ReadIndex`, `Node.Read`. **Tests.**
`TestReadIndexNeedsMajorityAck`, `TestReadIndexStalledInMinority`,
`TestReadIndexRefusedBeforeLeaderCommits`, and the Porcupine checks in
`lincheck/`.

## 9. A log that grows forever

**What goes wrong.** Memory, disk and restart time grow without limit, and a
follower that was away for a day needs a day of entries.

**The rule.** Snapshot the state machine, compact the log, and send
InstallSnapshot to followers that need compacted entries.

**Here.** Compaction every N entries and at every `clear`;
`sendSnapshot`/`handleSnapshot` in the core; atomic snapshot files in `wal`.
**Tests.** `TestCompactionLaggingFollowerGetsSnapshot`,
`TestLaggingFollowerGetsSnapshot`, `TestCompactionSnapshotResentAfterLoss`.

## 10. A returning node that knocks over a healthy leader

**What goes wrong.** A node cut off by a partition keeps timing out and
raising its term. When it comes back, its high term forces the working
leader to step down for nothing.

**The rule.** Pre-vote: ask "would you vote for me?" without raising terms.
Check-quorum and the leader lease: a follower that hears from a live leader
ignores vote requests, and a leader that loses its majority steps down.

**Tests.** `TestWithoutPreVoteRejoiningNodeDisruptsLeader` (the before
picture), `TestPreVoteStopsTermInflation`, `TestScenarioStaleNodeRejoins`.
