# Benchmark results

Produced by `go run ./tools/bench` on 2026-11-20.

Environment: windows/amd64, 22 CPUs, go1.27.4. One process, localhost gRPC, WAL with fsync on the local disk.

Timing: 50 ms tick, election timeout 500-1000 ms (randomised), heartbeat 100 ms, pre-vote and check-quorum on.

## Leader election after the leader is killed (3 nodes, 40 kills)

| p50 | p90 | p99 | max |
|---|---|---|---|
| 763.2 ms | 903.1 ms | 1250.3 ms | 1349.7 ms |

Measured from the kill until a majority agrees on a new leader. Most of it is the election timeout itself: followers must first stop hearing heartbeats.

## Commit latency and throughput

Closed-loop clients write strokes to the leader; latency is until the acknowledgement, which is sent only after commit and apply.

| nodes | clients | ops | ops/s | p50 | p99 |
|---|---|---|---|---|---|
| 3 | 32 | 15084 | 3011 | 8.8 ms | 84.3 ms |
| 5 | 32 | 10205 | 2038 | 13.1 ms | 109.8 ms |

## Follower recovery through a snapshot

A follower is cut off while 10000 entries are written (snapshot every 2000), then the partition heals.

| catch-up time | follower snapshot index | leader log after compaction |
|---|---|---|
| 247.9 ms | 8017 | 1984 entries |
