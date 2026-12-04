# doodle-raft developer commands. Every target works from PowerShell, cmd or sh
# because each recipe is a single Go (or npm) command.

GO ?= go

.PHONY: check fmtcheck vet test webcheck

## check: everything that must pass before a commit
check: fmtcheck vet test webcheck

fmtcheck:
	$(GO) run ./tools/fmtcheck

vet:
	$(GO) vet ./...

test:
	$(GO) test ./...

webcheck:
	$(GO) run ./tools/webcheck

.PHONY: web

## web: rebuild the browser bundle in web/dist (needs Node)
web:
	npm --prefix web run build

.PHONY: verify sim-long lin-long

## verify: the long checks run before a release
verify: check sim-long lin-long

sim-long:
	$(GO) test ./sim -run "TestSimulator|TestCrashRestartSafety" -count=1 -timeout 30m -sim.seeds=5000 -v

lin-long:
	$(GO) test ./lincheck -run TestLinearizableUnderFaults -count=1 -timeout 60m -v -lin.runs=5 -lin.duration=15s

.PHONY: build run run5

## build: compile the node binary into bin/
build:
	$(GO) build -o bin/ ./cmd/doodle-raft

## run: a 3-node cluster on this machine; draw at http://localhost:8081
run:
	$(GO) run ./tools/devcluster -n 3

## run5: the same with 5 nodes
run5:
	$(GO) run ./tools/devcluster -n 5

.PHONY: bench

## bench: measure election time, commit latency/throughput and snapshot recovery
bench:
	$(GO) run ./tools/bench

.PHONY: race compose-smoke compose-five

## race: run the tests under the race detector in a Linux container
race:
	$(GO) run ./tools/race

## compose-smoke: start the compose cluster, kill the leader, check recovery
compose-smoke:
	$(GO) run ./tools/composesmoke

## compose-five: a 5-node compose cluster (separate project and volumes)
compose-five:
	docker compose -p doodle-raft-five --env-file compose.five.env --profile five up --build
