# Working on doodle-raft

Everything runs locally.

1. Install Go 1.27+ and GNU Make. Node 20+ is needed only to change the browser UI.
2. Run `make check` before every commit. It must be green.
3. Run `make verify` before a release: the long simulator run and the linearizability check.

Rules for changes:

- Raft rules live in `raft/` and each one has a named test.
- A bug fix starts with a test that fails without the fix.
- Commits are small and each one builds and passes its tests.
- Numbers quoted in the README come from scripts in `bench/` with their output committed under `bench/results/`.
