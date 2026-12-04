// Package raft is the consensus core of doodle-raft.
//
// It is a pure state machine: it takes messages and clock ticks and returns
// messages to send, entries to persist and entries to apply. It performs no
// I/O and reads no clock, so every rule can be tested deterministically.
package raft
