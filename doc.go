// Package kv is an in-process, quorum replicated key–value store over five
// simulated nodes named n1..n5.
//
// The client surface is deliberately small:
//
//	Put(key, value, ctx)          write a value
//	Get(key)                      the surviving concurrent values and a token
//	Delete(key, ctx)              write a tombstone
//	Handoff()                     deliver stored hints to their targets
//	Settle()                      wait for background read repairs
//
// A cluster is created with NewCluster(N, R, W, opts...); R and W must both
// be in [1, N]. Replicas are chosen by sorting SHA-256(key || 0x00 || node)
// scores, the first N being preferred and the rest spare. Versions are dotted
// and causally tagged: a version is evicted when another version's context
// covers its dot. The context token returned by Get is the per-node maximum
// over every surviving version, rendered "vc1:n1=2,n3=1"; "" and "vc1:" are
// the empty context.
//
// Writes are coordinated by the first online preferred node, persisted there
// before replication, and acknowledged once W replicas have them. Unreachable
// preferred nodes are covered by hints on spare nodes. Reads merge the first R
// online preferred replies, then repair differing replicas in the background.
// Handoff expires hints strictly older than ten minutes on the injected clock.
//
// Network, clock and storage are injectable (WithNetwork, WithClock, WithLogs)
// so interleavings can be reproduced deterministically. Each node's log is an
// append-only stream of length-prefixed, CRC32-framed records under a
// KVLOG001/KVLOG002 header; logs hold key digests and causal metadata, never
// raw keys or values.
package kv
