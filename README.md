# quorum-replicated-kv

An in-process, quorum replicated key–value store over five simulated nodes
(`n1`…`n5`). Network, clock and disk are injectable interfaces; hints and an
append-only log reproduce the interesting interleavings without `time.Sleep`.

The whole library uses only the Go 1.27 standard library.

## Client surface

```go
c, err := kv.NewCluster(3, 2, 2, opts...)   // N, R, W
defer c.Close()

err = c.Put(key, value, ctxToken)           // "" or a token from Get
values, token, err := c.Get(key)
err = c.Delete(key, ctxToken)
c.Handoff()                                  // deliver stored hints
c.Settle()                                   // wait for read repairs
```

`Get` returns every surviving concurrent value plus a `vc1:` context token.
When only tombstones survive it returns `ErrNotFound` and the token.

## Errors

`ErrConfig`, `ErrBadContext`, `ErrNoCoordinator`, `ErrReadQuorum`,
`ErrWriteQuorum`, `ErrNotFound`, `ErrUnsupportedLog`, `ErrCorruptLog`,
`ErrStorage`. Most are wrapped with the key *digest* and, for quorum errors,
the counts (`got X, need Y`). Test them with `errors.Is`.

## Placement

For each node, score `SHA-256(key || 0x00 || node)`; read the first eight bytes
big-endian and sort descending (ties by node id). The first N nodes form the
preferred list, the rest the spare list, in the same order. Examples:

| key      | order                          |
|----------|--------------------------------|
| cart:1001| n1 n3 n4 n5 n2                 |
| cart:1002| n2 n4 n3 n1 n5                 |
| user:7   | n5 n2 n4 n3 n1                 |

## Versions and tokens

A version carries a dot (node id + per-node count) and the causal context the
writer observed. A version is evicted exactly when another version's context
covers its dot (context[node] ≥ dot.count). `Get` returns survivors sorted by
dot node then count. The token is the per-node maximum over the survivors'
dots and contexts, rendered `vc1:n1=2,n3=1`; `""` and `vc1:` are both the
empty context, any other prefix is `ErrBadContext`.

## Writes, reads, hints

* The coordinator is the first **online** preferred node, else
  `ErrNoCoordinator`.
* The new count is one past the larger of the token's count for the
  coordinator and the highest count the coordinator knows for itself (from
  durable dots, contexts or evicted versions). It is persisted **before** any
  replica is contacted.
* The coordinator then sends to the remaining preferred nodes; `W` acks
  (coordinator included) succeed the write. An unreachable preferred node is
  replaced by a hint on the first online spare node not yet used, and the
  hint's ack counts toward `W`.
* `Get` visits the online preferred nodes in order, merges the first `R`
  replies and never consults hints. Fewer than `R` replies is `ErrReadQuorum`.
* After merging, replicas whose live set differs get the merged result written
  back asynchronously; `Settle` waits. A repair target that goes away is
  abandoned silently — `Get` never fails because of it and no work is left
  pending.
* `Handoff` delivers each hint to its target and deletes it. A hint strictly
  older than 10 minutes (injected clock) is discarded and counted in
  `hints_expired`; exactly 10 minutes is still delivered. Delivery merges by
  the ordinary rules, so it never rolls back newer data.

## Log

Header `KVLOG001` (versions only) or `KVLOG002` (adds hints). Records are a
4-byte big-endian length, the payload, and the payload's CRC32 (big-endian);
the payload `abc` frames as `00000003 616263 352441c2`. The first payload byte
selects the record kind.

* A torn or checksum-bad **tail** is truncated and counted in
  `log_truncated_bytes`.
* A checksum-bad record **with intact records after it** is `ErrCorruptLog`
  naming the 1-based record; it is never skipped.
* A `KVLOG001` file is replayed in the old format and rewritten as `KVLOG002`
  through a temp file + rename; a failure leaves the original untouched.
* `KVLOG003` and later is `ErrUnsupportedLog` and the file is not modified.

Logs store the key's digest and causal metadata only — never raw keys, never
values. A restarted node therefore keeps every dot it acknowledged (counts are
never reused) while client data never reaches disk; a version replayed from a
log is retained for its causal effect but has no readable value. Error text
likewise shows only the digest (`cart:1001` → `5bce529e`).

## Metrics

`c.Metrics()` returns `hints_pending`, `hints_expired`, `repairs_applied` and
`log_truncated_bytes`, both as typed fields and as a `map[string]int64` via
`.Map()`.

## Testing seams

`WithNetwork`, `WithClock`, `WithLogs` inject the three moving parts. The
simulated network supports `SetOnline`, `SetLink`/`SetDirectedLink` and
`AddBeforeHook`/`AddAfterHook`, which fire around each delivery with the
message kind, endpoints and version, so tests can pause one write while
another completes instead of sleeping. `WithLogs` accepts `NodeLog` (file),
`MemLog` (default) or any `LogStore`, so a crash can be modelled by dropping an
unsynced tail.

## Design note: a token that only carries maxima

Consider a replica that received `b` (dot n1=2) but never `a` (dot n1=1).
A client reading only that replica sees `vc1:n1=2`; writing `c` with that token
evicts the `a` it never observed. This is inherent to a per-node *maximum*
token: two concurrent dots from one node collapse into one number.

**Decision: accept it.** The format `vc1:` stays as specified, and the
`vc1:` parser (including `""` and `vc1:` as the empty context) is preserved. A
token that could distinguish `{1,2}` from `{2}` would need per-node version
*sets* — a new format (e.g. `vc2:` listing counts) — and would complicate
`Get`, `Put` and the eviction rule for a case that only arises when a read
quorum is met entirely by a replica missing part of the key's history. If the
format is ever revised, keep parsing `vc1:` as the old semantics so existing
tokens stay valid.
