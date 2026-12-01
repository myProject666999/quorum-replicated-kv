package kv

import (
	"errors"
	"fmt"
	"sync"
	"time"
)

// HintTTL is the maximum age a hint may reach and still be delivered. A hint
// strictly older than this is discarded by Handoff; exactly this age is still
// delivered.
const HintTTL = 10 * time.Minute

// Cluster is an in-process, quorum replicated key-value store over up to five
// simulated nodes named n1..n5.
//
// The client surface is deliberately small: Put, Get, Delete, Handoff and
// Settle. Every other moving part (network, clock, disk) is an injectable
// interface selected through NewCluster options.
type Cluster struct {
	n     int
	r     int
	w     int
	ids   []string
	net   Network
	clock Clock

	mu      sync.Mutex // guards counters and closed
	trunc   int64
	expired int64
	repairs int64
	closed  bool

	nodes    map[string]*nodeState
	repairMu sync.Mutex
	repairCV *sync.Cond
	pending  int
}

// nodeState is one simulated replica.
type nodeState struct {
	id  string
	log LogStore
	// versions maps a key digest to the node's live (non-evicted) versions.
	versions map[string]versionSet
	// self records, per key, the highest count seen for this node, whether in
	// a version it wrote or in another version's context. It keeps a count
	// from being handed out twice, even after eviction or a crash.
	self map[string]uint64
	// hints are pending hints this node holds for other, unreachable nodes.
	hints []*Hint
	mu    sync.Mutex
}

func newNodeState(id string, log LogStore) *nodeState {
	return &nodeState{
		id:       id,
		log:      log,
		versions: make(map[string]versionSet),
		self:     make(map[string]uint64),
	}
}

// NewCluster builds a cluster with N preferred replicas, read quorum R and
// write quorum W. R and W must both be in [1, N]; otherwise ErrConfig is
// returned.
func NewCluster(n, r, w int, opts ...Option) (*Cluster, error) {
	if err := validateQuorums(n, r, w); err != nil {
		return nil, err
	}
	cfg := &config{}
	if err := cfg.apply(opts); err != nil {
		return nil, err
	}
	ids := nodeIDs()
	if cfg.network == nil {
		cfg.network = NewSimNetwork(ids...)
	}
	if cfg.clock == nil {
		cfg.clock = RealClock{}
	}
	c := &Cluster{
		n:     n,
		r:     r,
		w:     w,
		ids:   ids,
		net:   cfg.network,
		clock: cfg.clock,
		nodes: map[string]*nodeState{},
	}
	c.repairCV = sync.NewCond(&c.repairMu)
	for _, id := range ids {
		var store LogStore
		if cfg.logs != nil {
			store = cfg.logs[id]
		}
		if store == nil {
			store = NewMemLog()
		}
		node := newNodeState(id, store)
		if err := c.replay(node); err != nil {
			return nil, err
		}
		c.nodes[id] = node
	}
	return c, nil
}

// replay loads a node's durable state. Only causal metadata is durable; the
// values themselves are reconstructed as empty strings after a restart.
func (c *Cluster) replay(n *nodeState) error {
	data, err := n.log.Snapshot()
	if err != nil {
		return fmt.Errorf("%w: node %s: %v", ErrStorage, n.id, err)
	}
	rep, err := ParseLog(data)
	if err != nil {
		return fmt.Errorf("node %s: %w", n.id, err)
	}
	truncated := rep.TruncatedBytes
	// A NodeLog repairs its file when it is opened, so its snapshot is
	// already clean; it remembers the discarded byte count instead.
	if t, ok := n.log.(interface{ TruncatedBytes() int64 }); ok && t.TruncatedBytes() > truncated {
		truncated = t.TruncatedBytes()
	}
	c.trunc += truncated
	for _, kv := range rep.Versions {
		kv.Version.restored = true
		n.addLocked(kv.Digest, kv.Version)
	}
	for _, h := range rep.Hints {
		n.hints = append(n.hints, h)
	}
	return nil
}

// Close releases the injected logs that expose a Close method.
func (c *Cluster) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil
	}
	c.closed = true
	var first error
	for _, node := range c.nodes {
		if closer, ok := node.log.(interface{ Close() error }); ok {
			if err := closer.Close(); err != nil && first == nil {
				first = err
			}
		}
	}
	return first
}

// Replicas returns the preferred and spare node lists for key, in score
// order.
func (c *Cluster) Replicas(key string) (preferred, spare []string) {
	return c.placement(key)
}

// Metrics returns a point-in-time copy of the counters.
func (c *Cluster) Metrics() Metrics {
	pending := int64(0)
	for _, node := range c.nodes {
		node.mu.Lock()
		pending += int64(len(node.hints))
		node.mu.Unlock()
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return Metrics{
		HintsPending:      pending,
		HintsExpired:      c.expired,
		RepairsApplied:    c.repairs,
		LogTruncatedBytes: c.trunc,
	}
}

// ClientID is the sender name used for traffic that originates at a client
// rather than at a node: reads and the repairs they trigger.
const ClientID = "client"

// reachable reports whether from can currently deliver to to. Client traffic
// only depends on the destination being online, since a client is not part of
// the node link topology.
func (c *Cluster) reachable(from, to string) bool {
	if !c.net.Online(to) {
		return false
	}
	if from == ClientID {
		return true
	}
	return c.net.Connected(from, to)
}

// deliver runs the hooks around applying one message at a node, and reports
// whether the delivery happened. A destination that became unreachable before
// the message was applied drops it.
func (c *Cluster) deliver(msg Message, apply func() error) (bool, error) {
	if !c.reachable(msg.From, msg.To) {
		return false, nil
	}
	m := msg
	c.net.BeforeDeliver(&m)
	if !c.reachable(msg.From, msg.To) {
		return false, nil
	}
	if err := apply(); err != nil {
		return true, err
	}
	c.net.AfterDeliver(&m)
	return true, nil
}

// coordinator returns the first online preferred node, or "".
func (c *Cluster) coordinator(preferred []string) string {
	for _, id := range preferred {
		if c.net.Online(id) {
			return id
		}
	}
	return ""
}

// ---------------------------------------------------------------------------
// Node-local mutation

// wouldAdd reports whether addLocked would accept v: it is not already
// present and no live version's context already covers its dot.
func wouldAdd(n *nodeState, digest string, v *Version) bool {
	set := n.versions[digest]
	if set == nil {
		return true
	}
	if _, dup := set[v.Dot]; dup {
		return false
	}
	for _, cur := range set {
		if v.coveredBy(cur.Context) {
			return false
		}
	}
	return true
}

// addLocked merges v into the node's live set using the replica rule: ignore
// v if any live version's context already covers its dot, otherwise add it
// and evict every live version whose dot v's context covers. The node lock
// must be held. It reports whether v was added.
func (n *nodeState) addLocked(digest string, v *Version) bool {
	n.observeSelfLocked(digest, v)
	if !wouldAdd(n, digest, v) {
		return false
	}
	set := n.versions[digest]
	if set == nil {
		set = make(versionSet)
		n.versions[digest] = set
	}
	set[v.Dot] = copyVersion(v)
	for dot, cur := range set {
		if dot == v.Dot {
			continue
		}
		if cur.coveredBy(v.Context) {
			delete(set, dot)
		}
	}
	return true
}

// observeSelfLocked raises this node's remembered count for digest from any
// version it sees: from the version's dot when this node wrote it, and from
// the version's context in every case. It runs for ignored and evicted
// versions too, so a count is never handed out twice.
func (n *nodeState) observeSelfLocked(digest string, v *Version) {
	best := n.self[digest]
	learned := false
	if v.Dot.Node == n.id && v.Dot.Count > best {
		best = v.Dot.Count
		learned = true
	}
	if c := v.Context[n.id]; c > best {
		best = c
		learned = true
	}
	if learned {
		n.self[digest] = best
	}
}

// liveLocked returns a copy of the node's live versions for digest.
func (n *nodeState) liveLocked(digest string) []*Version {
	set := n.versions[digest]
	out := make([]*Version, 0, len(set))
	for _, v := range set {
		out = append(out, copyVersion(v))
	}
	return out
}

// persistVersion writes a version record durably, then merges it in memory.
// The record is written before the state changes so an acknowledgement never
// outlives the durable record. The value itself is never persisted.
func (c *Cluster) persistVersion(n *nodeState, digest string, v *Version) (bool, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if !wouldAdd(n, digest, v) {
		n.observeSelfLocked(digest, v)
		return false, nil
	}
	if err := n.log.Append(EncodeVersionRecord(digest, v)); err != nil {
		return false, err
	}
	return n.addLocked(digest, v), nil
}

// localWrite assigns the coordinator's next dot and persists it before any
// replica is contacted. The count is one past the larger of the token's count
// for the coordinator and the highest count the coordinator knows for itself
// on this key. Knowing the count rather than only the live dots keeps a count
// from being reissued after its version was evicted or lost to a crash.
func (c *Cluster) localWrite(n *nodeState, digest string, ctx Context, value string, tombstone bool) (*Version, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	seed := ctx[n.id]
	if seen := n.self[digest]; seen > seed {
		seed = seen
	}
	v := &Version{
		Dot:       Dot{Node: n.id, Count: seed + 1},
		Context:   copyContext(ctx),
		Value:     value,
		Tombstone: tombstone,
	}
	if err := n.log.Append(EncodeVersionRecord(digest, v)); err != nil {
		return nil, err
	}
	n.addLocked(digest, v)
	return copyVersion(v), nil
}

// storeHint persists a hint on a spare node and records it in memory.
func (c *Cluster) storeHint(n *nodeState, h *Hint) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := n.log.Append(EncodeHintRecord(h)); err != nil {
		return err
	}
	n.hints = append(n.hints, h)
	return nil
}

// ---------------------------------------------------------------------------
// Write path

// Put writes value for key under the causal context ctx (a token from Get, ""
// or "vc1:" for none). The coordinator is the first online preferred node; the
// write is durable there before it is sent to the other preferred replicas,
// and succeeds once W replicas have acknowledged it, the coordinator
// included. Each unreachable preferred replica is replaced by a hint on the
// first online, not yet used spare node; the hint's acknowledgement counts
// toward W.
func (c *Cluster) Put(key, value, ctx string) error {
	return c.write(key, value, false, ctx)
}

// Delete writes a tombstone for key under ctx. It follows the Put path; Get
// stops returning the value but the tombstone still contributes to the token.
func (c *Cluster) Delete(key, ctx string) error {
	return c.write(key, "", true, ctx)
}

// write is the shared Put/Delete implementation: it parses the token, picks
// the coordinator, persists and replicates the version, and falls back to
// hints for unreachable preferred replicas.
func (c *Cluster) write(key, value string, tombstone bool, ctxToken string) error {
	context, err := ParseContext(ctxToken)
	if err != nil {
		return err
	}
	digest := KeyDigest(key)
	preferred, spare := c.placement(key)
	coordID := c.coordinator(preferred)
	if coordID == "" {
		return fmt.Errorf("%w: key %s", ErrNoCoordinator, digest)
	}
	coord := c.nodes[coordID]
	v, err := c.localWrite(coord, digest, context, value, tombstone)
	if err != nil {
		return err
	}

	acks := 1
	usedSpare := make(map[string]bool)
	var firstErr error
	for _, id := range preferred {
		if id == coordID {
			continue
		}
		replica := c.nodes[id]
		if !c.reachable(coordID, id) {
			if c.placeHint(coordID, id, key, digest, v, spare, usedSpare) {
				acks++
			}
			continue
		}
		msg := Message{Kind: MsgWrite, From: coordID, To: id, Key: key, Version: v}
		delivered, derr := c.deliver(msg, func() error {
			_, err := c.persistVersion(replica, digest, v)
			return err
		})
		if derr != nil {
			if firstErr == nil && errors.Is(derr, ErrStorage) {
				firstErr = derr
			}
			continue
		}
		if delivered {
			acks++
			continue
		}
		// The replica went away between the reachability check and delivery.
		if c.placeHint(coordID, id, key, digest, v, spare, usedSpare) {
			acks++
		}
	}
	if acks < c.w {
		if firstErr != nil {
			return firstErr
		}
		return quorumError(ErrWriteQuorum, key, acks, c.w)
	}
	return nil
}

// placeHint stores v as a hint for the unreachable preferred node target on
// the first online, unused spare node. It reports whether an acknowledgement
// was obtained.
func (c *Cluster) placeHint(from, target, key, digest string, v *Version, spare []string, used map[string]bool) bool {
	for _, spareID := range spare {
		if used[spareID] || !c.reachable(from, spareID) {
			continue
		}
		used[spareID] = true
		h := &Hint{
			Key:       key,
			Digest:    digest,
			Target:    target,
			WrittenAt: c.clock.Now().UnixNano(),
			Version:   copyVersion(v),
		}
		msg := Message{Kind: MsgHint, From: from, To: spareID, Key: key, Version: v}
		stored, err := c.deliver(msg, func() error {
			return c.storeHint(c.nodes[spareID], h)
		})
		return err == nil && stored
	}
	return false
}

// ---------------------------------------------------------------------------
// Read path

// Get returns the surviving concurrent values of key together with a token
// that summarises every surviving version, tombstones included. It contacts
// the online nodes of the preferred list in order and merges the first R
// replies. If only tombstones survive it returns ErrNotFound with a valid
// token.
//
// After merging, replicas whose live set differs from the result are repaired
// asynchronously; Settle waits for those repairs.
func (c *Cluster) Get(key string) ([]string, string, error) {
	digest := KeyDigest(key)
	preferred, _ := c.placement(key)

	var replies []readReply
	for _, id := range preferred {
		if len(replies) >= c.r {
			break
		}
		if !c.net.Online(id) {
			continue
		}
		node := c.nodes[id]
		var snap []*Version
		msg := Message{Kind: MsgRead, From: ClientID, To: id, Key: key}
		delivered, err := c.deliver(msg, func() error {
			node.mu.Lock()
			snap = node.liveLocked(digest)
			node.mu.Unlock()
			return nil
		})
		if err != nil {
			return nil, "", err
		}
		if delivered {
			replies = append(replies, readReply{node: id, versions: snap})
		}
	}
	if len(replies) < c.r {
		return nil, "", quorumError(ErrReadQuorum, key, len(replies), c.r)
	}

	sets := make([]versionSet, 0, len(replies))
	union := newVersionSet()
	for _, rep := range replies {
		set := newVersionSet(rep.versions)
		sets = append(sets, set)
		for dot, v := range set {
			if cur, ok := union[dot]; ok && !cur.restored {
				// Keep a copy that still carries its value over one that was
				// replayed from a log without it.
				continue
			}
			union[dot] = v
		}
	}
	alive := survivors(union)
	token := FormatContext(tokenOf(alive))

	values := make([]string, 0, len(alive))
	for _, v := range alive {
		if !v.Tombstone && !v.restored {
			values = append(values, v.Value)
		}
	}

	c.scheduleRepairs(key, digest, replies, sets, alive)

	if len(values) == 0 {
		return nil, token, fmt.Errorf("%w: key %s", ErrNotFound, digest)
	}
	return values, token, nil
}

// readReply is one preferred node's answer to a read.
type readReply struct {
	node     string
	versions []*Version
}

// scheduleRepairs writes the merged survivors back to every replica whose live
// set differed from the merge. Each repair runs in its own goroutine so Get
// returns promptly; Settle waits for all of them.
func (c *Cluster) scheduleRepairs(key, digest string, replies []readReply, sets []versionSet, alive []*Version) {
	for i, rep := range replies {
		if sameDots(sets[i], alive) {
			continue
		}
		nodeID := rep.node
		toWrite := alive
		c.repairMu.Lock()
		c.pending++
		c.repairMu.Unlock()
		go func() {
			defer func() {
				c.repairMu.Lock()
				c.pending--
				if c.pending == 0 {
					c.repairCV.Broadcast()
				}
				c.repairMu.Unlock()
			}()
			applied := false
			for _, v := range toWrite {
				node := c.nodes[nodeID]
				msg := Message{Kind: MsgRepair, From: ClientID, To: nodeID, Key: key, Version: v}
				// A target that goes down mid-repair is abandoned silently; it
				// never makes Get fail and leaves no pending work behind.
				delivered, err := c.deliver(msg, func() error {
					added, err := c.persistVersion(node, digest, v)
					if err == nil && added {
						applied = true
					}
					return err
				})
				if err != nil || !delivered {
					return
				}
			}
			if applied {
				c.mu.Lock()
				c.repairs++
				c.mu.Unlock()
			}
		}()
	}
}

func sameDots(set versionSet, alive []*Version) bool {
	if len(set) != len(alive) {
		return false
	}
	for _, v := range alive {
		if _, ok := set[v.Dot]; !ok {
			return false
		}
	}
	return true
}

// Settle waits for the read repairs started by Get calls to finish. A repair
// whose target disappears is abandoned rather than retried.
func (c *Cluster) Settle() {
	c.repairMu.Lock()
	defer c.repairMu.Unlock()
	for c.pending > 0 {
		c.repairCV.Wait()
	}
}

// ---------------------------------------------------------------------------
// Hints

// Handoff delivers every stored hint to its target and deletes it on success.
// A hint strictly older than HintTTL is discarded and counted in
// hints_expired; one exactly HintTTL old is still delivered. Delivery merges
// by the ordinary version rules, so it never rolls back newer data at the
// target. Hints whose holder or target is unreachable stay pending.
func (c *Cluster) Handoff() {
	for _, id := range c.ids {
		node := c.nodes[id]
		node.mu.Lock()
		pending := append([]*Hint(nil), node.hints...)
		node.mu.Unlock()
		for _, h := range pending {
			if !c.net.Online(id) {
				continue
			}
			age := c.clock.Now().Sub(time.Unix(0, h.WrittenAt))
			if age > HintTTL {
				c.removeHint(node, h)
				c.mu.Lock()
				c.expired++
				c.mu.Unlock()
				continue
			}
			target := c.nodes[h.Target]
			msg := Message{Kind: MsgHint, From: id, To: h.Target, Key: h.Key, Version: h.Version}
			delivered, err := c.deliver(msg, func() error {
				_, err := c.persistVersion(target, h.Digest, h.Version)
				return err
			})
			if err != nil || !delivered {
				continue
			}
			c.removeHint(node, h)
		}
	}
}

// removeHint deletes h from the node's pending list, if it is still there.
func (c *Cluster) removeHint(n *nodeState, h *Hint) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for i, cur := range n.hints {
		if cur == h {
			n.hints = append(n.hints[:i], n.hints[i+1:]...)
			return
		}
	}
}
