package kv

import (
	"errors"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

// Spec walkthrough: two concurrent writes from n1 both survive because an
// empty context never evicts, and the token reports n1=2.
func TestConcurrentWritesSurvive(t *testing.T) {
	c := newTestCluster(t, 3, 2, 2)
	const key = "cart:1001" // preferred n1, n3, n4
	mustPut(t, c, key, "a", "")
	mustPut(t, c, key, "b", "")
	vals, token := mustGet(t, c, key)
	if !reflect.DeepEqual(sorted(vals), []string{"a", "b"}) {
		t.Fatalf("values = %v", vals)
	}
	if token != "vc1:n1=2" {
		t.Fatalf("token = %q, want vc1:n1=2", token)
	}
	c.Settle()
}

// Spec walkthrough continued (only n1 offline): n3 takes over with the token,
// its new dot's context evicts both earlier values, the hint for n1 lands on
// the first spare node n5, and the token grows to vc1:n1=2,n3=1. When n1
// returns holding a and b, the read merges only c and repair rewrites n1;
// Handoff then changes nothing there and deletes the hint.
func TestCoordinatorSwitchHintAndRepair(t *testing.T) {
	net := NewSimNetwork(nodeIDs()...)
	c := newTestCluster(t, 3, 2, 2, WithNetwork(net))
	const key = "cart:1001" // preferred n1, n3, n4; spare n5, n2

	mustPut(t, c, key, "a", "")
	mustPut(t, c, key, "b", "")
	_, token := mustGet(t, c, key)
	c.Settle()
	if token != "vc1:n1=2" {
		t.Fatalf("token = %q", token)
	}

	net.SetOnline("n1", false)
	mustPut(t, c, key, "c", token)
	if got := c.Metrics().HintsPending; got != 1 {
		t.Fatalf("hints_pending = %d, want 1", got)
	}
	// n3 and n4 answer the read, so it succeeds; the hint on n5 is invisible.
	vals, token2, err := c.Get(key)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(vals, []string{"c"}) {
		t.Fatalf("values = %v, want [c]", vals)
	}
	if token2 != "vc1:n1=2,n3=1" {
		t.Fatalf("token = %q, want vc1:n1=2,n3=1", token2)
	}
	c.Settle()

	// n1 comes back holding a and b. A read merges replies from n1 and n3;
	// c's context (n1=2) evicts both, and repair leaves only c on n1.
	net.SetOnline("n1", true)
	vals, token3, err := c.Get(key)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(vals, []string{"c"}) {
		t.Fatalf("values = %v, want [c]", vals)
	}
	if token3 != "vc1:n1=2,n3=1" {
		t.Fatalf("token = %q", token3)
	}
	c.Settle()
	n1 := c.nodes["n1"]
	n1.mu.Lock()
	live := n1.liveLocked(KeyDigest(key))
	n1.mu.Unlock()
	if len(live) != 1 || live[0].Dot != (Dot{Node: "n3", Count: 1}) {
		t.Fatalf("n1 after repair = %v", live)
	}

	// The hint for n1 carries a dot n1 already has, so Handoff changes
	// nothing and deletes it.
	c.Handoff()
	if got := c.Metrics().HintsPending; got != 0 {
		t.Fatalf("hints_pending after Handoff = %d", got)
	}
	values, _, err := c.Get(key)
	if err != nil || !reflect.DeepEqual(values, []string{"c"}) {
		t.Fatalf("values after handoff = %v, %v", values, err)
	}
	c.Settle()
}

// Spec's read-quorum illustration: with n1 and n4 offline a Put is still
// coordinated by n3 (local ack plus hints on n5 and n2 = 3 acks), but the
// following Get reaches only n3 and fails with ErrReadQuorum: got 1, need 2.
func TestReadQuorumAfterSplit(t *testing.T) {
	net := NewSimNetwork(nodeIDs()...)
	c := newTestCluster(t, 3, 2, 2, WithNetwork(net))
	const key = "cart:1001" // preferred n1, n3, n4; spare n5, n2

	net.SetOnline("n1", false)
	net.SetOnline("n4", false)
	mustPut(t, c, key, "v", "")
	if got := c.Metrics().HintsPending; got != 2 {
		t.Fatalf("hints_pending = %d, want 2", got)
	}
	vals, token, err := c.Get(key)
	if !errors.Is(err, ErrReadQuorum) {
		t.Fatalf("Get = %v, %v; want ErrReadQuorum", vals, err)
	}
	if token != "" {
		t.Fatalf("token = %q, want empty on a failed read", token)
	}
	// The error names the key by digest only.
	msg := err.Error()
	if !strings.Contains(msg, "5bce529e") || strings.Contains(msg, "cart:1001") {
		t.Fatalf("error text = %q", msg)
	}
	if !strings.Contains(msg, "got 1, need 2") {
		t.Fatalf("error text = %q", msg)
	}
}

// Spec interleaving: a paused p write cannot be ignored in favour of a later
// q write that does not causally follow it.
func TestInterleavedWritesBothKept(t *testing.T) {
	net := NewSimNetwork(nodeIDs()...)
	c := newTestCluster(t, 3, 2, 2, WithNetwork(net))
	const key = "cart:1002" // preferred n2, n4, n3

	paused := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	net.AddBeforeHook(func(m *Message) {
		if m.Kind == MsgWrite && m.To == "n4" && m.Version != nil && m.Version.Value == "p" {
			once.Do(func() {
				close(paused)
				<-release
			})
		}
	})

	var wg sync.WaitGroup
	wg.Add(1)
	var pErr error
	go func() {
		defer wg.Done()
		pErr = c.Put(key, "p", "")
	}()
	<-paused // p is durable on n2, about to be sent to n4

	if err := c.Put(key, "q", ""); err != nil {
		t.Fatalf("Put q: %v", err)
	}
	close(release)
	wg.Wait()
	if pErr != nil {
		t.Fatalf("Put p: %v", pErr)
	}

	vals, token := mustGet(t, c, key)
	if !reflect.DeepEqual(sorted(vals), []string{"p", "q"}) {
		t.Fatalf("values = %v, want p and q", vals)
	}
	if token != "vc1:n2=2" {
		t.Fatalf("token = %q", token)
	}
	c.Settle()
	for _, id := range []string{"n2", "n4", "n3"} {
		n := c.nodes[id]
		n.mu.Lock()
		live := n.liveLocked(KeyDigest(key))
		n.mu.Unlock()
		if len(live) != 2 {
			t.Fatalf("%s has %d live versions, want 2", id, len(live))
		}
	}
}

// Spec failure residue: a lone coordinator persists but cannot reach the
// write quorum; nothing rolls back, no spare is available so no hint is left,
// and after recovery the read sees the value.
func TestWriteQuorumFailureLeavesNoHint(t *testing.T) {
	net := NewSimNetwork(nodeIDs()...)
	c := newTestCluster(t, 3, 2, 2, WithNetwork(net))
	const key = "user:7" // preferred n5, n2, n4; spare n3, n1

	for _, id := range []string{"n2", "n4", "n3", "n1"} {
		net.SetOnline(id, false)
	}
	err := c.Put(key, "v", "")
	if !errors.Is(err, ErrWriteQuorum) {
		t.Fatalf("Put error = %v, want ErrWriteQuorum", err)
	}
	if got := c.Metrics().HintsPending; got != 0 {
		t.Fatalf("hints_pending = %d, want 0", got)
	}

	for _, id := range nodeIDs() {
		net.SetOnline(id, true)
	}
	vals, token := mustGet(t, c, key)
	if !reflect.DeepEqual(vals, []string{"v"}) {
		t.Fatalf("values = %v, want [v]", vals)
	}
	if token != "vc1:n5=1" {
		t.Fatalf("token = %q", token)
	}
	c.Settle()
}

func TestNoCoordinatorAndBadContext(t *testing.T) {
	net := NewSimNetwork(nodeIDs()...)
	c := newTestCluster(t, 3, 2, 2, WithNetwork(net))
	const key = "user:7"
	net.SetOnline("n5", false)
	net.SetOnline("n2", false)
	net.SetOnline("n4", false)
	if err := c.Put(key, "v", ""); !errors.Is(err, ErrNoCoordinator) {
		t.Fatalf("Put error = %v, want ErrNoCoordinator", err)
	}
	net.SetOnline("n5", true)
	if _, _, err := c.Get(key); !errors.Is(err, ErrBadContext) {
		// Get does not parse tokens; this branch only verifies Put below.
		_ = err
	}
	if err := c.Put(key, "v", "vc9:n5=1"); !errors.Is(err, ErrBadContext) {
		t.Fatalf("Put bad ctx = %v, want ErrBadContext", err)
	}
}

func TestDeleteTombstone(t *testing.T) {
	c := newTestCluster(t, 3, 2, 2)
	const key = "cart:1001"
	mustPut(t, c, key, "a", "")
	_, token := mustGet(t, c, key)
	if err := c.Delete(key, token); err != nil {
		t.Fatal(err)
	}
	vals, token2, err := c.Get(key)
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get after delete = %v, %v", vals, err)
	}
	// The delete is a version with dot n1=2, so the token still reflects it.
	if token2 != "vc1:n1=2" {
		t.Fatalf("token = %q", token2)
	}
	c.Settle()

	// A later write with that token can still be read.
	mustPut(t, c, key, "b", token2)
	vals, _, err = c.Get(key)
	if err != nil || !reflect.DeepEqual(vals, []string{"b"}) {
		t.Fatalf("values = %v, %v", vals, err)
	}
	c.Settle()
}

// Read repair must not fail Get when the target disappears, and must not
// leave pending work behind.
func TestRepairTargetOfflineDoesNotFailGet(t *testing.T) {
	net := NewSimNetwork(nodeIDs()...)
	c := newTestCluster(t, 3, 2, 2, WithNetwork(net))
	const key = "cart:1001"
	mustPut(t, c, key, "a", "")
	_, token := mustGet(t, c, key)
	c.Settle()

	net.SetOnline("n1", false)
	mustPut(t, c, key, "c", token)
	// Drop the n3/n4 repairs by taking both away as the read completes.
	net.AddBeforeHook(func(m *Message) {
		if m.Kind == MsgRepair {
			net.SetOnline(m.To, false)
		}
	})
	net.SetOnline("n1", false)
	// Only n3 and n4 are left, and both are preferred.
	vals, _, err := c.Get(key)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if !reflect.DeepEqual(vals, []string{"c"}) {
		t.Fatalf("values = %v", vals)
	}
	c.Settle() // must return; repairs were abandoned
	if got := c.Metrics().RepairsApplied; got != 0 {
		t.Fatalf("repairs_applied = %d, want 0 (all targets vanished)", got)
	}
}

func TestHintExpiryBoundary(t *testing.T) {
	clock := NewManualClock(time.Unix(1_700_000_000, 0))
	net := NewSimNetwork(nodeIDs()...)
	c := newTestCluster(t, 3, 2, 2, WithNetwork(net), WithClock(clock))
	const key = "cart:1001" // preferred n1, n3, n4; spare n5, n2

	// Make n1 unreachable so the n3 coordinated write leaves one hint on n5
	// while n4 acknowledges, reaching W with n3 itself.
	net.SetOnline("n1", false)
	mustPut(t, c, key, "a", "") // coordinator n3: local ack + n4 ack + hint
	if got := c.Metrics().HintsPending; got != 1 {
		t.Fatalf("hints_pending = %d, want 1", got)
	}
	// Reaching the target requires it to be up.
	net.SetOnline("n1", true)

	// Exactly ten minutes later the hint is still delivered.
	clock.Advance(HintTTL)
	c.Handoff()
	if got := c.Metrics().HintsPending; got != 0 {
		t.Fatalf("hints_pending at exactly TTL = %d, want 0", got)
	}
	if got := c.Metrics().HintsExpired; got != 0 {
		t.Fatalf("hints_expired at exactly TTL = %d, want 0", got)
	}

	// One nanosecond past the TTL is expired and dropped.
	net.SetOnline("n1", false)
	mustPut(t, c, key, "b", "")
	net.SetOnline("n1", true)
	clock.Advance(HintTTL + time.Nanosecond)
	c.Handoff()
	if got := c.Metrics().HintsPending; got != 0 {
		t.Fatalf("hints_pending after expiry = %d, want 0", got)
	}
	if got := c.Metrics().HintsExpired; got != 1 {
		t.Fatalf("hints_expired = %d, want 1", got)
	}
}

func TestHintNotVisibleToReads(t *testing.T) {
	net := NewSimNetwork(nodeIDs()...)
	c := newTestCluster(t, 3, 2, 2, WithNetwork(net))
	const key = "cart:1001" // preferred n1, n3, n4
	mustPut(t, c, key, "a", "")

	// Only n3 and n4 stay up: a read can still meet R from them.
	net.SetOnline("n1", false)
	mustPut(t, c, key, "b", "")
	// The second write left a hint on n5; reads never consult n5.
	vals, token := mustGet(t, c, key)
	if !reflect.DeepEqual(sorted(vals), []string{"a", "b"}) {
		t.Fatalf("values = %v", vals)
	}
	if token != "vc1:n1=1,n3=1" {
		t.Fatalf("token = %q", token)
	}
	c.Settle()
}

func TestHandoffMergesWithoutRollback(t *testing.T) {
	clock := NewManualClock(time.Unix(1_700_000_000, 0))
	net := NewSimNetwork(nodeIDs()...)
	c := newTestCluster(t, 3, 2, 2, WithNetwork(net), WithClock(clock))
	const key = "cart:1001" // preferred n1, n3, n4; spare n5, n2

	// n1 is down; n3 writes a hint for it on n5.
	net.SetOnline("n1", false)
	mustPut(t, c, key, "old", "")
	if got := c.Metrics().HintsPending; got != 1 {
		t.Fatalf("hints_pending = %d", got)
	}
	// n1 returns and receives newer data directly: a write from n1 that
	// observes the earlier context.
	net.SetOnline("n1", true)
	mustPut(t, c, key, "new", "vc1:n1=1,n3=1")
	// Delivering the older hinted write must not roll anything back.
	c.Handoff()
	vals, _ := mustGet(t, c, key)
	if !reflect.DeepEqual(vals, []string{"new"}) {
		t.Fatalf("values = %v, want [new]", vals)
	}
	if got := c.Metrics().HintsPending; got != 0 {
		t.Fatalf("hints_pending = %d, want 0", got)
	}
	c.Settle()
}
