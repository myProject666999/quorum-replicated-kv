package kv

import (
	"reflect"
	"sync"
	"testing"
)

// A client-side write failure caused by a cut link falls back to a hint on the
// spare node, and the coordinator's own link choice is respected.
func TestCutLinkFallsBackToHint(t *testing.T) {
	net := NewSimNetwork(nodeIDs()...)
	c := newTestCluster(t, 3, 2, 2, WithNetwork(net))
	const key = "cart:1001" // preferred n1, n3, n4; spare n5, n2
	net.SetLink("n1", "n4", false)
	mustPut(t, c, key, "a", "") // n1 + n3 ack; hint for n4 on n5
	if got := c.Metrics().HintsPending; got != 1 {
		t.Fatalf("hints_pending = %d, want 1", got)
	}

	net.SetLink("n1", "n4", true)
	c.Handoff()
	if got := c.Metrics().HintsPending; got != 0 {
		t.Fatalf("hints_pending = %d, want 0", got)
	}
	vals, _ := mustGet(t, c, key)
	if !reflect.DeepEqual(vals, []string{"a"}) {
		t.Fatalf("values = %v", vals)
	}
	c.Settle()
}

// A hint stays pending while its target or its holder is unreachable.
func TestHintStaysPendingWhileTargetDown(t *testing.T) {
	net := NewSimNetwork(nodeIDs()...)
	c := newTestCluster(t, 3, 2, 2, WithNetwork(net))
	const key = "cart:1001"
	net.SetOnline("n1", false)
	mustPut(t, c, key, "a", "")
	// n1 still down: Handoff cannot deliver, hint must remain.
	c.Handoff()
	if got := c.Metrics().HintsPending; got != 1 {
		t.Fatalf("hints_pending = %d, want 1", got)
	}
	// The spare itself going down also leaves the hint untouched.
	net.SetOnline("n5", false)
	c.Handoff()
	if got := c.Metrics().HintsPending; got != 1 {
		t.Fatalf("hints_pending = %d, want 1", got)
	}
}

// Deliveries use the hooks: BeforeDeliver can block a specific message and
// AfterDeliver observes it once applied.
func TestHooksObserveDeliveries(t *testing.T) {
	net := NewSimNetwork(nodeIDs()...)
	c := newTestCluster(t, 3, 2, 2, WithNetwork(net))
	var mu sync.Mutex
	var kinds []MessageKind
	net.AddAfterHook(func(m *Message) {
		mu.Lock()
		kinds = append(kinds, m.Kind)
		mu.Unlock()
	})
	mustPut(t, c, "cart:1001", "a", "")
	mu.Lock()
	defer mu.Unlock()
	if len(kinds) == 0 {
		t.Fatal("no deliveries observed")
	}
	for _, k := range kinds {
		if k != MsgWrite {
			t.Fatalf("unexpected kind %v", k)
		}
	}
}

// A link cut between the reachability check and the hook drops the message;
// the write still reaches W through hints on the spare nodes, which are not
// subject to that hook.
func TestCutDuringDeliveryFallsBackToHint(t *testing.T) {
	net := NewSimNetwork(nodeIDs()...)
	c := newTestCluster(t, 3, 3, 3, WithNetwork(net))
	const key = "cart:1001" // preferred n1, n3, n4; spare n5, n2
	net.AddBeforeHook(func(m *Message) {
		if m.Kind == MsgWrite {
			net.SetOnline(m.To, false)
		}
	})
	if err := c.Put(key, "a", ""); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if got := c.Metrics().HintsPending; got != 2 {
		t.Fatalf("hints_pending = %d, want 2", got)
	}
	for _, id := range []string{"n3", "n4"} {
		n := c.nodes[id]
		n.mu.Lock()
		live := n.liveLocked(KeyDigest(key))
		n.mu.Unlock()
		if len(live) != 0 {
			t.Fatalf("%s received a dropped write", id)
		}
	}
	c.Settle()
}
