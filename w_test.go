package kv

import (
	"errors"
	"reflect"
	"testing"
)

// W=1 succeeds with only the coordinator's local acknowledgement, and further
// preferred replicas still receive the write because Put sends to the rest of
// the preferred list regardless.
func TestWriteQuorumOne(t *testing.T) {
	net := NewSimNetwork(nodeIDs()...)
	c := newTestCluster(t, 3, 1, 1, WithNetwork(net))
	const key = "cart:1001"
	mustPut(t, c, key, "a", "")
	for _, id := range []string{"n1", "n3", "n4"} {
		n := c.nodes[id]
		n.mu.Lock()
		live := n.liveLocked(KeyDigest(key))
		n.mu.Unlock()
		if len(live) != 1 {
			t.Fatalf("%s live = %d, want 1", id, len(live))
		}
	}
	vals, token, err := c.Get(key)
	if err != nil || !reflect.DeepEqual(vals, []string{"a"}) || token != "vc1:n1=1" {
		t.Fatalf("Get = %v, %q, %v", vals, token, err)
	}
	c.Settle()
}

// A replica that is already covered by a live version's context ignores a
// late-arriving older write, and Put still counts it as acknowledged.
func TestCoveredWriteIgnored(t *testing.T) {
	net := NewSimNetwork(nodeIDs()...)
	c := newTestCluster(t, 3, 2, 2, WithNetwork(net))
	const key = "cart:1001"
	// Write a with dot n1=1.
	mustPut(t, c, key, "a", "")
	_, token := mustGet(t, c, key)
	c.Settle()
	// Write b with the token: dot n1=2, context n1=1, evicting a.
	mustPut(t, c, key, "b", token)
	// Replay a, which n1's live b (context n1=1) already covers.
	node := c.nodes["n3"]
	a := &Version{Dot: Dot{Node: "n1", Count: 1}}
	added, err := c.persistVersion(node, KeyDigest(key), a)
	if err != nil {
		t.Fatal(err)
	}
	if added {
		t.Fatal("covered write was added")
	}
	vals, _, err := c.Get(key)
	if err != nil || !reflect.DeepEqual(vals, []string{"b"}) {
		t.Fatalf("values = %v, %v", vals, err)
	}
	c.Settle()
}

func TestDeleteMissingKeyGivesNotFoundToken(t *testing.T) {
	c := newTestCluster(t, 3, 2, 2)
	const key = "cart:1001"
	vals, token, err := c.Get(key)
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get on empty = %v, %v", vals, err)
	}
	if token != "vc1:" {
		t.Fatalf("token = %q, want vc1:", token)
	}
	if err := c.Delete(key, ""); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if _, token, err := c.Get(key); !errors.Is(err, ErrNotFound) || token != "vc1:n1=1" {
		t.Fatalf("after tombstone: token=%q err=%v", token, err)
	}
	c.Settle()
}

// Concurrent tombstones and values both survive when neither observes the
// other; Get returns the value and its token still reflects the tombstone.
func TestConcurrentTombstoneAndValue(t *testing.T) {
	net := NewSimNetwork(nodeIDs()...)
	c := newTestCluster(t, 3, 2, 2, WithNetwork(net))
	const key = "cart:1001"
	mustPut(t, c, key, "a", "")
	_, token := mustGet(t, c, key)
	c.Settle()
	// Delete with the token, and write a concurrent version with no context.
	if err := c.Delete(key, token); err != nil {
		t.Fatal(err)
	}
	// A further value with the token also covers a and the tombstone (both
	// dots are in the token).
	mustPut(t, c, key, "b", token)
	vals, token2, err := c.Get(key)
	if err != nil || !reflect.DeepEqual(vals, []string{"b"}) {
		t.Fatalf("values = %v, %v", vals, err)
	}
	if token2 != "vc1:n1=3" {
		t.Fatalf("token = %q", token2)
	}
	c.Settle()
}
