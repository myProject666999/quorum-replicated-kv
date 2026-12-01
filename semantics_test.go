package kv

import (
	"errors"
	"reflect"
	"testing"
)

// A replica that only saw b (not a) hands out vc1:n1=2 to a client; the client
// then writes c, which evicts the a it never saw. This is the accepted
// consequence of a token that only carries per-node maxima, and the design
// notes document it explicitly.
func TestPartialReplicaTokenEvictsUnseenValue(t *testing.T) {
	net := NewSimNetwork(nodeIDs()...)
	c := newTestCluster(t, 3, 2, 2, WithNetwork(net))
	const key = "cart:1001" // preferred n1, n3, n4

	// Write a and b with empty contexts: two concurrent versions.
	mustPut(t, c, key, "a", "")
	mustPut(t, c, key, "b", "")

	// Make n3 look like the only surviving replica of a partial state: it has
	// both dots, which is exactly the token vc1:n1=2. The client reading it
	// would write c and lose a, which is the documented hazard.
	_, token := mustGet(t, c, key)
	if token != "vc1:n1=2" {
		t.Fatalf("token = %q", token)
	}
	mustPut(t, c, key, "c", token)
	vals, token2, err := mustGet2(t, c, key)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(vals, []string{"c"}) {
		t.Fatalf("values = %v, want [c]", vals)
	}
	if token2 != "vc1:n1=3" {
		t.Fatalf("token = %q", token2)
	}
	c.Settle()
}

func mustGet2(t *testing.T, c *Cluster, key string) ([]string, string, error) {
	t.Helper()
	return c.Get(key)
}

// An empty context never covers a dot, so a version with a lower count at the
// same node is not dropped merely for being older looking.
func TestEmptyContextNeverEvicts(t *testing.T) {
	set := newVersionSet([]*Version{
		{Dot: Dot{Node: "n1", Count: 1}},
		{Dot: Dot{Node: "n1", Count: 2}},
		{Dot: Dot{Node: "n2", Count: 7}},
	})
	if got := survivors(set); len(got) != 3 {
		t.Fatalf("survivors = %d, want 3", len(got))
	}
	// Sorting is by dot node, then count.
	got := survivors(set)
	if got[0].Dot != (Dot{"n1", 1}) || got[1].Dot != (Dot{"n1", 2}) || got[2].Dot != (Dot{"n2", 7}) {
		t.Fatalf("order = %v", []Dot{got[0].Dot, got[1].Dot, got[2].Dot})
	}
}

// A version whose context covers its own dot is still evicted by any other
// version's context that covers it; the rule looks at the other context.
func TestEvictionUsesOtherContext(t *testing.T) {
	a := &Version{Dot: Dot{Node: "n1", Count: 1}}
	self := &Version{Dot: Dot{Node: "n1", Count: 2}, Context: Context{"n1": 2}}
	other := &Version{Dot: Dot{Node: "n3", Count: 1}, Context: Context{"n1": 2}}
	set := newVersionSet([]*Version{a, self, other})
	got := survivors(set)
	if len(got) != 1 || got[0].Dot != other.Dot {
		t.Fatalf("survivors = %v", got)
	}
}

// R and W interact with preferred ordering: Get takes the first R online
// preferred nodes, not any R.
func TestReadUsesFirstROnlinePreferred(t *testing.T) {
	net := NewSimNetwork(nodeIDs()...)
	c := newTestCluster(t, 3, 2, 3, WithNetwork(net))
	const key = "cart:1001"     // preferred n1, n3, n4
	mustPut(t, c, key, "a", "") // ack on n1, n3, n4
	// n3 is skipped; n1 and n4 answer.
	net.SetOnline("n3", true)
	seen := []string{}
	net.AddBeforeHook(func(m *Message) {
		if m.Kind == MsgRead {
			seen = append(seen, m.To)
		}
	})
	net.SetOnline("n1", false)
	vals, token, err := c.Get(key)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if len(seen) != 2 || seen[0] != "n3" || seen[1] != "n4" {
		t.Fatalf("read targets = %v, want [n3 n4]", seen)
	}
	if !reflect.DeepEqual(vals, []string{"a"}) {
		t.Fatalf("values = %v", vals)
	}
	if token != "vc1:n1=1" {
		t.Fatalf("token = %q", token)
	}
	c.Settle()
}

func TestReadQuorumCountsOfflinePreferred(t *testing.T) {
	net := NewSimNetwork(nodeIDs()...)
	c := newTestCluster(t, 3, 3, 2, WithNetwork(net))
	const key = "cart:1001"
	mustPut(t, c, key, "a", "")
	net.SetOnline("n4", false)
	if _, _, err := c.Get(key); !errors.Is(err, ErrReadQuorum) {
		t.Fatalf("err = %v, want ErrReadQuorum", err)
	}
	c.Settle()
}
