package kv

import (
	"sort"
	"testing"
)

func newTestCluster(t *testing.T, n, r, w int, opts ...Option) *Cluster {
	t.Helper()
	c, err := NewCluster(n, r, w, opts...)
	if err != nil {
		t.Fatalf("NewCluster(%d,%d,%d): %v", n, r, w, err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

func sorted(vals []string) []string {
	out := append([]string(nil), vals...)
	sort.Strings(out)
	return out
}

func mustPut(t *testing.T, c *Cluster, key, val, ctx string) {
	t.Helper()
	if err := c.Put(key, val, ctx); err != nil {
		t.Fatalf("Put(%s,%s,%q): %v", key, val, ctx, err)
	}
}

func mustGet(t *testing.T, c *Cluster, key string) ([]string, string) {
	t.Helper()
	vals, token, err := c.Get(key)
	if err != nil {
		t.Fatalf("Get(%s): %v", key, err)
	}
	return vals, token
}
