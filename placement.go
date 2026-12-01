package kv

import (
	"crypto/sha256"
	"encoding/binary"
	"sort"
)

// scoreNode computes the placement score of node for key: the first eight
// bytes of SHA-256(key || 0x00 || node), read as a big-endian unsigned
// integer.
func scoreNode(key, node string) uint64 {
	h := sha256.New()
	h.Write([]byte(key))
	h.Write([]byte{0})
	h.Write([]byte(node))
	sum := h.Sum(nil)
	return binary.BigEndian.Uint64(sum[:8])
}

// ranking returns every known node ordered by descending score, ties broken
// by ascending node id.
func (c *Cluster) ranking(key string) []string {
	type scored struct {
		node  string
		score uint64
	}
	all := make([]scored, 0, len(c.ids))
	for _, node := range c.ids {
		all = append(all, scored{node, scoreNode(key, node)})
	}
	sort.Slice(all, func(i, j int) bool {
		if all[i].score != all[j].score {
			return all[i].score > all[j].score
		}
		return all[i].node < all[j].node
	})
	out := make([]string, len(all))
	for i, s := range all {
		out[i] = s.node
	}
	return out
}

// placement splits the ranking into the preferred list (first N) and the
// spare list (the rest, in the same order).
func (c *Cluster) placement(key string) (preferred, spare []string) {
	order := c.ranking(key)
	return order[:c.n], order[c.n:]
}
