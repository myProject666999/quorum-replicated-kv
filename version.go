package kv

import "sort"

// Dot identifies the version a node wrote: the node id and a count that is
// never reused for an acknowledged write.
type Dot struct {
	Node  string
	Count uint64
}

// Version is one causally tagged value of a key. A tombstone carries a
// deletion instead of a value.
type Version struct {
	Dot       Dot
	Context   Context
	Value     string
	Tombstone bool

	// restored marks a version recovered from a log. Logs never contain
	// values, so a restored version carries causal metadata (its dot, its
	// context and the evictions it causes) but no readable value.
	restored bool
}

// coveredBy reports whether other's writing context already observed this
// version's dot.
func (v *Version) coveredBy(other Context) bool {
	return other[v.Dot.Node] >= v.Dot.Count
}

func copyVersion(v *Version) *Version {
	if v == nil {
		return nil
	}
	return &Version{
		Dot:       v.Dot,
		Context:   copyContext(v.Context),
		Value:     v.Value,
		Tombstone: v.Tombstone,
		restored:  v.restored,
	}
}

// versionSet indexes versions by dot. Two versions with the same dot are the
// same write delivered twice.
type versionSet map[Dot]*Version

func newVersionSet(sets ...[]*Version) versionSet {
	out := make(versionSet)
	for _, set := range sets {
		for _, v := range set {
			out[v.Dot] = v
		}
	}
	return out
}

// survivors returns the versions not evicted by another version: a version is
// evicted exactly when another version's context covers its dot. The result
// is ordered by dot node, then dot count.
func survivors(set versionSet) []*Version {
	out := make([]*Version, 0, len(set))
	for _, v := range set {
		evicted := false
		for _, other := range set {
			if other == v {
				continue
			}
			if v.coveredBy(other.Context) {
				evicted = true
				break
			}
		}
		if !evicted {
			out = append(out, v)
		}
	}
	sortVersions(out)
	return out
}

func sortVersions(vs []*Version) {
	sort.Slice(vs, func(i, j int) bool {
		if vs[i].Dot.Node != vs[j].Dot.Node {
			return vs[i].Dot.Node < vs[j].Dot.Node
		}
		return vs[i].Dot.Count < vs[j].Dot.Count
	})
}

// tokenOf takes the per-node maximum of the dots and contexts of the given
// versions: the token is the join of everything a read returned.
func tokenOf(versions []*Version) Context {
	token := Context{}
	for _, v := range versions {
		if v.Dot.Count > token[v.Dot.Node] {
			token[v.Dot.Node] = v.Dot.Count
		}
		mergeMax(token, v.Context)
	}
	return token
}
