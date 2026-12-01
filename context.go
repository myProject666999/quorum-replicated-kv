package kv

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
)

// Context is the set of per-node write counts a version carries. The count
// for node n records that the writer had observed n's n-th version of the
// key (or a version causally after it).
type Context map[string]uint64

// ParseContext parses a context token. Both "" and "vc1:" denote the empty
// context. Any other prefix is ErrBadContext.
//
// The body is a comma separated list of node=count pairs. Counts are
// decimal unsigned integers. Duplicate nodes keep their maximum count.
func ParseContext(s string) (Context, error) {
	if s == "" {
		return Context{}, nil
	}
	if !strings.HasPrefix(s, "vc1:") {
		return nil, fmt.Errorf("%w: missing vc1 prefix", ErrBadContext)
	}
	ctx := Context{}
	body := s[len("vc1:"):]
	if body == "" {
		return ctx, nil
	}
	for _, pair := range strings.Split(body, ",") {
		node, countStr, ok := strings.Cut(pair, "=")
		if !ok || node == "" || countStr == "" {
			return nil, fmt.Errorf("%w: malformed pair %q", ErrBadContext, pair)
		}
		if strings.ContainsAny(node, " ,=") {
			return nil, fmt.Errorf("%w: malformed node %q", ErrBadContext, node)
		}
		count, err := strconv.ParseUint(countStr, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("%w: malformed count %q", ErrBadContext, countStr)
		}
		if count > ctx[node] {
			ctx[node] = count
		}
	}
	return ctx, nil
}

// FormatContext renders a context as a vc1 token with node names in
// ascending order. The empty context renders as "vc1:".
func FormatContext(ctx Context) string {
	nodes := make([]string, 0, len(ctx))
	for node := range ctx {
		nodes = append(nodes, node)
	}
	sort.Strings(nodes)
	var b strings.Builder
	b.WriteString("vc1:")
	for i, node := range nodes {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(node)
		b.WriteByte('=')
		b.WriteString(strconv.FormatUint(ctx[node], 10))
	}
	return b.String()
}

// mergeMax raises dst to the per-node maximum of dst and src.
func mergeMax(dst, src Context) {
	for node, count := range src {
		if count > dst[node] {
			dst[node] = count
		}
	}
}

func copyContext(ctx Context) Context {
	out := make(Context, len(ctx))
	for node, count := range ctx {
		out[node] = count
	}
	return out
}
