package kv

import (
	"fmt"
	"sort"
)

const maxNodes = 5

// Option customises a Cluster created by NewCluster.
type Option func(*config) error

type config struct {
	network Network
	logs    map[string]LogStore
	clock   Clock
}

// WithNetwork injects the network. The cluster calls it for liveness, link
// checks and the before/after delivery hooks; it applies deliveries itself.
func WithNetwork(n Network) Option {
	return func(c *config) error {
		if n == nil {
			return fmt.Errorf("%w: nil network", ErrConfig)
		}
		c.network = n
		return nil
	}
}

// WithLogs injects each node's append-only log. A missing node, or a nil map,
// gets a fresh in-memory log. To simulate a restart, build a new Cluster from
// the same stores.
func WithLogs(logs map[string]LogStore) Option {
	return func(c *config) error {
		c.logs = logs
		return nil
	}
}

// WithClock injects the clock used to age hints.
func WithClock(clock Clock) Option {
	return func(c *config) error {
		if clock == nil {
			return fmt.Errorf("%w: nil clock", ErrConfig)
		}
		c.clock = clock
		return nil
	}
}

func (c *config) apply(opts []Option) error {
	for _, opt := range opts {
		if opt == nil {
			return fmt.Errorf("%w: nil option", ErrConfig)
		}
		if err := opt(c); err != nil {
			return err
		}
	}
	return nil
}

func validateQuorums(n, r, w int) error {
	if n < 1 || n > maxNodes {
		return fmt.Errorf("%w: N=%d, want 1..%d", ErrConfig, n, maxNodes)
	}
	if r < 1 || r > n {
		return fmt.Errorf("%w: R=%d, want 1..N=%d", ErrConfig, r, n)
	}
	if w < 1 || w > n {
		return fmt.Errorf("%w: W=%d, want 1..N=%d", ErrConfig, w, n)
	}
	return nil
}

func nodeIDs() []string {
	ids := make([]string, 0, maxNodes)
	for i := 1; i <= maxNodes; i++ {
		ids = append(ids, fmt.Sprintf("n%d", i))
	}
	sort.Strings(ids)
	return ids
}
