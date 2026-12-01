package kv

// Metrics is a point-in-time snapshot of the cluster's counters.
type Metrics struct {
	// HintsPending is the number of hints currently stored on spare nodes.
	HintsPending int64
	// HintsExpired is the number of hints discarded by Handoff for being
	// strictly older than HintTTL.
	HintsExpired int64
	// RepairsApplied is the number of nodes to which Get wrote back a merged
	// read result.
	RepairsApplied int64
	// LogTruncatedBytes is the total torn-tail byte count discarded when the
	// cluster opened its logs.
	LogTruncatedBytes int64
}

// Metric names as reported by Metrics.Map.
const (
	MetricHintsPending      = "hints_pending"
	MetricHintsExpired      = "hints_expired"
	MetricRepairsApplied    = "repairs_applied"
	MetricLogTruncatedBytes = "log_truncated_bytes"
)

// Map returns the counters keyed by their documented metric names.
func (m Metrics) Map() map[string]int64 {
	return map[string]int64{
		MetricHintsPending:      m.HintsPending,
		MetricHintsExpired:      m.HintsExpired,
		MetricRepairsApplied:    m.RepairsApplied,
		MetricLogTruncatedBytes: m.LogTruncatedBytes,
	}
}

// Get returns one counter by metric name, or 0 for an unknown name.
func (m Metrics) Get(name string) int64 {
	return m.Map()[name]
}
