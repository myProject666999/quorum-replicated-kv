package kv

import (
	"errors"
	"fmt"
)

// Sentinel errors returned by the cluster. Use errors.Is to test for them;
// most are wrapped with additional, non-sensitive detail.
var (
	// ErrConfig reports an invalid cluster configuration or option.
	ErrConfig = errors.New("kv: invalid configuration")
	// ErrBadContext reports a context token that is not vc1 (or the empty
	// string, which is accepted as an empty context).
	ErrBadContext = errors.New("kv: bad context token")
	// ErrNoCoordinator reports that no node of the preferred list is online.
	ErrNoCoordinator = errors.New("kv: no coordinator")
	// ErrReadQuorum reports that fewer than R preferred replicas answered.
	ErrReadQuorum = errors.New("kv: read quorum not reached")
	// ErrWriteQuorum reports that fewer than W replicas acknowledged a write.
	ErrWriteQuorum = errors.New("kv: write quorum not reached")
	// ErrNotFound reports that every value known for the key is a tombstone.
	ErrNotFound = errors.New("kv: not found")
	// ErrUnsupportedLog reports a log file whose format version is newer
	// than this implementation understands. The file is never modified.
	ErrUnsupportedLog = errors.New("kv: unsupported log format")
	// ErrCorruptLog reports an intact-looking log with a checksum failure in
	// the middle. The wrapped error names the 1-based record number.
	ErrCorruptLog = errors.New("kv: corrupt log")
	// ErrStorage reports a failure while reading or writing a node's local
	// append-only log.
	ErrStorage = errors.New("kv: storage error")
	// ErrUnreachable is returned by Network implementations when a message
	// cannot be delivered.
	ErrUnreachable = errors.New("kv: unreachable")
)

// quorumError decorates a quorum error with the hashed key and the counts.
func quorumError(base error, key string, got, need int) error {
	return fmt.Errorf("%w: key %s: got %d, need %d", base, KeyDigest(key), got, need)
}
