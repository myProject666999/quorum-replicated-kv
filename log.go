package kv

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"
)

// Log file format.
//
// A log starts with an 8 byte ASCII header. KVLOG001 stores version records
// only; KVLOG002 adds hint records. Every record is a 4 byte big-endian
// length, the payload, then the payload's CRC32 as a 4 byte big-endian
// integer. The record framing for the payload "abc" is therefore
//
//	00000003 616263 352441c2
//
// Payloads are self-describing; the first byte is the record kind:
//
//	1 version: flags(1), key digest(8), dot node length(1)+node,
//	           dot count(8), context size(4), context node/count pairs
//	2 hint:    target length(1)+target, key digest(8), written-at unix
//	           nanos(8), then a version body (flags first)
//
// Keys are only ever written as the first four bytes of their SHA-256 digest
// in lowercase hex (the same form errors use). Values are never written to
// the log at all: the durable log carries causal metadata, while values live
// in memory. A restarted node therefore keeps every dot it ever acknowledged
// (so a count is never reused) without ever putting client data on disk.
const (
	// LogHeaderV1 is the legacy header: version records only.
	LogHeaderV1 = "KVLOG001"
	// LogHeaderV2 is the current header: version and hint records.
	LogHeaderV2 = "KVLOG002"

	logVersionRecord byte = 1
	logHintRecord    byte = 2
)

// LogStore is a node's durable append-only log. A Cluster takes ownership of
// the log passed through WithLogs; it is the injection point for disk
// behaviour (in-memory, file backed, or a test double that drops an unsynced
// tail).
type LogStore interface {
	// Snapshot returns the full contents in the log file format.
	Snapshot() ([]byte, error)
	// Append makes one record durable. It returns after the record would
	// survive a crash.
	Append(record []byte) error
}

// KeyedVersion is a version record together with the key digest it belongs
// to. The digest is the cluster's key identity; the raw key itself is never
// stored durably.
type KeyedVersion struct {
	Digest  string
	Version *Version
}

// Hint is a version stored on a spare node on behalf of an unreachable
// preferred node. Hints are invisible to reads.
type Hint struct {
	// Key is the raw key when the hint is held in memory; empty for hints
	// recovered from a log, where only the digest survives.
	Key string
	// Digest identifies the key.
	Digest string
	// Target is the preferred node the hint is destined for.
	Target string
	// WrittenAt is the injected-clock time the hint was stored, in unix
	// nanoseconds.
	WrittenAt int64
	// Version is the hinted write.
	Version *Version
}

// Replay is the state recovered from a log.
type Replay struct {
	// Versions are the version records in log order.
	Versions []KeyedVersion
	// Hints are the hint records in log order.
	Hints []*Hint
	// TruncatedBytes is the number of trailing bytes discarded as a torn or
	// unreadable tail.
	TruncatedBytes int64
	// Upgraded reports that a KVLOG001 file was rewritten as KVLOG002.
	Upgraded bool
}

// ParseLog replays log file bytes in either supported format. It does not
// write anything.
func ParseLog(data []byte) (*Replay, error) {
	rep := &Replay{}
	if len(data) == 0 {
		return rep, nil
	}
	payloads, _, truncated, err := scanPayloads(data)
	if err != nil {
		return nil, err
	}
	rep.TruncatedBytes = truncated
	if string(data[:8]) == LogHeaderV1 {
		rep.Upgraded = true
	}
	if err := decodePayloads(payloads, rep); err != nil {
		return nil, err
	}
	return rep, nil
}

// NodeLog is the file backed LogStore for one node.
type NodeLog struct {
	mu             sync.Mutex
	path           string
	file           *os.File
	records        [][]byte
	truncatedBytes int64
}

// OpenNodeLog opens or creates the log at path, replays it and repairs a torn
// tail. A KVLOG001 file is rewritten as KVLOG002 through a temporary file and
// a rename; a failure leaves the original untouched. Any other header returns
// ErrUnsupportedLog without modifying the file. Corruption in the middle of
// the file returns ErrCorruptLog naming the record.
func OpenNodeLog(path string) (*NodeLog, *Replay, error) {
	data, err := os.ReadFile(path)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, nil, fmt.Errorf("%w: %v", ErrStorage, err)
	}
	rep := &Replay{}
	var payloads [][]byte
	switch {
	case len(data) == 0:
		// Brand new file.
	case len(data) < 8:
		return nil, nil, fmt.Errorf("%w: file is too short for a header", ErrUnsupportedLog)
	default:
		var truncated int64
		payloads, _, truncated, err = scanPayloads(data)
		if err != nil {
			return nil, nil, err
		}
		rep.TruncatedBytes = truncated
		rep.Upgraded = string(data[:8]) == LogHeaderV1
		if err := decodePayloads(payloads, rep); err != nil {
			return nil, nil, err
		}
	}
	// Rewrite when creating the file, upgrading it, or dropping a torn tail.
	// The rewrite is atomic, so a failure keeps the old file intact.
	if len(data) < 8 || rep.Upgraded || rep.TruncatedBytes > 0 {
		buf := &bytes.Buffer{}
		buf.WriteString(LogHeaderV2)
		for _, payload := range payloads {
			writeRecord(buf, payload)
		}
		if err := atomicWrite(path, buf.Bytes()); err != nil {
			return nil, nil, err
		}
	}
	file, err := os.OpenFile(path, os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return nil, nil, fmt.Errorf("%w: %v", ErrStorage, err)
	}
	l := &NodeLog{path: path, file: file, truncatedBytes: rep.TruncatedBytes}
	for _, payload := range payloads {
		l.records = append(l.records, append([]byte(nil), payload...))
	}
	return l, rep, nil
}

// Path returns the log's file path.
func (l *NodeLog) Path() string { return l.path }

// TruncatedBytes reports how many tail bytes were discarded on open.
func (l *NodeLog) TruncatedBytes() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.truncatedBytes
}

// Snapshot implements LogStore.
func (l *NodeLog) Snapshot() ([]byte, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	buf := &bytes.Buffer{}
	buf.WriteString(LogHeaderV2)
	for _, rec := range l.records {
		writeRecord(buf, rec)
	}
	return buf.Bytes(), nil
}

// Append implements LogStore.
func (l *NodeLog) Append(record []byte) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	buf := &bytes.Buffer{}
	writeRecord(buf, record)
	if _, err := l.file.Write(buf.Bytes()); err != nil {
		return fmt.Errorf("%w: %v", ErrStorage, err)
	}
	if err := l.file.Sync(); err != nil {
		return fmt.Errorf("%w: %v", ErrStorage, err)
	}
	l.records = append(l.records, append([]byte(nil), record...))
	return nil
}

// Close closes the underlying file. It is safe to call more than once.
func (l *NodeLog) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.file == nil {
		return nil
	}
	err := l.file.Close()
	l.file = nil
	return err
}

// MemLog is an in-memory LogStore, the default when no log is injected.
type MemLog struct {
	mu      sync.Mutex
	records [][]byte
}

// NewMemLog returns an empty in-memory log.
func NewMemLog() *MemLog { return &MemLog{} }

// Snapshot implements LogStore.
func (m *MemLog) Snapshot() ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	buf := &bytes.Buffer{}
	buf.WriteString(LogHeaderV2)
	for _, rec := range m.records {
		writeRecord(buf, rec)
	}
	return buf.Bytes(), nil
}

// Append implements LogStore.
func (m *MemLog) Append(record []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.records = append(m.records, append([]byte(nil), record...))
	return nil
}

// Records returns a copy of the stored payloads. It is intended for tests.
func (m *MemLog) Records() [][]byte {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([][]byte, len(m.records))
	for i, rec := range m.records {
		out[i] = append([]byte(nil), rec...)
	}
	return out
}

// EncodeRecord frames a payload as a log record. It is exported so callers
// can verify on-disk framing.
func EncodeRecord(payload []byte) []byte {
	buf := &bytes.Buffer{}
	writeRecord(buf, payload)
	return buf.Bytes()
}

func writeRecord(buf *bytes.Buffer, payload []byte) {
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(len(payload)))
	buf.Write(hdr[:])
	buf.Write(payload)
	binary.BigEndian.PutUint32(hdr[:], crc32.ChecksumIEEE(payload))
	buf.Write(hdr[:])
}

// atomicWrite replaces path with data using a temporary file in the same
// directory and a rename. On any failure path is left untouched.
func atomicWrite(path string, data []byte) error {
	dir := filepath.Dir(path)
	base := filepath.Base(path)
	tmp, err := os.CreateTemp(dir, "."+base+".tmp-*")
	if err != nil {
		return fmt.Errorf("%w: %v", ErrStorage, err)
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		return fmt.Errorf("%w: %v", ErrStorage, err)
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return fmt.Errorf("%w: %v", ErrStorage, err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("%w: %v", ErrStorage, err)
	}
	if err := os.Rename(tmpName, path); err != nil {
		return fmt.Errorf("%w: %v", ErrStorage, err)
	}
	if d, err := os.Open(dir); err == nil {
		d.Sync()
		d.Close()
	}
	return nil
}

// scanPayloads parses a whole log file (header included) and returns its
// payloads, the bytes consumed, and the tail bytes discarded.
func scanPayloads(data []byte) ([][]byte, int, int64, error) {
	if len(data) < 8 {
		return nil, 0, 0, fmt.Errorf("%w: missing header", ErrUnsupportedLog)
	}
	header := string(data[:8])
	if header != LogHeaderV1 && header != LogHeaderV2 {
		return nil, 0, 0, fmt.Errorf("%w: %q", ErrUnsupportedLog, header)
	}
	return scanRecords(data[8:], header == LogHeaderV2)
}

func scanRecords(body []byte, allowHints bool) ([][]byte, int, int64, error) {
	var payloads [][]byte
	off := 0
	for off < len(body) {
		recordNo := len(payloads) + 1
		if len(body)-off < 4 {
			return payloads, off, int64(len(body) - off), nil
		}
		length := int(binary.BigEndian.Uint32(body[off:]))
		end := off + 4 + length + 4
		if length < 0 || end > len(body) || end < off {
			// A bogus length is a torn tail unless intact records follow it,
			// in which case the damage is in the middle of the file.
			if hasCompleteRecordAfter(body[off+4:]) {
				return payloads, off, 0, fmt.Errorf("%w: record %d has a bad length", ErrCorruptLog, recordNo)
			}
			return payloads, off, int64(len(body) - off), nil
		}
		payload := body[off+4 : off+4+length]
		want := binary.BigEndian.Uint32(body[off+4+length:])
		if crc32.ChecksumIEEE(payload) != want {
			if hasCompleteRecordAfter(body[end:]) {
				return payloads, off, 0, fmt.Errorf("%w: record %d", ErrCorruptLog, recordNo)
			}
			return payloads, off, int64(len(body) - off), nil
		}
		if len(payload) == 0 {
			return payloads, off, 0, fmt.Errorf("%w: record %d is empty", ErrCorruptLog, recordNo)
		}
		if !allowHints && payload[0] == logHintRecord {
			// A KVLOG001 file cannot contain hint records.
			return payloads, off, 0, fmt.Errorf("%w: record %d is a hint in a KVLOG001 log", ErrCorruptLog, recordNo)
		}
		payloads = append(payloads, payload)
		off = end
	}
	return payloads, off, 0, nil
}

// hasCompleteRecordAfter reports whether rest contains at least one complete,
// checksum-valid record. It distinguishes mid-file corruption from a torn
// tail that happens to be followed by noise.
func hasCompleteRecordAfter(rest []byte) bool {
	for off := 0; off+8 <= len(rest); off++ {
		length := int(binary.BigEndian.Uint32(rest[off:]))
		end := off + 4 + length + 4
		if length < 0 || end > len(rest) || end < off {
			continue
		}
		payload := rest[off+4 : off+4+length]
		want := binary.BigEndian.Uint32(rest[off+4+length:])
		if len(payload) > 0 && crc32.ChecksumIEEE(payload) == want {
			if payload[0] == logVersionRecord || payload[0] == logHintRecord {
				return true
			}
		}
	}
	return false
}

func decodePayloads(payloads [][]byte, rep *Replay) error {
	for i, payload := range payloads {
		switch payload[0] {
		case logVersionRecord:
			digest, v, err := decodeVersion(payload[1:])
			if err != nil {
				return fmt.Errorf("%w: record %d: %v", ErrCorruptLog, i+1, err)
			}
			rep.Versions = append(rep.Versions, KeyedVersion{Digest: digest, Version: v})
		case logHintRecord:
			h, err := decodeHint(payload[1:])
			if err != nil {
				return fmt.Errorf("%w: record %d: %v", ErrCorruptLog, i+1, err)
			}
			rep.Hints = append(rep.Hints, h)
		default:
			return fmt.Errorf("%w: record %d: unknown kind %d", ErrCorruptLog, i+1, payload[0])
		}
	}
	return nil
}

// EncodeVersionRecord renders a version payload, kind byte included. Only the
// key digest and causal metadata are stored, never the value.
func EncodeVersionRecord(digest string, v *Version) []byte {
	buf := &bytes.Buffer{}
	buf.WriteByte(logVersionRecord)
	encodeVersionBody(buf, digest, v)
	return buf.Bytes()
}

// EncodeHintRecord renders a hint payload, kind byte included.
func EncodeHintRecord(h *Hint) []byte {
	buf := &bytes.Buffer{}
	buf.WriteByte(logHintRecord)
	buf.WriteByte(byte(len(h.Target)))
	buf.WriteString(h.Target)
	buf.WriteString(h.Digest)
	var ts [8]byte
	binary.BigEndian.PutUint64(ts[:], uint64(h.WrittenAt))
	buf.Write(ts[:])
	encodeVersionBody(buf, h.Digest, h.Version)
	return buf.Bytes()
}

func encodeVersionBody(buf *bytes.Buffer, digest string, v *Version) {
	var flags byte
	if v.Tombstone {
		flags = 1
	}
	buf.WriteByte(flags)
	buf.WriteString(digest)
	buf.WriteByte(byte(len(v.Dot.Node)))
	buf.WriteString(v.Dot.Node)
	var tmp [8]byte
	binary.BigEndian.PutUint64(tmp[:], v.Dot.Count)
	buf.Write(tmp[:])
	nodes := make([]string, 0, len(v.Context))
	for n := range v.Context {
		nodes = append(nodes, n)
	}
	sort.Strings(nodes)
	var cnt [4]byte
	binary.BigEndian.PutUint32(cnt[:], uint32(len(nodes)))
	buf.Write(cnt[:])
	for _, n := range nodes {
		buf.WriteByte(byte(len(n)))
		buf.WriteString(n)
		binary.BigEndian.PutUint64(tmp[:], v.Context[n])
		buf.Write(tmp[:])
	}
}

func decodeVersion(payload []byte) (string, *Version, error) {
	digest, v, err := decodeVersionBody(payload)
	if err != nil {
		return "", nil, err
	}
	if !validDigest(digest) {
		return "", nil, fmt.Errorf("invalid key digest")
	}
	if !validDot(v.Dot) {
		return "", nil, fmt.Errorf("invalid dot %s=%d", v.Dot.Node, v.Dot.Count)
	}
	for node := range v.Context {
		if !validNode(node) {
			return "", nil, fmt.Errorf("invalid context node %q", node)
		}
	}
	return digest, v, nil
}

func decodeVersionBody(payload []byte) (string, *Version, error) {
	r := &reader{data: payload}
	v := &Version{Context: Context{}}
	flags, err := r.byte()
	if err != nil {
		return "", nil, err
	}
	v.Tombstone = flags&1 != 0
	digest, err := r.strN(8)
	if err != nil {
		return "", nil, err
	}
	node, err := r.str8()
	if err != nil {
		return "", nil, err
	}
	v.Dot.Node = node
	if v.Dot.Count, err = r.uint64(); err != nil {
		return "", nil, err
	}
	count, err := r.uint32()
	if err != nil {
		return "", nil, err
	}
	for i := uint32(0); i < count; i++ {
		n, err := r.str8()
		if err != nil {
			return "", nil, err
		}
		c, err := r.uint64()
		if err != nil {
			return "", nil, err
		}
		v.Context[n] = c
	}
	if len(r.data) != 0 {
		return "", nil, fmt.Errorf("trailing bytes in version record")
	}
	return digest, v, nil
}

func decodeHint(payload []byte) (*Hint, error) {
	r := &reader{data: payload}
	target, err := r.str8()
	if err != nil {
		return nil, err
	}
	digest, err := r.strN(8)
	if err != nil {
		return nil, err
	}
	ts, err := r.uint64()
	if err != nil {
		return nil, err
	}
	bodyDigest, v, err := decodeVersionBody(r.data)
	if err != nil {
		return nil, err
	}
	if bodyDigest != digest || !validDigest(digest) || target == "" {
		return nil, fmt.Errorf("hint body does not match its header")
	}
	return &Hint{Digest: digest, Target: target, WrittenAt: int64(ts), Version: v}, nil
}

// validNode reports whether s is one of the simulated node ids.
func validNode(s string) bool {
	return len(s) == 2 && s[0] == 'n' && s[1] >= '1' && s[1] <= '0'+maxNodes
}

func validDot(d Dot) bool {
	return validNode(d.Node) && d.Count > 0
}

// validDigest reports whether d looks like a rendered key digest.
func validDigest(d string) bool {
	if len(d) != 8 {
		return false
	}
	for i := 0; i < len(d); i++ {
		c := d[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

type reader struct{ data []byte }

func (r *reader) bytes(n int) ([]byte, error) {
	if n < 0 || n > len(r.data) {
		return nil, io.ErrUnexpectedEOF
	}
	out := r.data[:n]
	r.data = r.data[n:]
	return out, nil
}

func (r *reader) byte() (byte, error) {
	b, err := r.bytes(1)
	if err != nil {
		return 0, err
	}
	return b[0], nil
}

func (r *reader) str8() (string, error) {
	n, err := r.byte()
	if err != nil {
		return "", err
	}
	b, err := r.bytes(int(n))
	return string(b), err
}

func (r *reader) strN(n int) (string, error) {
	b, err := r.bytes(n)
	return string(b), err
}

func (r *reader) uint32() (uint32, error) {
	b, err := r.bytes(4)
	if err != nil {
		return 0, err
	}
	return binary.BigEndian.Uint32(b), nil
}

func (r *reader) uint64() (uint64, error) {
	b, err := r.bytes(8)
	if err != nil {
		return 0, err
	}
	return binary.BigEndian.Uint64(b), nil
}
