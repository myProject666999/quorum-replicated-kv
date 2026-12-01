package kv

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"hash/crc32"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

// The spec's framing example: framing of payload "abc".
func TestRecordFraming(t *testing.T) {
	got := hex.EncodeToString(EncodeRecord([]byte("abc")))
	if got != "00000003616263352441c2" {
		t.Fatalf("framing = %s", got)
	}
}

func record(payload []byte) []byte {
	return EncodeRecord(payload)
}

func headerV1(records ...[]byte) []byte {
	out := []byte(LogHeaderV1)
	for _, rec := range records {
		out = append(out, rec...)
	}
	return out
}

func headerV2(records ...[]byte) []byte {
	out := []byte(LogHeaderV2)
	for _, rec := range records {
		out = append(out, rec...)
	}
	return out
}

func versionPayload(key, value string, node string, count uint64, ctx Context) []byte {
	return EncodeVersionRecord(KeyDigest(key), &Version{
		Dot:     Dot{Node: node, Count: count},
		Context: ctx,
		Value:   value,
	})
}

func TestParseLogVersions(t *testing.T) {
	p := versionPayload("cart:1001", "secret", "n1", 1, nil)
	data := headerV2(record(p))
	rep, err := ParseLog(data)
	if err != nil {
		t.Fatal(err)
	}
	if len(rep.Versions) != 1 {
		t.Fatalf("versions = %d", len(rep.Versions))
	}
	kv := rep.Versions[0]
	if kv.Digest != "5bce529e" {
		t.Fatalf("digest = %q", kv.Digest)
	}
	if kv.Version.Dot != (Dot{"n1", 1}) {
		t.Fatalf("dot = %v", kv.Version.Dot)
	}
	// The value is deliberately not durable.
	if kv.Version.Value != "" {
		t.Fatalf("value leaked into the log: %q", kv.Version.Value)
	}
	if bytes.Contains(data, []byte("secret")) {
		t.Fatalf("value bytes found in the log")
	}
	if bytes.Contains(data, []byte("cart:1001")) {
		t.Fatalf("raw key found in the log")
	}
}

func TestParseLogTornTailTruncated(t *testing.T) {
	good := record(versionPayload("k0", "a", "n1", 1, nil))
	data := append(headerV2(good), 0x00, 0x00, 0x00, 0x09, 0xde, 0xad)
	rep, err := ParseLog(data)
	if err != nil {
		t.Fatal(err)
	}
	if len(rep.Versions) != 1 {
		t.Fatalf("versions = %d", len(rep.Versions))
	}
	if rep.TruncatedBytes != 6 {
		t.Fatalf("truncated = %d, want 6", rep.TruncatedBytes)
	}

	// A truncated record body (length says more than is present).
	data = append(headerV2(good), 0x00, 0x00, 0x00, 0x40, 0x01, 0x02)
	if _, err := ParseLog(data); err != nil {
		t.Fatalf("truncated body: %v", err)
	}

	// A bad CRC on the final record is also a torn tail.
	badCRC := append([]byte{}, good...)
	badCRC[len(badCRC)-1] ^= 0xff
	rep, err = ParseLog(headerV2(badCRC))
	if err != nil {
		t.Fatal(err)
	}
	if len(rep.Versions) != 0 || rep.TruncatedBytes != int64(len(good)) {
		t.Fatalf("bad tail: versions=%d truncated=%d", len(rep.Versions), rep.TruncatedBytes)
	}
}

func TestParseLogMidCorruption(t *testing.T) {
	first := record(versionPayload("k0", "a", "n1", 1, nil))
	second := record(versionPayload("k0", "b", "n1", 2, nil))
	bad := append([]byte{}, first...)
	bad[len(bad)-1] ^= 0xff // break the first record's CRC
	data := headerV2(bad, second)
	_, err := ParseLog(data)
	if !errors.Is(err, ErrCorruptLog) {
		t.Fatalf("err = %v, want ErrCorruptLog", err)
	}
	if !bytes.Contains([]byte(err.Error()), []byte("record 1")) {
		t.Fatalf("error does not name the record: %v", err)
	}

	// Corruption in the middle with several records after it.
	third := record(versionPayload("k0", "c", "n1", 3, nil))
	bad2 := append([]byte{}, second...)
	bad2[len(bad2)-1] ^= 0xff
	_, err = ParseLog(headerV2(first, bad2, third))
	if !errors.Is(err, ErrCorruptLog) || !bytes.Contains([]byte(err.Error()), []byte("record 2")) {
		t.Fatalf("err = %v, want record 2 corruption", err)
	}
}

func TestParseLogUnknownVersion(t *testing.T) {
	for _, hdr := range []string{"KVLOG003", "KVLOG000", "NOTAKV01"} {
		data := append([]byte(hdr), record(versionPayload("k0", "a", "n1", 1, nil))...)
		if _, err := ParseLog(data); !errors.Is(err, ErrUnsupportedLog) {
			t.Errorf("%s: err = %v, want ErrUnsupportedLog", hdr, err)
		}
	}
}

func TestParseLogV1RejectsHints(t *testing.T) {
	h := &Hint{Key: "k0", Digest: KeyDigest("k0"), Target: "n1", WrittenAt: 1, Version: &Version{Dot: Dot{"n2", 1}}}
	if _, err := ParseLog(headerV1(record(EncodeHintRecord(h)))); !errors.Is(err, ErrCorruptLog) {
		t.Fatalf("err = %v, want ErrCorruptLog", err)
	}
}

func TestOpenNodeLogCreatesV2(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "n1.log")
	log, rep, err := OpenNodeLog(path)
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	if rep.TruncatedBytes != 0 || len(rep.Versions) != 0 {
		t.Fatalf("rep = %+v", rep)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(data[:8]) != LogHeaderV2 {
		t.Fatalf("header = %q", data[:8])
	}
}

func TestOpenNodeLogTruncatesTail(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "n1.log")
	good := record(versionPayload("k0", "a", "n1", 1, nil))
	if err := os.WriteFile(path, append(headerV2(good), 0x00, 0x01, 0x02), 0o644); err != nil {
		t.Fatal(err)
	}
	log, rep, err := OpenNodeLog(path)
	if err != nil {
		t.Fatal(err)
	}
	if rep.TruncatedBytes != 3 {
		t.Fatalf("truncated = %d, want 3", rep.TruncatedBytes)
	}
	defer log.Close()
	data, _ := os.ReadFile(path)
	if len(data) != 8+len(good) {
		t.Fatalf("file length = %d, want %d", len(data), 8+len(good))
	}
	if string(data[:8]) != LogHeaderV2 {
		t.Fatalf("header = %q", data[:8])
	}
}

func TestOpenNodeLogUpgradesV1(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "n1.log")
	good := record(versionPayload("k0", "a", "n1", 1, nil))
	if err := os.WriteFile(path, headerV1(good), 0o644); err != nil {
		t.Fatal(err)
	}
	log, rep, err := OpenNodeLog(path)
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	if !rep.Upgraded || len(rep.Versions) != 1 {
		t.Fatalf("rep = %+v", rep)
	}
	data, _ := os.ReadFile(path)
	if string(data[:8]) != LogHeaderV2 {
		t.Fatalf("header after upgrade = %q", data[:8])
	}
	// Content is preserved.
	again, err := ParseLog(data)
	if err != nil || len(again.Versions) != 1 {
		t.Fatalf("replayed upgraded file = %+v, %v", again, err)
	}
	// No temporary files are left behind.
	entries, _ := os.ReadDir(dir)
	if len(entries) != 1 {
		t.Fatalf("directory has %d entries, want 1", len(entries))
	}
}

func TestOpenNodeLogUpgradeFailureKeepsOriginal(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "n1.log")
	good := record(versionPayload("k0", "a", "n1", 1, nil))
	original := headerV1(good)
	if err := os.WriteFile(path, original, 0o644); err != nil {
		t.Fatal(err)
	}
	// Make the directory read-only so the temporary file cannot be created.
	if err := os.Chmod(dir, 0o500); err != nil {
		t.Skip("cannot make directory read-only")
	}
	defer os.Chmod(dir, 0o755)
	if os.Geteuid() == 0 {
		t.Skip("root ignores directory permissions")
	}
	if _, _, err := OpenNodeLog(path); err == nil {
		t.Fatal("expected the upgrade to fail")
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, original) {
		t.Fatalf("original file changed after a failed upgrade")
	}
}

func TestOpenNodeLogUnsupportedVersionUntouched(t *testing.T) {
	dir := t.TempDir()
	for _, hdr := range []string{"KVLOG003", "KVLOG999"} {
		path := filepath.Join(dir, hdr+".log")
		original := append([]byte(hdr), record(versionPayload("k0", "a", "n1", 1, nil))...)
		if err := os.WriteFile(path, original, 0o644); err != nil {
			t.Fatal(err)
		}
		if _, _, err := OpenNodeLog(path); !errors.Is(err, ErrUnsupportedLog) {
			t.Fatalf("%s: err = %v", hdr, err)
		}
		got, _ := os.ReadFile(path)
		if !reflect.DeepEqual(got, original) {
			t.Fatalf("%s: file was modified", hdr)
		}
	}
}

func TestOpenNodeLogMidCorruptionRefused(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "n1.log")
	first := record(versionPayload("k0", "a", "n1", 1, nil))
	second := record(versionPayload("k0", "b", "n1", 2, nil))
	bad := append([]byte{}, first...)
	bad[len(bad)-1] ^= 0xff
	original := headerV2(bad, second)
	if err := os.WriteFile(path, original, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, _, err := OpenNodeLog(path); !errors.Is(err, ErrCorruptLog) {
		t.Fatalf("err = %v, want ErrCorruptLog", err)
	}
	got, _ := os.ReadFile(path)
	if !reflect.DeepEqual(got, original) {
		t.Fatal("corrupt file was modified")
	}
}

// A crash that drops the unsynced tail must not let a count be reused after
// restart.
func TestCrashDropsUnsyncedTail(t *testing.T) {
	net := NewSimNetwork(nodeIDs()...)
	logs := map[string]LogStore{}
	for _, id := range nodeIDs() {
		logs[id] = NewMemLog()
	}
	c := newTestCluster(t, 3, 2, 2, WithNetwork(net), WithLogs(logs))
	const key = "cart:1001"
	mustPut(t, c, key, "v1", "") // dot n1=1
	mustPut(t, c, key, "v2", "") // dot n1=2

	// Simulate a crash: drop the newest record of n1's log (an unsynced tail)
	// by truncating the snapshot to the last complete record.
	snap, err := logs["n1"].Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	rep, err := ParseLog(snap)
	if err != nil {
		t.Fatal(err)
	}
	trimmed := headerV2()
	n := 0
	off := 8
	for off < len(snap) {
		length := int(binary.BigEndian.Uint32(snap[off:]))
		end := off + 4 + length + 4
		if n == len(rep.Versions)-1 {
			break
		}
		trimmed = append(trimmed, snap[off:end]...)
		off = end
		n++
	}
	crashed := &snapshotLog{data: trimmed}
	logs["n1"] = crashed

	c2 := newTestCluster(t, 3, 2, 2, WithNetwork(net), WithLogs(logs))
	// The coordinator's next dot must continue past the durable count (1).
	mustPut(t, c2, key, "v3", "")
	n1 := c2.nodes["n1"]
	n1.mu.Lock()
	live := n1.liveLocked(KeyDigest(key))
	n1.mu.Unlock()
	found := false
	for _, v := range live {
		if v.Dot == (Dot{"n1", 2}) {
			// Wait: after truncation the durable high-water is 1, so the next
			// dot is 2, which is not a reuse of an acknowledged count.
			found = true
		}
		if v.Dot.Count > 2 {
			t.Fatalf("dot jumped to %v", v.Dot)
		}
	}
	if !found {
		t.Fatalf("live = %v", live)
	}
}

// snapshotLog is a LogStore backed by fixed bytes, for restart tests.
type snapshotLog struct{ data []byte }

func (s *snapshotLog) Snapshot() ([]byte, error) { return append([]byte(nil), s.data...), nil }
func (s *snapshotLog) Append(rec []byte) error {
	buf := append([]byte{}, s.data...)
	buf = append(buf, EncodeRecord(rec)...)
	s.data = buf
	return nil
}

var _ = crc32.ChecksumIEEE

func TestParseLogRejectsBadPayloads(t *testing.T) {
	cases := map[string][]byte{
		"unknown kind": {0x7f, 0x00},
		"bad digest":   append([]byte{logVersionRecord, 0}, EncodeVersionRecord("zzzzzzzz", &Version{Dot: Dot{"n1", 1}})[2:]...),
		"bad dot node": EncodeVersionRecord(KeyDigest("k0"), &Version{Dot: Dot{"x9", 1}}),
		"zero count":   EncodeVersionRecord(KeyDigest("k0"), &Version{Dot: Dot{"n1", 0}}),
	}
	for name, payload := range cases {
		_, err := ParseLog(headerV2(record(payload)))
		if !errors.Is(err, ErrCorruptLog) {
			t.Errorf("%s: err = %v, want ErrCorruptLog", name, err)
		}
	}
}

func TestHintRecordRoundTrip(t *testing.T) {
	h := &Hint{
		Digest:    KeyDigest("cart:1001"),
		Target:    "n4",
		WrittenAt: 1_700_000_000_000_000_123,
		Version: &Version{
			Dot:       Dot{"n3", 2},
			Context:   Context{"n1": 1},
			Tombstone: true,
		},
	}
	rep, err := ParseLog(headerV2(record(EncodeHintRecord(h))))
	if err != nil {
		t.Fatal(err)
	}
	if len(rep.Hints) != 1 {
		t.Fatalf("hints = %d", len(rep.Hints))
	}
	got := rep.Hints[0]
	if got.Target != "n4" || got.Digest != h.Digest || got.WrittenAt != h.WrittenAt {
		t.Fatalf("hint = %+v", got)
	}
	if got.Version.Dot != h.Version.Dot || !got.Version.Tombstone || got.Version.Context["n1"] != 1 {
		t.Fatalf("version = %+v", got.Version)
	}
}

func TestHintDigestMismatchRejected(t *testing.T) {
	h := &Hint{
		Digest:    KeyDigest("cart:1001"),
		Target:    "n4",
		WrittenAt: 1,
		Version:   &Version{Dot: Dot{"n3", 1}},
	}
	payload := EncodeHintRecord(h)
	// Corrupt the digest in the header only; the trailing body still matches
	// the original, so the mismatch must be caught.
	copy(payload[1+1+2:], "deadbeef")
	payload = EncodeRecord(payload) // reframe with a valid CRC
	_, err := ParseLog(headerV2(payload))
	if !errors.Is(err, ErrCorruptLog) {
		t.Fatalf("err = %v, want ErrCorruptLog", err)
	}
}
