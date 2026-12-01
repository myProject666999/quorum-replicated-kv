package kv

import (
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"sync"
	"testing"
	"time"
)

// A LogStore that keeps records until they are "synced". Dropping the unsynced
// tail simulates a crash that loses write-back-cached data.
type crashLog struct {
	mu       sync.Mutex
	durable  [][]byte
	unsynced [][]byte
	drops    bool // when true, Append leaves the record unsynced
}

func (l *crashLog) Append(rec []byte) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.durable = append(l.durable, append([]byte(nil), rec...))
	if l.drops {
		l.unsynced = append(l.unsynced, l.durable[len(l.durable)-1])
	}
	return nil
}

func (l *crashLog) Snapshot() ([]byte, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	buf := []byte(LogHeaderV2)
	for _, rec := range l.durable {
		buf = append(buf, EncodeRecord(rec)...)
	}
	return buf, nil
}

// crash drops the tail of the last n records and returns a fresh log with the
// surviving prefix, as a restart would see it.
func (l *crashLog) crash(n int) *crashLog {
	l.mu.Lock()
	defer l.mu.Unlock()
	keep := len(l.durable) - n
	if keep < 0 {
		keep = 0
	}
	out := &crashLog{durable: append([][]byte(nil), l.durable[:keep]...)}
	return out
}

func TestCrashLosesOnlyUnackedWriteAndCountNotReused(t *testing.T) {
	net := NewSimNetwork(nodeIDs()...)
	logs := map[string]LogStore{}
	for _, id := range nodeIDs() {
		logs[id] = &crashLog{}
	}
	c := newTestCluster(t, 3, 2, 2, WithNetwork(net), WithLogs(logs))
	const key = "cart:1001"     // preferred n1, n3, n4
	mustPut(t, c, key, "a", "") // dot n1=1, acknowledged
	mustPut(t, c, key, "b", "") // dot n1=2, acknowledged

	// Simulate a coordinator-local write that was persisted but never sent
	// anywhere, then lost to the crash: dot n1=3 is not durable.
	unacked := EncodeVersionRecord(KeyDigest(key), &Version{Dot: Dot{"n1", 3}})
	if err := logs["n1"].Append(unacked); err != nil {
		t.Fatal(err)
	}

	// Crash n1 and drop that unsynced tail record.
	n1Log := logs["n1"].(*crashLog)
	logs["n1"] = n1Log.crash(1)

	c2 := newTestCluster(t, 3, 2, 2, WithNetwork(net), WithLogs(logs))
	// The acknowledged counts 1 and 2 survived; the next dot continues at 3
	// rather than reusing 2 or 1.
	mustPut(t, c2, key, "d", "")
	n1 := c2.nodes["n1"]
	n1.mu.Lock()
	live := n1.liveLocked(KeyDigest(key))
	n1.mu.Unlock()
	var counts []uint64
	for _, v := range live {
		if v.Dot.Node == "n1" {
			counts = append(counts, v.Dot.Count)
		}
	}
	sort.Slice(counts, func(i, j int) bool { return counts[i] < counts[j] })
	// Counts 1 and 2 replay as value-less restored versions; 3 is the new
	// write. Nothing was reused: had the lost record's count been handed out
	// again, the set would stop at 2.
	if !reflect.DeepEqual(counts, []uint64{1, 2, 3}) {
		t.Fatalf("n1 live counts = %v, want [1 2 3]", counts)
	}
	n1.mu.Lock()
	hw := n1.self[KeyDigest(key)]
	n1.mu.Unlock()
	if hw != 3 {
		t.Fatalf("high-water = %d, want 3", hw)
	}
	c2.Settle()
}

// A restart replays dots so an already acknowledged count is never handed out
// again while the log is intact.
func TestRestartNeverReusesAcknowledgedCount(t *testing.T) {
	dir := t.TempDir()
	net := NewSimNetwork(nodeIDs()...)
	logs := map[string]LogStore{}
	for _, id := range nodeIDs() {
		path := filepath.Join(dir, id+".log")
		log, _, err := OpenNodeLog(path)
		if err != nil {
			t.Fatal(err)
		}
		logs[id] = log
	}
	c := newTestCluster(t, 3, 2, 2, WithNetwork(net), WithLogs(logs))
	const key = "cart:1001"
	for i := 0; i < 4; i++ {
		mustPut(t, c, key, "v", "")
	}
	c.Close()

	// Restart from the same files.
	logs2 := map[string]LogStore{}
	for _, id := range nodeIDs() {
		path := filepath.Join(dir, id+".log")
		log, _, err := OpenNodeLog(path)
		if err != nil {
			t.Fatal(err)
		}
		logs2[id] = log
	}
	c2 := newTestCluster(t, 3, 2, 2, WithNetwork(net), WithLogs(logs2))
	// n1 is the coordinator for cart:1001 and has dots 1..4; the next is 5.
	mustPut(t, c2, key, "after", "")
	n1 := c2.nodes["n1"]
	n1.mu.Lock()
	hw := n1.self[KeyDigest(key)]
	n1.mu.Unlock()
	if hw != 5 {
		t.Fatalf("n1 high-water = %d, want 5", hw)
	}
}

// The log_truncated_bytes metric reflects a torn tail repaired at open.
func TestLogTruncatedMetric(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "n1.log")
	good := EncodeRecord(EncodeVersionRecord(KeyDigest("cart:1001"), &Version{Dot: Dot{"n1", 1}}))
	file := append([]byte(LogHeaderV2), good...)
	file = append(file, 0x00, 0x00, 0x00, 0x07, 0x11) // partial length
	if err := os.WriteFile(path, file, 0o644); err != nil {
		t.Fatal(err)
	}
	log, rep, err := OpenNodeLog(path)
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	if rep.TruncatedBytes != 5 {
		t.Fatalf("rep.TruncatedBytes = %d, want 5", rep.TruncatedBytes)
	}
	logs := map[string]LogStore{"n1": log}
	c := newTestCluster(t, 3, 2, 2, WithLogs(logs))
	if got := c.Metrics().LogTruncatedBytes; got != 5 {
		t.Fatalf("log_truncated_bytes = %d, want 5", got)
	}
}

func TestTornTailKeepsCompleteRecordsOnly(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "n1.log")
	one := EncodeRecord(EncodeVersionRecord(KeyDigest("k0"), &Version{Dot: Dot{"n1", 1}}))
	two := EncodeRecord(EncodeVersionRecord(KeyDigest("k0"), &Version{Dot: Dot{"n1", 2}}))
	data := append([]byte(LogHeaderV2), one...)
	data = append(data, two[:len(two)-3]...) // tear the second record short
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
	log, rep, err := OpenNodeLog(path)
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	if len(rep.Versions) != 1 || rep.Versions[0].Version.Dot.Count != 1 {
		t.Fatalf("rep = %+v", rep)
	}
	if want := int64(len(two) - 3); rep.TruncatedBytes != want {
		t.Fatalf("TruncatedBytes = %d, want %d", rep.TruncatedBytes, want)
	}
	got, _ := os.ReadFile(path)
	want := append([]byte(LogHeaderV2), one...)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("repaired file = %x, want %x", got, want)
	}
}

// Hints recovered from a log keep their target and age, and Handoff still
// expires them correctly.
func TestHintReplay(t *testing.T) {
	clock := NewManualClock(time.Unix(1_700_000_000, 0))
	dir := t.TempDir()
	net := NewSimNetwork(nodeIDs()...)
	logs := map[string]LogStore{}
	for _, id := range nodeIDs() {
		path := filepath.Join(dir, id+".log")
		log, _, err := OpenNodeLog(path)
		if err != nil {
			t.Fatal(err)
		}
		logs[id] = log
	}
	c := newTestCluster(t, 3, 2, 2, WithNetwork(net), WithLogs(logs), WithClock(clock))
	const key = "cart:1001" // preferred n1, n3, n4; spare n5
	net.SetOnline("n1", false)
	mustPut(t, c, key, "a", "")
	if got := c.Metrics().HintsPending; got != 1 {
		t.Fatalf("hints_pending = %d", got)
	}
	c.Close()

	logs2 := map[string]LogStore{}
	for _, id := range nodeIDs() {
		path := filepath.Join(dir, id+".log")
		log, _, err := OpenNodeLog(path)
		if err != nil {
			t.Fatal(err)
		}
		logs2[id] = log
	}
	c2 := newTestCluster(t, 3, 2, 2, WithNetwork(net), WithLogs(logs2), WithClock(clock))
	if got := c2.Metrics().HintsPending; got != 1 {
		t.Fatalf("hints_pending after restart = %d", got)
	}
	net.SetOnline("n1", true)
	clock.Advance(HintTTL + time.Second)
	c2.Handoff()
	if got := c2.Metrics().HintsPending; got != 0 {
		t.Fatalf("hints_pending = %d, want 0", got)
	}
	if got := c2.Metrics().HintsExpired; got != 1 {
		t.Fatalf("hints_expired = %d, want 1", got)
	}
}
