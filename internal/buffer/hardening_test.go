package buffer

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mhutchinson/meshcore-proxy/internal/framing"
	"github.com/mhutchinson/meshcore-proxy/internal/metrics"
)

func countLines(t *testing.T, path string) int {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	return bytes.Count(data, []byte("\n"))
}

func TestMidFileCorruptionRecoversLaterEntries(t *testing.T) {
	dir := t.TempDir()
	ring, err := NewRingBuffer(dir, 100)
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 3; i++ {
		if err := ring.Append([]byte{framing.RESP_CODE_CHANNEL_MSG_RECV_V3, byte(i)}); err != nil {
			t.Fatal(err)
		}
	}
	_ = ring.Close()

	// Inject a malformed line in the middle: seq 1, seq 2, garbage, seq 3.
	logPath := filepath.Join(dir, "messages.jsonl")
	data, _ := os.ReadFile(logPath)
	lines := strings.Split(strings.TrimRight(string(data), "\n"), "\n")
	mixed := strings.Join([]string{lines[0], lines[1], `{"seq_id": 99, "broken`, lines[2]}, "\n") + "\n"
	if err := os.WriteFile(logPath, []byte(mixed), 0o644); err != nil {
		t.Fatal(err)
	}

	recovered, err := NewRingBuffer(dir, 100)
	if err != nil {
		t.Fatal(err)
	}
	defer recovered.Close()
	if recovered.MessageCount() != 3 || recovered.HeadSeqID() != 3 {
		t.Fatalf("expected 3 entries with head 3, got count=%d head=%d", recovered.MessageCount(), recovered.HeadSeqID())
	}
	if got := countLines(t, logPath); got != 3 {
		t.Fatalf("expected log rewritten to 3 clean lines, got %d", got)
	}
}

func TestAheadCursorClampedAfterLogReset(t *testing.T) {
	dir := t.TempDir()
	ring, err := NewRingBuffer(dir, 100)
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 5; i++ {
		_ = ring.Append([]byte{framing.RESP_CODE_CHANNEL_MSG_RECV_V3, byte(i)})
	}
	for i := 0; i < 5; i++ {
		_ = ring.SyncNext("ha", func([]byte) error { return nil })
	}
	_ = ring.Close()

	// Wipe the message log but leave cursors.json (cursor "ha" == 5).
	if err := os.Remove(filepath.Join(dir, "messages.jsonl")); err != nil {
		t.Fatal(err)
	}

	reset, err := NewRingBuffer(dir, 100)
	if err != nil {
		t.Fatal(err)
	}
	defer reset.Close()

	if err := reset.Append([]byte{framing.RESP_CODE_CHANNEL_MSG_RECV_V3, 42}); err != nil {
		t.Fatal(err)
	}
	if !reset.HasUnread("ha") {
		t.Fatal("expected new message to be visible to a cursor that was ahead of the reset log")
	}
	var got []byte
	_ = reset.SyncNext("ha", func(p []byte) error { got = bytes.Clone(p); return nil })
	if len(got) < 2 || got[1] != 42 {
		t.Fatalf("expected message 42, got %v", got)
	}
}

func TestHighWaterCompactionAmortizesRewrites(t *testing.T) {
	dir := t.TempDir()
	const capacity = 20 // 10% slack = 2 lines
	ring, err := NewRingBuffer(dir, capacity)
	if err != nil {
		t.Fatal(err)
	}
	defer ring.Close()
	logPath := filepath.Join(dir, "messages.jsonl")

	for i := 1; i <= capacity; i++ {
		_ = ring.Append([]byte{framing.RESP_CODE_CHANNEL_MSG_RECV_V3, byte(i)})
	}
	// One past capacity: window trims immediately but the file is appended, not rewritten.
	_ = ring.Append([]byte{framing.RESP_CODE_CHANNEL_MSG_RECV_V3, 21})
	if ring.MessageCount() != capacity {
		t.Fatalf("expected in-memory window capped at %d, got %d", capacity, ring.MessageCount())
	}
	if got := countLines(t, logPath); got != capacity+1 {
		t.Fatalf("expected un-compacted log of %d lines, got %d", capacity+1, got)
	}

	// Reaching the high-water mark (capacity + 10%) compacts back down to the window.
	_ = ring.Append([]byte{framing.RESP_CODE_CHANNEL_MSG_RECV_V3, 22})
	if got := countLines(t, logPath); got != capacity {
		t.Fatalf("expected compaction to %d lines at high-water mark, got %d", capacity, got)
	}
	if ring.OldestSeqID() != 3 || ring.HeadSeqID() != 22 {
		t.Fatalf("unexpected window oldest=%d head=%d", ring.OldestSeqID(), ring.HeadSeqID())
	}
}

type scriptedSubmitter struct {
	mu    sync.Mutex
	calls int
	queue [][]byte
	fn    func(call int) []byte
}

func (s *scriptedSubmitter) Execute(ctx context.Context, cmd []byte) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	if s.fn != nil {
		return s.fn(s.calls), nil
	}
	if len(s.queue) == 0 {
		return []byte{framing.RESP_CODE_NO_MORE_MESSAGES}, nil
	}
	resp := s.queue[0]
	s.queue = s.queue[1:]
	return resp, nil
}

func (s *scriptedSubmitter) push(resp []byte) {
	s.mu.Lock()
	s.queue = append(s.queue, resp)
	s.mu.Unlock()
}

func (s *scriptedSubmitter) callCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

func waitFor(t *testing.T, cond func() bool, what string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func TestHarvesterSweepRecoversMissedPush(t *testing.T) {
	ring, err := NewRingBuffer(t.TempDir(), 100)
	if err != nil {
		t.Fatal(err)
	}
	defer ring.Close()

	sub := &scriptedSubmitter{}
	h := NewHarvester(sub, ring, WithSweepInterval(20*time.Millisecond))
	defer h.Close()

	// No Trigger() call: the message is only discovered by the periodic sweep.
	sub.push([]byte{framing.RESP_CODE_CHANNEL_MSG_RECV_V3, 1, 'x'})
	waitFor(t, func() bool { return ring.MessageCount() == 1 }, "sweep to harvest queued message")
}

func TestHarvesterUnexpectedOpcodeEndsDrainCycle(t *testing.T) {
	ring, err := NewRingBuffer(t.TempDir(), 100)
	if err != nil {
		t.Fatal(err)
	}
	defer ring.Close()

	// A radio that always answers with a non-message opcode must not spin the harvester forever.
	sub := &scriptedSubmitter{fn: func(int) []byte { return []byte{framing.RESP_CODE_DISABLED} }}
	h := NewHarvester(sub, ring, WithSweepInterval(0))
	defer h.Close()

	h.Trigger()
	waitFor(t, func() bool { return sub.callCount() >= 1 }, "first drain attempt")
	time.Sleep(100 * time.Millisecond)
	if n := sub.callCount(); n != 1 {
		t.Fatalf("expected exactly 1 submit for an unexpected opcode, got %d", n)
	}
	if ring.MessageCount() != 0 {
		t.Fatalf("expected nothing stored, got %d", ring.MessageCount())
	}
}

func TestHarvesterSurfacesStorageErrorsButKeepsMessage(t *testing.T) {
	ring, err := NewRingBuffer(t.TempDir(), 100)
	if err != nil {
		t.Fatal(err)
	}
	// Closing the log file makes subsequent disk appends fail while memory stays usable.
	_ = ring.logFile.Close()

	sub := &scriptedSubmitter{}
	sub.push([]byte{framing.RESP_CODE_CHANNEL_MSG_RECV_V3, 7, 'y'})

	var mu sync.Mutex
	var storageErrs []error
	h := NewHarvester(sub, ring, WithSweepInterval(0), WithOnStorageError(func(err error) {
		mu.Lock()
		storageErrs = append(storageErrs, err)
		mu.Unlock()
	}))
	defer h.Close()

	h.Trigger()
	waitFor(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(storageErrs) == 1
	}, "storage error callback")
	if ring.MessageCount() != 1 {
		t.Fatalf("expected message retained in memory despite disk failure, got %d", ring.MessageCount())
	}
	if !ring.HasUnread("phone") {
		t.Fatal("expected retained message to be readable by clients")
	}
}

func TestHarvesterRecordsDirectAndChannelMetrics(t *testing.T) {
	ring, err := NewRingBuffer(t.TempDir(), 100)
	if err != nil {
		t.Fatal(err)
	}
	defer ring.Close()

	reg := metrics.NewRegistry()
	sub := &scriptedSubmitter{}
	sub.push([]byte{framing.RESP_CODE_CONTACT_MSG_RECV, 1})
	sub.push([]byte{framing.RESP_CODE_CONTACT_MSG_RECV_V3, 2})
	sub.push([]byte{framing.RESP_CODE_CHANNEL_MSG_RECV, 3})
	sub.push([]byte{framing.RESP_CODE_CHANNEL_MSG_RECV_V3, 4})
	sub.push([]byte{framing.RESP_CODE_CHANNEL_DATA_RECV, 5})

	h := NewHarvester(sub, ring, WithSweepInterval(0), WithMetrics(reg))
	defer h.Close()

	h.Trigger()
	waitFor(t, func() bool { return ring.MessageCount() == 5 }, "all 5 messages harvested")

	var buf bytes.Buffer
	if err := reg.WritePrometheus(&buf, metrics.Snapshot{}); err != nil {
		t.Fatal(err)
	}
	out := buf.String()
	if !strings.Contains(out, `meshcore_harvested_messages_total{type="direct"} 2`) {
		t.Fatalf("expected 2 direct harvested messages, got:\n%s", out)
	}
	if !strings.Contains(out, `meshcore_harvested_messages_total{type="channel"} 3`) {
		t.Fatalf("expected 3 channel harvested messages, got:\n%s", out)
	}
}
