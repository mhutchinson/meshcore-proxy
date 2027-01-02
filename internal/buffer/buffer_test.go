package buffer

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/mhutchinson/meshcore-proxy/internal/framing"
	"github.com/mhutchinson/meshcore-proxy/internal/mockradio"
	"github.com/mhutchinson/meshcore-proxy/internal/upstream"
)

func TestCrashRecoveryAndCorruptLine(t *testing.T) {
	dir := t.TempDir()

	ring, err := NewRingBuffer(dir, 100)
	if err != nil {
		t.Fatalf("failed to create RingBuffer: %v", err)
	}

	for i := 1; i <= 5; i++ {
		payload := []byte{framing.RESP_CODE_CONTACT_MSG_RECV_V3, byte(i), 'M', 's', 'g'}
		if err := ring.Append(payload); err != nil {
			t.Fatalf("Append failed: %v", err)
		}
	}

	// Advance phone cursor to 3
	_ = ring.SyncNext("phone", func(p []byte) error { return nil })
	_ = ring.SyncNext("phone", func(p []byte) error { return nil })
	_ = ring.SyncNext("phone", func(p []byte) error { return nil })

	if err := ring.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	// Append corrupt/partial line to messages.jsonl to simulate sudden power outage
	logPath := filepath.Join(dir, "messages.jsonl")
	f, err := os.OpenFile(logPath, os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		t.Fatalf("failed to open logPath: %v", err)
	}
	_, _ = f.WriteString(`{"seq_id": 6, "partial_json_corrupted` + "\n")
	_ = f.Close()

	// Reopen ring buffer and verify recovery
	recovered, err := NewRingBuffer(dir, 100)
	if err != nil {
		t.Fatalf("NewRingBuffer recovery failed: %v", err)
	}
	defer recovered.Close()

	if recovered.HeadSeqID() != 5 {
		t.Fatalf("expected HeadSeqID 5, got %d", recovered.HeadSeqID())
	}
	if recovered.OldestSeqID() != 1 {
		t.Fatalf("expected OldestSeqID 1, got %d", recovered.OldestSeqID())
	}
	if recovered.MessageCount() != 5 {
		t.Fatalf("expected MessageCount 5, got %d", recovered.MessageCount())
	}

	// Next read for phone should be message 4
	var delivered []byte
	err = recovered.SyncNext("phone", func(p []byte) error {
		delivered = bytes.Clone(p)
		return nil
	})
	if err != nil {
		t.Fatalf("SyncNext failed: %v", err)
	}
	if delivered[1] != 4 {
		t.Fatalf("expected payload for message 4, got %v", delivered)
	}
}

func TestCapacityCompactionAndLaggingCursorClamping(t *testing.T) {
	dir := t.TempDir()

	capacity := 10
	ring, err := NewRingBuffer(dir, capacity)
	if err != nil {
		t.Fatalf("NewRingBuffer failed: %v", err)
	}
	defer ring.Close()

	// Append 25 messages
	for i := 1; i <= 25; i++ {
		payload := []byte{framing.RESP_CODE_CHANNEL_MSG_RECV_V3, byte(i)}
		if err := ring.Append(payload); err != nil {
			t.Fatalf("Append %d failed: %v", i, err)
		}
	}

	if ring.MessageCount() != capacity {
		t.Fatalf("expected MessageCount %d, got %d", capacity, ring.MessageCount())
	}
	if ring.OldestSeqID() != 16 {
		t.Fatalf("expected OldestSeqID 16, got %d", ring.OldestSeqID())
	}
	if ring.HeadSeqID() != 25 {
		t.Fatalf("expected HeadSeqID 25, got %d", ring.HeadSeqID())
	}

	// Lagging cursor at 3 (evicted)
	_ = ring.cursors.SetCursor("lagging", 3)

	if !ring.HasUnread("lagging") {
		t.Fatal("expected HasUnread to be true for lagging cursor")
	}

	// SyncNext should clamp forward and deliver message 16
	var delivered []byte
	err = ring.SyncNext("lagging", func(p []byte) error {
		delivered = bytes.Clone(p)
		return nil
	})
	if err != nil {
		t.Fatalf("SyncNext failed: %v", err)
	}
	if delivered[1] != 16 {
		t.Fatalf("expected clamped message 16, got %d", delivered[1])
	}
	if ring.cursors.GetCursor("lagging") != 16 {
		t.Fatalf("expected cursor advanced to 16, got %d", ring.cursors.GetCursor("lagging"))
	}
}

func TestAdvanceOnWriteInvariant(t *testing.T) {
	dir := t.TempDir()

	ring, err := NewRingBuffer(dir, 100)
	if err != nil {
		t.Fatalf("NewRingBuffer failed: %v", err)
	}
	defer ring.Close()

	payload := []byte{framing.RESP_CODE_CONTACT_MSG_RECV_V3, 0xAA, 'F', 'a', 'i', 'l'}
	if err := ring.Append(payload); err != nil {
		t.Fatalf("Append failed: %v", err)
	}

	simulatedErr := errors.New("broken socket write")

	// 1. Write fails: cursor must NOT advance
	err = ring.SyncNext("client1", func(p []byte) error {
		return simulatedErr
	})
	if !errors.Is(err, simulatedErr) {
		t.Fatalf("expected simulatedErr, got: %v", err)
	}
	if ring.cursors.GetCursor("client1") != 0 {
		t.Fatalf("cursor advanced despite write failure: got %d", ring.cursors.GetCursor("client1"))
	}

	// 2. Write succeeds: cursor advances
	var delivered []byte
	err = ring.SyncNext("client1", func(p []byte) error {
		delivered = bytes.Clone(p)
		return nil
	})
	if err != nil {
		t.Fatalf("second SyncNext failed: %v", err)
	}
	if !bytes.Equal(delivered, payload) {
		t.Fatalf("payload mismatch")
	}
	if ring.cursors.GetCursor("client1") != 1 {
		t.Fatalf("expected cursor to advance to 1, got %d", ring.cursors.GetCursor("client1"))
	}

	// 3. No more messages: returns RESP_CODE_NO_MORE_MESSAGES
	var noMore []byte
	err = ring.SyncNext("client1", func(p []byte) error {
		noMore = bytes.Clone(p)
		return nil
	})
	if err != nil {
		t.Fatalf("third SyncNext failed: %v", err)
	}
	if noMore[0] != framing.RESP_CODE_NO_MORE_MESSAGES {
		t.Fatalf("expected RESP_CODE_NO_MORE_MESSAGES, got %d", noMore[0])
	}
}

func TestAutonomousHarvesterIntegration(t *testing.T) {
	radio, err := mockradio.New()
	if err != nil {
		t.Fatalf("failed to start mockradio: %v", err)
	}
	defer radio.Close()

	dir := t.TempDir()
	ring, err := NewRingBuffer(dir, 100)
	if err != nil {
		t.Fatalf("failed to create ring: %v", err)
	}
	defer ring.Close()

	var harvester *Harvester

	client := upstream.New(radio.Addr().String(),
		upstream.WithReconnectDelay(50*time.Millisecond),
		upstream.WithOnPush(func(payload []byte) {
			if payload[0] == framing.PUSH_CODE_MSG_WAITING {
				if harvester != nil {
					harvester.Trigger()
				}
			}
		}),
		upstream.WithOnConnected(func() {
			if harvester != nil {
				harvester.Trigger()
			}
		}),
	)
	defer client.Close()

	harvestNotifyCh := make(chan struct{}, 10)
	harvester = NewHarvester(client, ring,
		WithOnMessagesAvailable(func() {
			select {
			case harvestNotifyCh <- struct{}{}:
			default:
			}
		}),
	)
	defer harvester.Close()

	// Wait for upstream connection
	for i := 0; i < 20; i++ {
		if client.Connected() {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	// Stage 5 incoming messages in mockradio with pushNotify=true
	for i := 1; i <= 5; i++ {
		radio.QueueIncomingMessage(false, []byte{byte(i), 'M', 'e', 's', 'h'}, true)
	}

	// Harvester should trigger, drain the mockradio queue, and commit to ring
	select {
	case <-harvestNotifyCh:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for harvester notification")
	}

	// Allow brief time for drain loop to finish popping all 5
	time.Sleep(50 * time.Millisecond)

	if radio.QueueDepth() != 0 {
		t.Fatalf("expected mockradio queue to drain to 0, got %d", radio.QueueDepth())
	}
	if ring.HeadSeqID() != 5 {
		t.Fatalf("expected ring buffer HeadSeqID 5, got %d", ring.HeadSeqID())
	}

	// Verify two independent consumers: "phone" and "ha"
	consumers := []string{"phone", "ha"}
	for _, consumer := range consumers {
		for i := 1; i <= 5; i++ {
			var rec []byte
			err := ring.SyncNext(consumer, func(p []byte) error {
				rec = bytes.Clone(p)
				return nil
			})
			if err != nil {
				t.Fatalf("%s SyncNext %d failed: %v", consumer, i, err)
			}
			if rec[1] != byte(i) {
				t.Fatalf("%s message %d mismatch: got %v", consumer, i, rec)
			}
		}

		// 6th call returns RESP_CODE_NO_MORE_MESSAGES
		var term []byte
		_ = ring.SyncNext(consumer, func(p []byte) error {
			term = bytes.Clone(p)
			return nil
		})
		if term[0] != framing.RESP_CODE_NO_MORE_MESSAGES {
			t.Fatalf("%s expected RESP_CODE_NO_MORE_MESSAGES, got %d", consumer, term[0])
		}
	}
}

func TestStalledSyncDoesNotBlockOtherGroupsOrAppend(t *testing.T) {
	dir := t.TempDir()
	ring, err := NewRingBuffer(dir, 100)
	if err != nil {
		t.Fatalf("NewRingBuffer failed: %v", err)
	}
	defer ring.Close()

	_ = ring.Append([]byte{framing.RESP_CODE_CONTACT_MSG_RECV_V3, 1})
	_ = ring.Append([]byte{framing.RESP_CODE_CONTACT_MSG_RECV_V3, 2})

	writeStarted := make(chan struct{})
	releaseSlow := make(chan struct{})
	slowDone := make(chan error, 1)

	// Start a stalled SyncNext on group "slow"
	go func() {
		slowDone <- ring.SyncNext("slow", func(p []byte) error {
			close(writeStarted)
			<-releaseSlow
			return nil
		})
	}()

	<-writeStarted

	// While "slow" is blocked inside writeFn, "fast" SyncNext and Append must complete immediately!
	fastDone := make(chan error, 1)
	go func() {
		fastDone <- ring.SyncNext("fast", func(p []byte) error {
			return nil
		})
	}()

	select {
	case err := <-fastDone:
		if err != nil {
			t.Fatalf("fast SyncNext failed: %v", err)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("fast SyncNext was blocked by stalled SyncNext on another group")
	}

	appendDone := make(chan error, 1)
	go func() {
		appendDone <- ring.Append([]byte{framing.RESP_CODE_CONTACT_MSG_RECV_V3, 3})
	}()

	select {
	case err := <-appendDone:
		if err != nil {
			t.Fatalf("Append failed: %v", err)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("Append was blocked by stalled SyncNext")
	}

	close(releaseSlow)
	if err := <-slowDone; err != nil {
		t.Fatalf("slow SyncNext failed: %v", err)
	}
}

func TestSameGroupConcurrentSyncSerialization(t *testing.T) {
	dir := t.TempDir()
	ring, err := NewRingBuffer(dir, 100)
	if err != nil {
		t.Fatalf("NewRingBuffer failed: %v", err)
	}
	defer ring.Close()

	_ = ring.Append([]byte{framing.RESP_CODE_CONTACT_MSG_RECV_V3, 10})
	_ = ring.Append([]byte{framing.RESP_CODE_CONTACT_MSG_RECV_V3, 20})

	firstInWrite := make(chan struct{})
	releaseFirst := make(chan struct{})
	var firstMsg, secondMsg byte
	done1 := make(chan error, 1)
	done2 := make(chan error, 1)

	go func() {
		done1 <- ring.SyncNext("shared", func(p []byte) error {
			firstMsg = p[1]
			close(firstInWrite)
			<-releaseFirst
			return nil
		})
	}()

	<-firstInWrite

	go func() {
		done2 <- ring.SyncNext("shared", func(p []byte) error {
			secondMsg = p[1]
			return nil
		})
	}()

	// Second call on same group should be serialized behind first
	time.Sleep(30 * time.Millisecond)
	close(releaseFirst)

	if err := <-done1; err != nil {
		t.Fatalf("sync 1 failed: %v", err)
	}
	if err := <-done2; err != nil {
		t.Fatalf("sync 2 failed: %v", err)
	}

	if firstMsg != 10 || secondMsg != 20 {
		t.Fatalf("expected serialized delivery (10, 20), got (%d, %d)", firstMsg, secondMsg)
	}
}

func TestRXLogPersistenceAcrossRestartAndCorruptTailCompaction(t *testing.T) {
	dir := t.TempDir()
	ring, err := NewRingBuffer(dir, 100)
	if err != nil {
		t.Fatalf("NewRingBuffer failed: %v", err)
	}

	rxLog := []byte{framing.PUSH_CODE_LOG_RX_DATA, 16, 0xB0, 0x09, 0x02, 0xAA, 0xBB, 'h', 'i'}
	msg := []byte{framing.RESP_CODE_CONTACT_MSG_RECV_V3, 16, 0, 0, 1, 2, 3, 4, 5, 6, 0x02, 0, 0, 0, 0, 0, 'h', 'i'}
	if err := ring.AppendWithRXLog(msg, rxLog); err != nil {
		t.Fatalf("AppendWithRXLog failed: %v", err)
	}
	_ = ring.Close()

	// Append corrupt line and recover
	logPath := filepath.Join(dir, "messages.jsonl")
	f, err := os.OpenFile(logPath, os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		t.Fatalf("open logPath failed: %v", err)
	}
	_, _ = f.WriteString("{corrupt-tail\n")
	_ = f.Close()

	recovered, err := NewRingBuffer(dir, 100)
	if err != nil {
		t.Fatalf("recovery failed: %v", err)
	}
	defer recovered.Close()

	// Append another message after recovery (verifies logFile is clean and usable)
	msg2 := []byte{framing.RESP_CODE_CONTACT_MSG_RECV_V3, 10, 0, 0, 1, 2, 3, 4, 5, 6, 0xFF, 0}
	if err := recovered.Append(msg2); err != nil {
		t.Fatalf("Append after corrupt tail recovery failed: %v", err)
	}

	var e1 MessageEntry
	if err := recovered.SyncNextEntry("phone", func(e MessageEntry) error {
		e1 = e
		return nil
	}); err != nil {
		t.Fatalf("SyncNextEntry failed: %v", err)
	}
	if !bytes.Equal(e1.RXLogPayload, rxLog) || !bytes.Equal(e1.Payload, msg) {
		t.Fatalf("recovered RXLog/Payload mismatch: rx=%x msg=%x", e1.RXLogPayload, e1.Payload)
	}
}

func TestEchoFilteringCursorAdvanceAndDeferredAck(t *testing.T) {
	dir := t.TempDir()
	ring, err := NewRingBuffer(dir, 100)
	if err != nil {
		t.Fatalf("NewRingBuffer failed: %v", err)
	}

	// Seq 1: echo from "phone"
	seq1, err := ring.AppendEcho([]byte{framing.RESP_CODE_CHANNEL_MSG_RECV_V3, 0, 0, 0, 0, 0xFF, 0, 1, 0, 0, 0, 'M', 'e', ':', ' ', '1'}, "phone")
	if err != nil || seq1 != 1 {
		t.Fatalf("AppendEcho failed: seq=%d err=%v", seq1, err)
	}
	// Seq 2: inbound message (OriginCursorGroup == "")
	seq2, err := ring.AppendWithRXLogSeq([]byte{framing.RESP_CODE_CHANNEL_MSG_RECV_V3, 12, 0, 0, 0, 0x01, 0, 2, 0, 0, 0, 'B', 'o', 'b'}, nil)
	if err != nil || seq2 != 2 {
		t.Fatalf("AppendWithRXLogSeq failed: seq=%d err=%v", seq2, err)
	}
	// Seq 3: another echo from "phone"
	seq3, err := ring.AppendEcho([]byte{framing.RESP_CODE_CHANNEL_MSG_RECV_V3, 0, 0, 0, 0, 0xFF, 0, 3, 0, 0, 0, 'M', 'e', ':', ' ', '3'}, "phone")
	if err != nil || seq3 != 3 {
		t.Fatalf("AppendEcho 3 failed: seq=%d err=%v", seq3, err)
	}

	phoneFilter := func(e MessageEntry) bool {
		return e.OriginCursorGroup != "phone"
	}

	if !ring.HasUnreadFiltered("phone", phoneFilter) {
		t.Fatal("expected phone to have unread seq 2")
	}

	// Deferred sync for phone: skips seq 1, delivers seq 2 without advancing cursor
	var got MessageEntry
	deliveredSeq, delivered, err := ring.SyncNextEntryFiltered("phone", true, phoneFilter, func(e MessageEntry) error {
		got = e
		return nil
	})
	if err != nil || !delivered || deliveredSeq != 2 || got.SeqID != 2 {
		t.Fatalf("expected deferred delivery of seq 2, got seq=%d delivered=%v entry=%+v err=%v", deliveredSeq, delivered, got, err)
	}
	if cur := ring.cursors.GetCursor("phone"); cur != 0 {
		t.Fatalf("expected cursor still 0 before AdvanceCursor, got %d", cur)
	}

	// Commit seq 2, then try to rewind to seq 1 (must be ignored)
	if err := ring.AdvanceCursor("phone", 2); err != nil {
		t.Fatalf("AdvanceCursor 2 failed: %v", err)
	}
	if err := ring.AdvanceCursor("phone", 1); err != nil {
		t.Fatalf("AdvanceCursor 1 failed: %v", err)
	}
	if cur := ring.cursors.GetCursor("phone"); cur != 2 {
		t.Fatalf("expected monotonic cursor 2, got %d", cur)
	}

	// Only seq 3 (phone's own echo) remains: HasUnreadFiltered must be false!
	if ring.HasUnreadFiltered("phone", phoneFilter) {
		t.Fatal("expected HasUnreadFiltered false when only self-echo seq 3 remains")
	}

	// SyncNextEntryFiltered skips seq 3, advances cursor past seq 3, and returns NO_MORE_MESSAGES
	var noMore MessageEntry
	deliveredSeq, delivered, err = ring.SyncNextEntryFiltered("phone", true, phoneFilter, func(e MessageEntry) error {
		noMore = e
		return nil
	})
	if err != nil || delivered || deliveredSeq != 0 || noMore.Payload[0] != framing.RESP_CODE_NO_MORE_MESSAGES {
		t.Fatalf("expected NO_MORE_MESSAGES, got seq=%d delivered=%v entry=%+v err=%v", deliveredSeq, delivered, noMore, err)
	}
	if cur := ring.cursors.GetCursor("phone"); cur != 3 {
		t.Fatalf("expected cursor advanced past skipped echo seq 3, got %d", cur)
	}

	// Reopen from disk and verify OriginCursorGroup persisted across restart
	_ = ring.Close()
	reopened, err := NewRingBuffer(dir, 100)
	if err != nil {
		t.Fatalf("reopen failed: %v", err)
	}
	defer reopened.Close()

	// "laptop" sees all 3 entries including OriginCursorGroup == "phone"
	var laptopFirst MessageEntry
	if err := reopened.SyncNextEntry("laptop", func(e MessageEntry) error {
		laptopFirst = e
		return nil
	}); err != nil {
		t.Fatalf("laptop sync failed: %v", err)
	}
	if laptopFirst.OriginCursorGroup != "phone" {
		t.Fatalf("expected persisted OriginCursorGroup 'phone', got %q", laptopFirst.OriginCursorGroup)
	}
}
