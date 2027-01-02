package buffer

import (
	"bufio"
	"bytes"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/mhutchinson/meshcore-proxy/internal/framing"
)

// MessageEntry represents a persisted message frame in the ring buffer.
type MessageEntry struct {
	SeqID             uint64    `json:"seq_id"`
	Timestamp         time.Time `json:"timestamp"`
	Payload           []byte    `json:"payload"`
	RXLogPayload      []byte    `json:"-"`
	RXLogHex          string    `json:"rx_log_hex,omitempty"`
	OriginCursorGroup string    `json:"origin_cursor_group,omitempty"`
}

// EntryFilter reports whether a MessageEntry is eligible for delivery to a cursor group.
type EntryFilter func(MessageEntry) bool

// IsStoreableMessage returns true if the frame opcode should be stored in offline message history.
func IsStoreableMessage(opcode byte) bool {
	switch opcode {
	case framing.RESP_CODE_CONTACT_MSG_RECV,
		framing.RESP_CODE_CHANNEL_MSG_RECV,
		framing.RESP_CODE_CONTACT_MSG_RECV_V3,
		framing.RESP_CODE_CHANNEL_MSG_RECV_V3,
		framing.RESP_CODE_CHANNEL_DATA_RECV:
		return true
	default:
		return false
	}
}

// RingBuffer manages an in-memory sliding window backed by an append-only JSONL log
// on disk with atomic compaction and mutex-synchronized persistent named cursors.
type RingBuffer struct {
	dir         string
	capacity    int
	mu          sync.Mutex
	entries     []MessageEntry
	lastSeqID   uint64
	oldestSeqID uint64
	logFile     *os.File
	cursors     *CursorManager

	// diskLines counts lines currently in messages.jsonl; compaction runs at a high-water mark.
	diskLines int
	// needCompact forces a snapshot rewrite after a failed or partial disk append.
	needCompact bool

	groupMu    sync.Mutex
	groupLocks map[string]*sync.Mutex
}

// NewRingBuffer initializes the message ring buffer in dir, recovering active entries from messages.jsonl.
func NewRingBuffer(dir string, capacity int) (*RingBuffer, error) {
	if capacity <= 0 {
		capacity = 5000
	}
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, err
	}

	cm, err := newCursorManager(dir)
	if err != nil {
		return nil, err
	}

	b := &RingBuffer{
		dir:        dir,
		capacity:   capacity,
		cursors:    cm,
		entries:    make([]MessageEntry, 0, capacity),
		groupLocks: make(map[string]*sync.Mutex),
	}

	corruptTail := false
	logPath := filepath.Join(dir, "messages.jsonl")
	if f, err := os.Open(logPath); err == nil {
		scanner := bufio.NewScanner(f)
		buf := make([]byte, 64*1024)
		scanner.Buffer(buf, 1024*1024)
		for scanner.Scan() {
			line := scanner.Bytes()
			if len(bytes.TrimSpace(line)) == 0 {
				continue
			}
			var entry MessageEntry
			if err := json.Unmarshal(line, &entry); err != nil {
				// Corrupted or partial line (abrupt termination, failed write): skip it, keep
				// recovering later valid entries, and rewrite the log once loading completes.
				corruptTail = true
				continue
			}
			b.diskLines++
			if entry.RXLogHex != "" && len(entry.RXLogPayload) == 0 {
				if decoded, err := hex.DecodeString(entry.RXLogHex); err == nil {
					entry.RXLogPayload = decoded
				}
			}
			b.entries = append(b.entries, entry)
			if entry.SeqID > b.lastSeqID {
				b.lastSeqID = entry.SeqID
			}
		}
		if scanner.Err() != nil {
			corruptTail = true
		}
		_ = f.Close()

		if len(b.entries) > b.capacity {
			b.entries = b.entries[len(b.entries)-b.capacity:]
			corruptTail = true
		}
		if len(b.entries) > 0 {
			b.oldestSeqID = b.entries[0].SeqID
		}
	}

	logFile, err := os.OpenFile(logPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		return nil, err
	}
	b.logFile = logFile

	// A cursor ahead of the newest sequence ID (log wiped or truncated while cursors.json survived)
	// would hide every new message until the sequence caught up; pull it back.
	if err := cm.clampAbove(b.lastSeqID); err != nil {
		_ = b.logFile.Close()
		b.logFile = nil
		return nil, err
	}

	if corruptTail {
		if err := b.compactLocked(); err != nil {
			_ = b.logFile.Close()
			b.logFile = nil
			return nil, err
		}
	}

	return b, nil
}

// Dir returns the storage directory path used by the ring buffer.
func (b *RingBuffer) Dir() string {
	return b.dir
}

func (b *RingBuffer) getGroupLock(group string) *sync.Mutex {
	b.groupMu.Lock()
	defer b.groupMu.Unlock()
	if b.groupLocks == nil {
		b.groupLocks = make(map[string]*sync.Mutex)
	}
	gl, ok := b.groupLocks[group]
	if !ok {
		gl = &sync.Mutex{}
		b.groupLocks[group] = gl
	}
	return gl
}

// Append assigns the next sequence ID to payload, commits it to memory and disk,
// and triggers atomic compaction if buffer capacity is exceeded.
func (b *RingBuffer) Append(payload []byte) error {
	return b.AppendWithRXLog(payload, nil)
}

// AppendWithRXLog assigns the next sequence ID to payload and optional correlated 0x88 RX log frame,
// commits it to memory and disk, and triggers atomic compaction if buffer capacity is exceeded.
func (b *RingBuffer) AppendWithRXLog(payload []byte, rxLog []byte) error {
	_, err := b.AppendWithRXLogSeq(payload, rxLog)
	return err
}

// AppendWithRXLogSeq assigns the next sequence ID to payload and optional correlated 0x88 RX log frame,
// commits it to memory and disk, triggers compaction if needed, and returns the assigned sequence ID.
func (b *RingBuffer) AppendWithRXLogSeq(payload []byte, rxLog []byte) (uint64, error) {
	return b.appendEntry(payload, rxLog, "")
}

// AppendEcho assigns the next sequence ID to a synthesized outbound echo payload tagged with
// originCursorGroup, commits it to memory and disk, and returns the assigned sequence ID.
func (b *RingBuffer) AppendEcho(payload []byte, originCursorGroup string) (uint64, error) {
	return b.appendEntry(payload, nil, originCursorGroup)
}

func (b *RingBuffer) appendEntry(payload []byte, rxLog []byte, originCursorGroup string) (uint64, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.lastSeqID++
	seqID := b.lastSeqID
	entry := MessageEntry{
		SeqID:             seqID,
		Timestamp:         time.Now().UTC(),
		Payload:           bytes.Clone(payload),
		OriginCursorGroup: originCursorGroup,
	}
	if len(rxLog) > 0 {
		entry.RXLogPayload = bytes.Clone(rxLog)
		entry.RXLogHex = hex.EncodeToString(rxLog)
	}

	if b.oldestSeqID == 0 {
		b.oldestSeqID = seqID
	}

	b.entries = append(b.entries, entry)

	// The in-memory window is always bounded; the on-disk log is compacted at a high-water mark
	// so a full buffer does not rewrite and fsync the whole file for every message.
	if len(b.entries) > b.capacity {
		b.entries = b.entries[len(b.entries)-b.capacity:]
		b.oldestSeqID = b.entries[0].SeqID
	}

	b.diskLines++
	if b.needCompact || b.diskLines >= b.highWaterLines() {
		return seqID, b.compactLocked()
	}

	if err := b.appendDiskLocked(entry); err != nil {
		// A partial write may have left a malformed line behind; rewrite on the next append.
		b.needCompact = true
		return seqID, err
	}
	return seqID, nil
}

func (b *RingBuffer) highWaterLines() int {
	slack := b.capacity / 10
	if slack < 1 {
		slack = 1
	}
	return b.capacity + slack
}

func (b *RingBuffer) appendDiskLocked(entry MessageEntry) error {
	data, err := json.Marshal(entry)
	if err != nil {
		return err
	}
	data = append(data, '\n')
	if _, err = b.logFile.Write(data); err != nil {
		return err
	}
	return b.logFile.Sync()
}

func (b *RingBuffer) compactLocked() error {
	tmpPath := filepath.Join(b.dir, "messages.tmp")
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0644)
	if err != nil {
		return err
	}

	encoder := json.NewEncoder(f)
	for _, entry := range b.entries {
		if err := encoder.Encode(entry); err != nil {
			_ = f.Close()
			_ = os.Remove(tmpPath)
			return err
		}
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}

	logPath := filepath.Join(b.dir, "messages.jsonl")
	if err := os.Rename(tmpPath, logPath); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}

	newLogFile, err := os.OpenFile(logPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		return err
	}
	if b.logFile != nil {
		_ = b.logFile.Close()
	}
	b.logFile = newLogFile
	b.diskLines = len(b.entries)
	b.needCompact = false
	return nil
}

// OldestSeqID returns the lowest retained sequence ID in the sliding window.
func (b *RingBuffer) OldestSeqID() uint64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.oldestSeqID
}

// HeadSeqID returns the latest sequence ID assigned to an ingested message.
func (b *RingBuffer) HeadSeqID() uint64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.lastSeqID
}

// MessageCount returns the number of active message entries currently held in memory.
func (b *RingBuffer) MessageCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.entries)
}

// HasUnread reports whether cursorGroup has unread messages available in the ring buffer.
func (b *RingBuffer) HasUnread(cursorGroup string) bool {
	return b.HasUnreadFiltered(cursorGroup, nil)
}

// HasUnreadFiltered reports whether cursorGroup has any unread message satisfying filter.
func (b *RingBuffer) HasUnreadFiltered(cursorGroup string, filter EntryFilter) bool {
	b.mu.Lock()
	defer b.mu.Unlock()

	cursor := b.cursors.GetCursor(cursorGroup)
	if b.oldestSeqID > 0 && cursor < b.oldestSeqID-1 {
		cursor = b.oldestSeqID - 1
	}
	if cursor >= b.lastSeqID || len(b.entries) == 0 {
		return false
	}
	for i := range b.entries {
		if b.entries[i].SeqID <= cursor {
			continue
		}
		if filter == nil || filter(b.entries[i]) {
			return true
		}
	}
	return false
}

// AdvanceCursor monotonically advances and persists the cursor for cursorGroup
// if seqID is strictly greater than the currently persisted cursor.
func (b *RingBuffer) AdvanceCursor(cursorGroup string, seqID uint64) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if seqID <= b.cursors.GetCursor(cursorGroup) {
		return nil
	}
	return b.cursors.SetCursor(cursorGroup, seqID)
}

// CursorStat represents the persisted sequence ID bookmark and unread lag for a cursor group.
type CursorStat struct {
	Group  string
	SeqID  uint64
	Unread uint64
}

// CursorStats returns sorted bookmark and unread lag metrics across all persisted cursor groups
// plus any extraGroups (such as configured listener cursor groups not yet synced).
func (b *RingBuffer) CursorStats(extraGroups ...string) []CursorStat {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.cursors.mu.Lock()
	defer b.cursors.mu.Unlock()

	seen := make(map[string]struct{}, len(b.cursors.cursors)+len(extraGroups))
	groups := make([]string, 0, len(b.cursors.cursors)+len(extraGroups))
	for group := range b.cursors.cursors {
		seen[group] = struct{}{}
		groups = append(groups, group)
	}
	for _, group := range extraGroups {
		if group == "" {
			continue
		}
		if _, ok := seen[group]; !ok {
			seen[group] = struct{}{}
			groups = append(groups, group)
		}
	}
	sort.Strings(groups)

	stats := make([]CursorStat, 0, len(groups))
	for _, group := range groups {
		rawCursor := b.cursors.cursors[group]
		effective := rawCursor
		if b.oldestSeqID > 0 && effective < b.oldestSeqID-1 {
			effective = b.oldestSeqID - 1
		}
		var unread uint64
		if b.lastSeqID > effective {
			unread = b.lastSeqID - effective
		}
		stats = append(stats, CursorStat{
			Group:  group,
			SeqID:  rawCursor,
			Unread: unread,
		})
	}
	return stats
}

// GroupsWithUnread returns all persisted cursor groups that currently have unread messages.
func (b *RingBuffer) GroupsWithUnread() []string {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.cursors.mu.Lock()
	defer b.cursors.mu.Unlock()

	var groups []string
	for group, cursor := range b.cursors.cursors {
		if b.oldestSeqID > 0 && cursor < b.oldestSeqID-1 {
			cursor = b.oldestSeqID - 1
		}
		if cursor < b.lastSeqID {
			groups = append(groups, group)
		}
	}
	return groups
}

// SyncNext delivers the next unread message frame to writeFn and advances the cursor
// only after writeFn returns nil (advance-on-write invariant). If no unread messages
// exist, it delivers RESP_CODE_NO_MORE_MESSAGES without advancing the cursor.
func (b *RingBuffer) SyncNext(cursorGroup string, writeFn func(payload []byte) error) error {
	return b.SyncNextEntry(cursorGroup, func(entry MessageEntry) error {
		return writeFn(entry.Payload)
	})
}

// SyncNextEntry delivers the next unread MessageEntry (including correlated RX log payload)
// to writeFn outside b.mu, serialized per cursorGroup, and advances the cursor only after
// writeFn returns nil.
func (b *RingBuffer) SyncNextEntry(cursorGroup string, writeFn func(entry MessageEntry) error) error {
	_, _, err := b.SyncNextEntryFiltered(cursorGroup, false, nil, writeFn)
	return err
}

// SyncNextEntryFiltered delivers the next unread MessageEntry matching filter to writeFn
// outside b.mu, serialized per cursorGroup. When deferAck is true, the entry is delivered
// without advancing cursors.json (returning its SeqID and true so the caller can commit later
// via AdvanceCursor). If only ineligible entries are skipped and no eligible entry remains,
// the cursor is advanced past the skipped entries before delivering RESP_CODE_NO_MORE_MESSAGES.
func (b *RingBuffer) SyncNextEntryFiltered(cursorGroup string, deferAck bool, filter EntryFilter, writeFn func(entry MessageEntry) error) (uint64, bool, error) {
	gl := b.getGroupLock(cursorGroup)
	gl.Lock()
	defer gl.Unlock()

	b.mu.Lock()
	cursor := b.cursors.GetCursor(cursorGroup)
	if b.oldestSeqID > 0 && cursor < b.oldestSeqID-1 {
		cursor = b.oldestSeqID - 1
	}

	if cursor >= b.lastSeqID || len(b.entries) == 0 {
		b.mu.Unlock()
		return 0, false, writeFn(MessageEntry{Payload: []byte{framing.RESP_CODE_NO_MORE_MESSAGES}})
	}

	// Locate next eligible unread entry (first entry with SeqID > cursor satisfying filter)
	var targetEntry *MessageEntry
	var lastSkippedSeqID uint64
	for i := range b.entries {
		if b.entries[i].SeqID <= cursor {
			continue
		}
		if filter != nil && !filter(b.entries[i]) {
			lastSkippedSeqID = b.entries[i].SeqID
			continue
		}
		targetEntry = &b.entries[i]
		break
	}

	if targetEntry == nil {
		if lastSkippedSeqID > 0 {
			if err := b.cursors.SetCursor(cursorGroup, lastSkippedSeqID); err != nil {
				b.mu.Unlock()
				return 0, false, err
			}
		}
		b.mu.Unlock()
		return 0, false, writeFn(MessageEntry{Payload: []byte{framing.RESP_CODE_NO_MORE_MESSAGES}})
	}

	entryCopy := MessageEntry{
		SeqID:             targetEntry.SeqID,
		Timestamp:         targetEntry.Timestamp,
		Payload:           bytes.Clone(targetEntry.Payload),
		RXLogPayload:      bytes.Clone(targetEntry.RXLogPayload),
		RXLogHex:          targetEntry.RXLogHex,
		OriginCursorGroup: targetEntry.OriginCursorGroup,
	}
	b.mu.Unlock()

	// Deliver to socket outside ring buffer lock
	if err := writeFn(entryCopy); err != nil {
		// Advance-on-write invariant: do not advance cursor on failure
		return 0, false, err
	}

	if deferAck {
		return entryCopy.SeqID, true, nil
	}

	// Advance and persist cursor on successful write
	b.mu.Lock()
	err := b.cursors.SetCursor(cursorGroup, entryCopy.SeqID)
	b.mu.Unlock()
	return entryCopy.SeqID, true, err
}

// Close flushes and closes the active messages log file.
func (b *RingBuffer) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.logFile != nil {
		err := b.logFile.Close()
		b.logFile = nil
		return err
	}
	return nil
}
