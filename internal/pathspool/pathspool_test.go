package pathspool

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/mhutchinson/meshcore-proxy/internal/framing"
)

func makePubKey(seed byte) []byte {
	k := make([]byte, 32)
	for i := range k {
		k[i] = seed + byte(i)
	}
	return k
}

func TestPathStorePersistenceAndLookup(t *testing.T) {
	dir := t.TempDir()
	ps, err := NewPathStore(dir, 100)
	if err != nil {
		t.Fatalf("NewPathStore failed: %v", err)
	}

	k1 := makePubKey(0x10)
	if err := ps.Upsert(k1, 1700000001, 0x03, []byte{0xAA, 0xBB, 0xCC}, 20, -80); err != nil {
		t.Fatalf("Upsert k1 failed: %v", err)
	}

	// Reject OUT_PATH_UNKNOWN (0xFF)
	if err := ps.Upsert(k1, 1700000002, framing.PathLenDirect, nil, 0, 0); err == nil {
		t.Fatal("expected error when upserting 0xFF path_len")
	}

	// Lookup by full 32-byte key
	rec, ok := ps.Lookup(k1)
	if !ok {
		t.Fatal("expected Lookup by 32-byte key to hit")
	}
	if rec.PathLen != 0x03 || rec.PathHex != "aabbcc" || rec.LastSNR != 20 || rec.LastRSSI != -80 {
		t.Fatalf("unexpected PathRecord: %+v", rec)
	}

	// Lookup by 7-byte prefix
	recPrefix, ok := ps.Lookup(k1[:7])
	if !ok {
		t.Fatal("expected Lookup by 7-byte prefix to hit")
	}
	if recPrefix.PubKeyHex != rec.PubKeyHex {
		t.Fatalf("prefix lookup mismatch: got %s, want %s", recPrefix.PubKeyHex, rec.PubKeyHex)
	}

	// Wire response encoding
	resp, err := EncodeAdvertPathResponse(recPrefix)
	if err != nil {
		t.Fatalf("EncodeAdvertPathResponse failed: %v", err)
	}
	if len(resp) != 9 || resp[0] != framing.RESP_CODE_ADVERT_PATH || resp[5] != 0x03 || !bytes.Equal(resp[6:], []byte{0xAA, 0xBB, 0xCC}) {
		t.Fatalf("unexpected encoded RESP_CODE_ADVERT_PATH: %x", resp)
	}
	if ts := binary.LittleEndian.Uint32(resp[1:5]); ts != 1700000001 {
		t.Fatalf("timestamp mismatch: got %d", ts)
	}

	// Reload from disk and verify persistence (writes are debounced, so flush first)
	if err := ps.Flush(); err != nil {
		t.Fatalf("Flush failed: %v", err)
	}
	psReloaded, err := NewPathStore(dir, 100)
	if err != nil {
		t.Fatalf("NewPathStore reload failed: %v", err)
	}
	recReloaded, ok := psReloaded.Lookup(k1[:7])
	if !ok || recReloaded.PathHex != "aabbcc" {
		t.Fatalf("reloaded lookup failed: ok=%v rec=%+v", ok, recReloaded)
	}
}

func TestPathStoreCapacityEvictionAndPrefixUpgrade(t *testing.T) {
	ps, err := NewPathStore("", 4)
	if err != nil {
		t.Fatalf("NewPathStore in-memory failed: %v", err)
	}

	// Insert with 7-byte prefix first, then upgrade with full 32-byte key
	k0 := makePubKey(0x01)
	if err := ps.Upsert(k0[:7], 100, 0x01, []byte{0x11}, 12, -70); err != nil {
		t.Fatalf("prefix upsert failed: %v", err)
	}
	if err := ps.Upsert(k0, 101, 0x01, []byte{0x11}, 0, 0); err != nil {
		t.Fatalf("full key upgrade failed: %v", err)
	}
	if ps.Count() != 1 {
		t.Fatalf("expected prefix upgrade to keep count at 1, got %d", ps.Count())
	}
	rec0, ok := ps.Lookup(k0)
	if !ok || rec0.LastSNR != 12 || rec0.LastRSSI != -70 {
		t.Fatalf("expected SNR/RSSI preserved on upgrade, got %+v", rec0)
	}

	// Insert 4 more keys -> total 5 with capacity 4 -> k0 should be evicted
	for i := byte(2); i <= 5; i++ {
		if err := ps.Upsert(makePubKey(i), uint32(100+i), 0x00, nil, 0, 0); err != nil {
			t.Fatalf("upsert %d failed: %v", i, err)
		}
	}
	if ps.Count() != 4 {
		t.Fatalf("expected count 4 after eviction, got %d", ps.Count())
	}
	if _, ok := ps.Lookup(k0); ok {
		t.Fatal("expected oldest key k0 to be evicted")
	}

	// Prefix collision between two different 32-byte keys sharing the same 7-byte prefix
	kA := makePubKey(0x30)
	kB := makePubKey(0x30)
	kB[31] ^= 0xFF
	if err := ps.Upsert(kA, 200, 0x01, []byte{0xAA}, 5, -75); err != nil {
		t.Fatalf("upsert kA failed: %v", err)
	}
	if err := ps.Upsert(kB, 201, 0x01, []byte{0xBB}, 6, -72); err != nil {
		t.Fatalf("upsert kB failed: %v", err)
	}
	// kA must have been pruned from records so only 1 record exists for that 7-byte prefix
	ps.mu.Lock()
	_, kAExists := ps.records[hex.EncodeToString(kA)]
	ps.mu.Unlock()
	if kAExists {
		t.Fatal("expected stale colliding 32-byte key kA to be pruned on prefix collision")
	}
	recB, ok := ps.Lookup(kB[:7])
	if !ok || recB.PathHex != "bb" {
		t.Fatalf("expected colliding prefix lookup to return kB, got %+v", recB)
	}
}

func TestRXCorrelatorMatchingAndBounds(t *testing.T) {
	now := time.Unix(1700000000, 0)
	corr := NewRXCorrelator(32, 10*time.Second)
	corr.nowFn = func() time.Time { return now }

	// 1. Direct message (flood 3-hop)
	rxDM := buildTestRxLogFrame(18, -82, framing.ROUTE_TYPE_FLOOD, framing.PAYLOAD_TYPE_TXT_MSG, 0, nil, 0x03, []byte{0xAA, 0xBB, 0xCC}, []byte("dm"))
	corr.StageRXLog(rxDM)

	// 2. Channel message (0-hop direct -> effective pathLen = 0xFF)
	rxChanDirect := buildTestRxLogFrame(-4, -95, framing.ROUTE_TYPE_DIRECT, framing.PAYLOAD_TYPE_GRP_TXT, 0, nil, 0x00, nil, []byte("chan"))
	corr.StageRXLog(rxChanDirect)

	// Non-message packet (advert) should NOT be staged
	rxAdv := buildTestRxLogFrame(10, -70, framing.ROUTE_TYPE_FLOOD, framing.PAYLOAD_TYPE_ADVERT, 0, nil, 0x01, []byte{0x01}, makePubKey(0x55))
	corr.StageRXLog(rxAdv)
	if corr.Len() != 2 {
		t.Fatalf("expected 2 staged message entries, got %d", corr.Len())
	}

	// Match V3 channel direct message: [17, snr(-4), 0, 0, ch=0, path_len=0xFF, ...]
	snrNeg4 := int8(-4)
	msgChanV3 := []byte{framing.RESP_CODE_CHANNEL_MSG_RECV_V3, byte(snrNeg4), 0, 0, 0, framing.PathLenDirect, 0, 0, 0, 0, 0, 'h', 'i'}
	matchedChan := corr.MatchMessage(msgChanV3)
	if !bytes.Equal(matchedChan, rxChanDirect) {
		t.Fatalf("channel direct match mismatch: got %x, want %x", matchedChan, rxChanDirect)
	}

	// Mismatched SNR should NOT match DM
	msgDMWrongSNR := []byte{framing.RESP_CODE_CONTACT_MSG_RECV_V3, 99, 0, 0, 1, 2, 3, 4, 5, 6, 0x03, 0}
	if m := corr.MatchMessage(msgDMWrongSNR); m != nil {
		t.Fatalf("expected nil match on wrong SNR, got %x", m)
	}

	// Matching V3 DM: [16, snr(18), 0, 0, prefix:6, path_len=0x03, ...]
	msgDMV3 := []byte{framing.RESP_CODE_CONTACT_MSG_RECV_V3, 18, 0, 0, 1, 2, 3, 4, 5, 6, 0x03, 0}
	matchedDM := corr.MatchMessage(msgDMV3)
	if !bytes.Equal(matchedDM, rxDM) {
		t.Fatalf("DM match mismatch: got %x, want %x", matchedDM, rxDM)
	}

	// Second match pops nothing (already consumed)
	if m := corr.MatchMessage(msgDMV3); m != nil {
		t.Fatalf("expected nil after entry popped, got %x", m)
	}

	// Test TTL expiry
	corr.StageRXLog(rxDM)
	now = now.Add(11 * time.Second)
	if m := corr.MatchMessage(msgDMV3); m != nil {
		t.Fatalf("expected nil after TTL expiry, got %x", m)
	}

	// Test 32-entry bound
	for i := 0; i < 40; i++ {
		frame := buildTestRxLogFrame(int8(i), -80, framing.ROUTE_TYPE_FLOOD, framing.PAYLOAD_TYPE_TXT_MSG, 0, nil, 0x01, []byte{byte(i)}, []byte("m"))
		corr.StageRXLog(frame)
	}
	if corr.Len() != 32 {
		t.Fatalf("expected bounded correlator len 32, got %d", corr.Len())
	}
}

func TestPathStoreDebouncesDiskWrites(t *testing.T) {
	dir := t.TempDir()
	ps, err := NewPathStore(dir, 100)
	if err != nil {
		t.Fatal(err)
	}
	ps.SetFlushInterval(50 * time.Millisecond)
	path := filepath.Join(dir, "paths.json")

	for i := 0; i < 10; i++ {
		if err := ps.Upsert(makePubKey(byte(i+1)), 1700000000, 0x01, []byte{byte(i)}, 1, -50); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := os.Stat(path); err == nil {
		t.Fatal("expected no paths.json write before the debounce window elapses")
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(path); err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	reloaded, err := NewPathStore(dir, 100)
	if err != nil {
		t.Fatal(err)
	}
	if reloaded.Count() != 10 {
		t.Fatalf("expected 10 coalesced records persisted, got %d", reloaded.Count())
	}
}

func TestPathStoreCloseFlushesPendingWrites(t *testing.T) {
	dir := t.TempDir()
	ps, err := NewPathStore(dir, 100)
	if err != nil {
		t.Fatal(err)
	}
	ps.SetFlushInterval(time.Hour)
	if err := ps.Upsert(makePubKey(0x21), 1700000000, 0x01, []byte{0x01}, 1, -50); err != nil {
		t.Fatal(err)
	}
	if err := ps.Close(); err != nil {
		t.Fatal(err)
	}
	reloaded, err := NewPathStore(dir, 100)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := reloaded.Lookup(makePubKey(0x21)); !ok {
		t.Fatal("expected record flushed by Close")
	}
}
