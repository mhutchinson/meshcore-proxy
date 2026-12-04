package pathspool

import (
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/mhutchinson/meshcore-proxy/internal/framing"
)

// DefaultMaxPaths is the default bounded capacity for persisted contact advert paths.
const DefaultMaxPaths = 4096

// DefaultFlushInterval is the debounce window used to coalesce paths.json rewrites.
const DefaultFlushInterval = 500 * time.Millisecond

var (
	// ErrInvalidPubKey indicates the provided public key is shorter than the 7-byte prefix minimum.
	ErrInvalidPubKey = errors.New("pathspool: public key must be at least 7 bytes")
	// ErrInvalidAdvertPath indicates an invalid or unknown (0xFF) advert path payload.
	ErrInvalidAdvertPath = errors.New("pathspool: invalid or unknown advert path")
)

// PathRecord stores the most recently observed inbound advert path for a contact.
type PathRecord struct {
	PubKeyHex     string `json:"pub_key_hex"`
	RecvTimestamp uint32 `json:"recv_timestamp"`
	PathLen       byte   `json:"path_len"`
	PathHex       string `json:"path_hex"`
	LastSNR       int8   `json:"last_snr"`
	LastRSSI      int8   `json:"last_rssi"`
	UpdatedSeq    uint64 `json:"updated_seq,omitempty"`
}

type persistedPaths struct {
	Records []PathRecord `json:"records"`
}

// PathStore manages a thread-safe bounded cache of contact advert paths persisted to paths.json.
type PathStore struct {
	path     string
	capacity int

	mu            sync.Mutex
	records       map[string]PathRecord
	nextSeq       uint64
	flushInterval time.Duration
	flushTimer    *time.Timer
	dirty         bool
}

// NewPathStore initializes a PathStore backed by <dir>/paths.json (or in-memory if dir is empty).
func NewPathStore(dir string, capacity int) (*PathStore, error) {
	if capacity <= 0 {
		capacity = DefaultMaxPaths
	}

	ps := &PathStore{
		capacity:      capacity,
		records:       make(map[string]PathRecord),
		flushInterval: DefaultFlushInterval,
	}

	if dir != "" {
		if err := os.MkdirAll(dir, 0755); err != nil {
			return nil, err
		}
		ps.path = filepath.Join(dir, "paths.json")
		if data, err := os.ReadFile(ps.path); err == nil {
			var persisted persistedPaths
			if err := json.Unmarshal(data, &persisted); err == nil {
				for _, rec := range persisted.Records {
					if rec.PubKeyHex == "" {
						continue
					}
					ps.records[rec.PubKeyHex] = rec
					if rec.UpdatedSeq > ps.nextSeq {
						ps.nextSeq = rec.UpdatedSeq
					}
				}
			}
		}
	}

	return ps, nil
}

// Upsert stores or updates the inbound advert path for pubKey (32 bytes or >= 7-byte prefix).
func (ps *PathStore) Upsert(pubKey []byte, recvTimestamp uint32, pathLen byte, path []byte, snr int8, rssi int8) error {
	if len(pubKey) < 7 {
		return ErrInvalidPubKey
	}
	if pathLen == framing.PathLenDirect {
		return ErrInvalidAdvertPath
	}

	hashSize := int((pathLen >> 6) + 1)
	hashCount := int(pathLen & 63)
	if hashSize == 4 || hashSize*hashCount > framing.MaxPathSize || len(path) != hashSize*hashCount {
		return ErrInvalidAdvertPath
	}

	var key string
	prefixHex := hex.EncodeToString(pubKey[:7])
	if len(pubKey) >= 32 {
		key = hex.EncodeToString(pubKey[:32])
	} else {
		key = prefixHex
	}
	pathHex := hex.EncodeToString(path)

	ps.mu.Lock()
	defer ps.mu.Unlock()

	// If updating with a 7-byte prefix only, reuse the most recent existing 32-byte record with matching prefix if present.
	if len(pubKey) < 32 {
		var bestSeq uint64
		for k, rec := range ps.records {
			if strings.HasPrefix(k, prefixHex) && rec.UpdatedSeq >= bestSeq {
				key = k
				bestSeq = rec.UpdatedSeq
			}
		}
	} else if key != prefixHex {
		// Upgrade any prefix-only entry or stale 7-byte prefix collision to the new 32-byte key.
		for k, oldRec := range ps.records {
			if k != key && strings.HasPrefix(k, prefixHex) {
				if snr == 0 && rssi == 0 && oldRec.PathLen == pathLen && oldRec.PathHex == pathHex {
					snr = oldRec.LastSNR
					rssi = oldRec.LastRSSI
				}
				delete(ps.records, k)
			}
		}
	}

	if existing, ok := ps.records[key]; ok {
		if snr == 0 && rssi == 0 && existing.PathLen == pathLen && existing.PathHex == pathHex {
			snr = existing.LastSNR
			rssi = existing.LastRSSI
		}
	}

	ps.nextSeq++
	ps.records[key] = PathRecord{
		PubKeyHex:     key,
		RecvTimestamp: recvTimestamp,
		PathLen:       pathLen,
		PathHex:       pathHex,
		LastSNR:       snr,
		LastRSSI:      rssi,
		UpdatedSeq:    ps.nextSeq,
	}

	for len(ps.records) > ps.capacity {
		ps.evictOldestLocked()
	}

	return ps.scheduleSaveLocked()
}

// SetFlushInterval changes the paths.json debounce window; d <= 0 persists synchronously on every Upsert.
func (ps *PathStore) SetFlushInterval(d time.Duration) {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	ps.flushInterval = d
}

// scheduleSaveLocked marks the store dirty and arms a single debounced background flush, so advert
// bursts never trigger a full-file rewrite and fsync per packet on the caller's goroutine.
func (ps *PathStore) scheduleSaveLocked() error {
	if ps.path == "" {
		return nil
	}
	if ps.flushInterval <= 0 {
		ps.dirty = false
		return ps.saveLocked()
	}
	ps.dirty = true
	if ps.flushTimer == nil {
		ps.flushTimer = time.AfterFunc(ps.flushInterval, func() {
			ps.mu.Lock()
			ps.flushTimer = nil
			err := ps.flushLocked()
			ps.mu.Unlock()
			if err != nil {
				slog.Error("failed to persist advert path store", "error", err)
			}
		})
	}
	return nil
}

func (ps *PathStore) flushLocked() error {
	if !ps.dirty {
		return nil
	}
	ps.dirty = false
	if err := ps.saveLocked(); err != nil {
		ps.dirty = true
		return err
	}
	return nil
}

// Flush synchronously persists any pending changes to paths.json.
func (ps *PathStore) Flush() error {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	if ps.flushTimer != nil {
		ps.flushTimer.Stop()
		ps.flushTimer = nil
	}
	return ps.flushLocked()
}

// Close flushes pending changes; later Upserts persist synchronously.
func (ps *PathStore) Close() error {
	if err := ps.Flush(); err != nil {
		return err
	}
	ps.SetFlushInterval(0)
	return nil
}

// UpsertFromResponse parses a RESP_CODE_ADVERT_PATH (22) frame and stores it for pubKey.
func (ps *PathStore) UpsertFromResponse(pubKey []byte, resp []byte) error {
	if len(resp) < 6 || resp[0] != framing.RESP_CODE_ADVERT_PATH {
		return ErrInvalidAdvertPath
	}
	ts := binary.LittleEndian.Uint32(resp[1:5])
	pathLen := resp[5]
	hashSize := int((pathLen >> 6) + 1)
	hashCount := int(pathLen & 63)
	pathByteLen := hashSize * hashCount
	if hashSize > 3 || 6+pathByteLen > len(resp) {
		return ErrInvalidAdvertPath
	}
	path := resp[6 : 6+pathByteLen]
	return ps.Upsert(pubKey, ts, pathLen, path, 0, 0)
}

// Lookup finds the most recent PathRecord matching either the full 32-byte pubKey or its 7-byte prefix.
func (ps *PathStore) Lookup(pubKeyOrPrefix []byte) (PathRecord, bool) {
	if len(pubKeyOrPrefix) < 7 {
		return PathRecord{}, false
	}

	ps.mu.Lock()
	defer ps.mu.Unlock()

	if len(pubKeyOrPrefix) >= 32 {
		fullKey := hex.EncodeToString(pubKeyOrPrefix[:32])
		if rec, ok := ps.records[fullKey]; ok {
			return rec, true
		}
	}

	prefixHex := hex.EncodeToString(pubKeyOrPrefix[:7])
	var best PathRecord
	found := false
	for key, rec := range ps.records {
		if strings.HasPrefix(key, prefixHex) {
			if !found || rec.UpdatedSeq > best.UpdatedSeq || (rec.UpdatedSeq == best.UpdatedSeq && rec.RecvTimestamp > best.RecvTimestamp) {
				best = rec
				found = true
			}
		}
	}
	return best, found
}

// Count returns the number of currently stored contact path records.
func (ps *PathStore) Count() int {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	return len(ps.records)
}

// EncodeAdvertPathResponse encodes a PathRecord into a RESP_CODE_ADVERT_PATH (22) wire frame payload.
func EncodeAdvertPathResponse(rec PathRecord) ([]byte, error) {
	pathBytes, err := hex.DecodeString(rec.PathHex)
	if err != nil {
		return nil, err
	}
	resp := make([]byte, 6+len(pathBytes))
	resp[0] = framing.RESP_CODE_ADVERT_PATH
	binary.LittleEndian.PutUint32(resp[1:5], rec.RecvTimestamp)
	resp[5] = rec.PathLen
	copy(resp[6:], pathBytes)
	return resp, nil
}

func (ps *PathStore) evictOldestLocked() {
	var oldestKey string
	var oldestSeq uint64
	first := true
	for k, rec := range ps.records {
		if first || rec.UpdatedSeq < oldestSeq {
			oldestKey = k
			oldestSeq = rec.UpdatedSeq
			first = false
		}
	}
	if !first {
		delete(ps.records, oldestKey)
	}
}

func (ps *PathStore) saveLocked() error {
	if ps.path == "" {
		return nil
	}

	out := persistedPaths{
		Records: make([]PathRecord, 0, len(ps.records)),
	}
	for _, rec := range ps.records {
		out.Records = append(out.Records, rec)
	}

	data, err := json.MarshalIndent(out, "", "  ")
	if err != nil {
		return err
	}

	tmpPath := ps.path + ".tmp"
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0644)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return err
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
	if err := os.Rename(tmpPath, ps.path); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	return nil
}
