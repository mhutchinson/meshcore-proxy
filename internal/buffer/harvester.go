package buffer

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mhutchinson/meshcore-proxy/internal/framing"
	"github.com/mhutchinson/meshcore-proxy/internal/metrics"
	"github.com/mhutchinson/meshcore-proxy/internal/pathspool"
	"github.com/mhutchinson/meshcore-proxy/internal/upstream"
)

// HarvesterOption configures Harvester parameters.
type HarvesterOption func(*Harvester)

// WithOnMessagesAvailable registers a callback invoked when one or more messages are committed.
func WithOnMessagesAvailable(fn func()) HarvesterOption {
	return func(h *Harvester) {
		h.onMessagesAvailable = fn
	}
}

// DefaultSweepInterval is how often the Harvester polls the radio queue even without a 0x83 push.
const DefaultSweepInterval = 60 * time.Second

// WithSweepInterval sets the periodic safety-sweep interval (d <= 0 disables sweeping).
func WithSweepInterval(d time.Duration) HarvesterOption {
	return func(h *Harvester) {
		h.sweepInterval = d
	}
}

// WithOnStorageError registers a callback invoked when a harvested message fails to persist to disk.
func WithOnStorageError(fn func(err error)) HarvesterOption {
	return func(h *Harvester) {
		h.onStorageError = fn
	}
}

// WithRXCorrelator injects an RXCorrelator to attach 0x88 RF metadata to harvested messages.
func WithRXCorrelator(corr *pathspool.RXCorrelator) HarvesterOption {
	return func(h *Harvester) {
		h.correlator = corr
	}
}

// WithMetrics attaches a Prometheus metrics Registry to record harvested direct vs channel messages.
func WithMetrics(m *metrics.Registry) HarvesterOption {
	return func(h *Harvester) {
		h.metrics = m
	}
}

// WithDedupWindow enables received message deduplication within window d (d <= 0 disables).
func WithDedupWindow(d time.Duration) HarvesterOption {
	return func(h *Harvester) {
		h.dedupWindow = d
	}
}

func withNowFunc(fn func() time.Time) HarvesterOption {
	return func(h *Harvester) {
		h.nowFn = fn
	}
}

const maxDedupEntries = 512

type dedupEntry struct {
	expiresAt time.Time
}

// Harvester runs an autonomous background drain loop triggered by PUSH_CODE_MSG_WAITING (0x83)
// or upstream reconnection events, draining physical radio SRAM into the durable RingBuffer.
type Harvester struct {
	submitter  upstream.UpstreamSubmitter
	ring       *RingBuffer
	correlator *pathspool.RXCorrelator
	metrics    *metrics.Registry

	triggerCh chan struct{}
	dirty     atomic.Bool

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	onMessagesAvailable func()
	onStorageError      func(err error)
	sweepInterval       time.Duration
	dedupWindow         time.Duration
	dedupCache          map[string]dedupEntry
	nowFn               func() time.Time
}

// NewHarvester creates and starts an Autonomous Queue Harvester.
func NewHarvester(submitter upstream.UpstreamSubmitter, ring *RingBuffer, opts ...HarvesterOption) *Harvester {
	ctx, cancel := context.WithCancel(context.Background())
	h := &Harvester{
		submitter: submitter,
		ring:      ring,
		triggerCh: make(chan struct{}, 1),
		ctx:       ctx,
		cancel:    cancel,

		sweepInterval: DefaultSweepInterval,
		dedupCache:    make(map[string]dedupEntry),
		nowFn:         time.Now,
	}

	for _, opt := range opts {
		opt(h)
	}

	if h.correlator == nil {
		h.correlator = pathspool.NewRXCorrelator(pathspool.DefaultCorrelatorCapacity, pathspool.DefaultCorrelatorTTL)
	}

	h.wg.Add(1)
	go h.run()

	return h
}

// Correlator returns the Harvester's RXCorrelator instance.
func (h *Harvester) Correlator() *pathspool.RXCorrelator {
	return h.correlator
}

// Trigger notifies the Harvester that new messages may be waiting in the upstream radio.
// Triggers coalesce cleanly into a dirty flag if a harvest loop is already in flight.
func (h *Harvester) Trigger() {
	h.dirty.Store(true)
	select {
	case h.triggerCh <- struct{}{}:
	default:
	}
}

func (h *Harvester) run() {
	defer h.wg.Done()

	var sweepC <-chan time.Time
	if h.sweepInterval > 0 {
		ticker := time.NewTicker(h.sweepInterval)
		defer ticker.Stop()
		sweepC = ticker.C
	}

	for {
		select {
		case <-h.ctx.Done():
			return
		case <-h.triggerCh:
			h.drainLoop()
		case <-sweepC:
			// Safety net for a missed 0x83 or a drain cut short by a transient upstream error.
			h.dirty.Store(true)
			h.drainLoop()
		}
	}
}

func (h *Harvester) drainLoop() {
	for h.dirty.Swap(false) {
		harvestedCount := 0

		for {
			select {
			case <-h.ctx.Done():
				return
			default:
			}

			resp, err := h.submitter.Execute(h.ctx, []byte{framing.CMD_SYNC_NEXT_MESSAGE})
			if err != nil {
				break
			}
			if len(resp) == 0 {
				break
			}

			opcode := resp[0]
			if opcode == framing.RESP_CODE_NO_MORE_MESSAGES || opcode == framing.RESP_CODE_ERR {
				break
			}

			if !IsStoreableMessage(opcode) {
				slog.Warn("harvester received unexpected opcode, ending drain cycle", "opcode", opcode)
				break
			}

			var rxLog []byte
			if h.correlator != nil {
				rxLog = h.correlator.MatchMessage(resp)
			}
			if h.isDuplicate(resp) {
				if h.metrics != nil {
					h.metrics.IncMessageDeduplicated()
				}
				slog.Debug("suppressed duplicate received message", "opcode", opcode)
				continue
			}
			if h.metrics != nil {
				switch opcode {
				case framing.RESP_CODE_CONTACT_MSG_RECV, framing.RESP_CODE_CONTACT_MSG_RECV_V3:
					h.metrics.IncHarvestedMessage("direct")
				case framing.RESP_CODE_CHANNEL_MSG_RECV, framing.RESP_CODE_CHANNEL_MSG_RECV_V3, framing.RESP_CODE_CHANNEL_DATA_RECV:
					h.metrics.IncHarvestedMessage("channel")
				}
			}
			seqID, err := h.ring.AppendWithRXLogSeq(resp, rxLog)
			// The entry is retained in memory even when the disk write fails (the radio has
			// already popped it), so clients can still read it; surface the failure loudly.
			harvestedCount++
			if err != nil {
				slog.Error("failed to persist harvested message", "seq_id", seqID, "opcode", opcode, "error", err)
				if h.onStorageError != nil {
					h.onStorageError(err)
				}
			}
			slog.Info("harvested offline message",
				"seq_id", seqID,
				"opcode", opcode,
				"correlated_rx_log", len(rxLog) > 0,
				"queue_head", seqID,
			)
		}

		if harvestedCount > 0 && h.onMessagesAvailable != nil {
			h.onMessagesAvailable()
		}
	}
}

// Close gracefully terminates the Harvester background loop.
func (h *Harvester) Close() error {
	h.cancel()
	h.wg.Wait()
	return nil
}

func (h *Harvester) isDuplicate(resp []byte) bool {
	if h.dedupWindow <= 0 {
		return false
	}
	key, ok := messageDedupKey(resp)
	if !ok {
		return false
	}
	now := time.Now()
	if h.nowFn != nil {
		now = h.nowFn()
	}

	for k, e := range h.dedupCache {
		if !now.Before(e.expiresAt) {
			delete(h.dedupCache, k)
		}
	}
	if _, exists := h.dedupCache[key]; exists {
		return true
	}

	if len(h.dedupCache) >= maxDedupEntries {
		var oldestKey string
		var oldestTime time.Time
		first := true
		for k, e := range h.dedupCache {
			if first || e.expiresAt.Before(oldestTime) {
				oldestKey = k
				oldestTime = e.expiresAt
				first = false
			}
		}
		if !first {
			delete(h.dedupCache, oldestKey)
		}
	}
	h.dedupCache[key] = dedupEntry{expiresAt: now.Add(h.dedupWindow)}
	return false
}

func messageDedupKey(resp []byte) (string, bool) {
	if len(resp) == 0 {
		return "", false
	}
	switch resp[0] {
	case framing.RESP_CODE_CONTACT_MSG_RECV:
		if len(resp) < 13 {
			return "", false
		}
		txtType := resp[8]
		textOff := 13
		if txtType == 2 {
			if len(resp) < 17 {
				return "", false
			}
			textOff = 17
		}
		return buildContactDedupKey(resp[1:7], txtType, resp[9:13], resp[textOff:]), true

	case framing.RESP_CODE_CONTACT_MSG_RECV_V3:
		if len(resp) < 16 {
			return "", false
		}
		txtType := resp[11]
		textOff := 16
		if txtType == 2 {
			if len(resp) < 20 {
				return "", false
			}
			textOff = 20
		}
		return buildContactDedupKey(resp[4:10], txtType, resp[12:16], resp[textOff:]), true

	case framing.RESP_CODE_CHANNEL_MSG_RECV:
		if len(resp) < 8 {
			return "", false
		}
		return buildChannelDedupKey(resp[1], resp[3], resp[4:8], resp[8:]), true

	case framing.RESP_CODE_CHANNEL_MSG_RECV_V3:
		if len(resp) < 11 {
			return "", false
		}
		return buildChannelDedupKey(resp[4], resp[6], resp[7:11], resp[11:]), true

	default:
		return "", false
	}
}

func buildContactDedupKey(pubKeyPrefix6 []byte, txtType byte, ts4 []byte, text []byte) string {
	buf := make([]byte, 0, 12+len(text))
	buf = append(buf, 'C')
	buf = append(buf, pubKeyPrefix6[:6]...)
	buf = append(buf, txtType)
	buf = append(buf, ts4[:4]...)
	buf = append(buf, text...)
	return string(buf)
}

func buildChannelDedupKey(ch byte, txtType byte, ts4 []byte, text []byte) string {
	buf := make([]byte, 0, 7+len(text))
	buf = append(buf, 'H', ch, txtType)
	buf = append(buf, ts4[:4]...)
	buf = append(buf, text...)
	return string(buf)
}
