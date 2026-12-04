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
			seqID, err := h.ring.AppendWithRXLogSeq(resp, rxLog)
			// The entry is retained in memory even when the disk write fails (the radio has
			// already popped it), so clients can still read it; surface the failure loudly.
			harvestedCount++
			if h.metrics != nil {
				switch opcode {
				case framing.RESP_CODE_CONTACT_MSG_RECV, framing.RESP_CODE_CONTACT_MSG_RECV_V3:
					h.metrics.IncHarvestedMessage("direct")
				case framing.RESP_CODE_CHANNEL_MSG_RECV, framing.RESP_CODE_CHANNEL_MSG_RECV_V3, framing.RESP_CODE_CHANNEL_DATA_RECV:
					h.metrics.IncHarvestedMessage("channel")
				}
			}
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
