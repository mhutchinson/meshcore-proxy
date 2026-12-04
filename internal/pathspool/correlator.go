package pathspool

import (
	"bytes"
	"sync"
	"time"

	"github.com/mhutchinson/meshcore-proxy/internal/framing"
)

const (
	// DefaultCorrelatorCapacity is the bounded FIFO staging ring capacity.
	DefaultCorrelatorCapacity = 32
	// DefaultCorrelatorTTL is the maximum age of a staged 0x88 RX log frame.
	DefaultCorrelatorTTL = 10 * time.Second
)

type stagedRX struct {
	raw              []byte
	pkt              *RxLogPacket
	effectivePathLen byte
	stagedAt         time.Time
}

// RXCorrelator stages recent message-bearing PUSH_CODE_LOG_RX_DATA (0x88) frames
// in a bounded FIFO ring and matches them against harvested offline message frames.
type RXCorrelator struct {
	mu         sync.Mutex
	maxEntries int
	ttl        time.Duration
	nowFn      func() time.Time
	entries    []stagedRX
}

// NewRXCorrelator creates a bounded FIFO correlation staging ring.
func NewRXCorrelator(maxEntries int, ttl time.Duration) *RXCorrelator {
	if maxEntries <= 0 {
		maxEntries = DefaultCorrelatorCapacity
	}
	if ttl <= 0 {
		ttl = DefaultCorrelatorTTL
	}
	return &RXCorrelator{
		maxEntries: maxEntries,
		ttl:        ttl,
		nowFn:      time.Now,
		entries:    make([]stagedRX, 0, maxEntries),
	}
}

// StageRXLog parses raw0x88 and stages it if it carries a message payload type.
func (c *RXCorrelator) StageRXLog(raw0x88 []byte) {
	pkt, err := ParseLogRxData(raw0x88)
	if err != nil {
		return
	}
	if !isMessagePayloadType(pkt.PayloadType) {
		return
	}

	effectivePathLen := framing.PathLenDirect
	if pkt.RouteType == framing.ROUTE_TYPE_FLOOD || pkt.RouteType == framing.ROUTE_TYPE_TRANSPORT_FLOOD {
		effectivePathLen = pkt.PathLen
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	now := c.nowFn()
	c.pruneExpiredLocked(now)

	if len(c.entries) >= c.maxEntries {
		c.entries = c.entries[1:]
	}

	c.entries = append(c.entries, stagedRX{
		raw:              bytes.Clone(raw0x88),
		pkt:              pkt,
		effectivePathLen: effectivePathLen,
		stagedAt:         now,
	})
}

// MatchMessage pops and returns the oldest staged 0x88 frame matching msgFrame, or nil.
func (c *RXCorrelator) MatchMessage(msgFrame []byte) []byte {
	opcode, msgPathLen, msgSNR, hasSNR, ok := extractMsgMatchFields(msgFrame)
	if !ok {
		return nil
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	now := c.nowFn()
	c.pruneExpiredLocked(now)

	for i, entry := range c.entries {
		if !matchesPayloadType(opcode, entry.pkt.PayloadType) {
			continue
		}
		if hasSNR && entry.pkt.SNR != msgSNR {
			continue
		}
		if !matchesPathLen(msgPathLen, entry) {
			continue
		}

		matched := bytes.Clone(entry.raw)
		c.entries = append(c.entries[:i], c.entries[i+1:]...)
		return matched
	}

	return nil
}

// Len returns the number of currently staged unconsumed RX log entries.
func (c *RXCorrelator) Len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.pruneExpiredLocked(c.nowFn())
	return len(c.entries)
}

func (c *RXCorrelator) pruneExpiredLocked(now time.Time) {
	cutoff := now.Add(-c.ttl)
	n := 0
	for _, entry := range c.entries {
		if !entry.stagedAt.Before(cutoff) {
			c.entries[n] = entry
			n++
		}
	}
	c.entries = c.entries[:n]
}

func isMessagePayloadType(payloadType byte) bool {
	switch payloadType {
	case framing.PAYLOAD_TYPE_RESPONSE,
		framing.PAYLOAD_TYPE_TXT_MSG,
		framing.PAYLOAD_TYPE_GRP_TXT,
		framing.PAYLOAD_TYPE_GRP_DATA,
		framing.PAYLOAD_TYPE_ANON_REQ:
		return true
	default:
		return false
	}
}

func extractMsgMatchFields(msgFrame []byte) (opcode byte, pathLen byte, snr int8, hasSNR bool, ok bool) {
	if len(msgFrame) < 1 {
		return 0, 0, 0, false, false
	}
	opcode = msgFrame[0]
	switch opcode {
	case framing.RESP_CODE_CONTACT_MSG_RECV:
		if len(msgFrame) < 8 {
			return 0, 0, 0, false, false
		}
		return opcode, msgFrame[7], 0, false, true
	case framing.RESP_CODE_CHANNEL_MSG_RECV:
		if len(msgFrame) < 3 {
			return 0, 0, 0, false, false
		}
		return opcode, msgFrame[2], 0, false, true
	case framing.RESP_CODE_CONTACT_MSG_RECV_V3:
		if len(msgFrame) < 11 {
			return 0, 0, 0, false, false
		}
		return opcode, msgFrame[10], int8(msgFrame[1]), true, true
	case framing.RESP_CODE_CHANNEL_MSG_RECV_V3, framing.RESP_CODE_CHANNEL_DATA_RECV:
		if len(msgFrame) < 6 {
			return 0, 0, 0, false, false
		}
		return opcode, msgFrame[5], int8(msgFrame[1]), true, true
	default:
		return 0, 0, 0, false, false
	}
}

func matchesPayloadType(msgOpcode byte, rfPayloadType byte) bool {
	switch msgOpcode {
	case framing.RESP_CODE_CONTACT_MSG_RECV, framing.RESP_CODE_CONTACT_MSG_RECV_V3:
		return rfPayloadType == framing.PAYLOAD_TYPE_TXT_MSG ||
			rfPayloadType == framing.PAYLOAD_TYPE_RESPONSE ||
			rfPayloadType == framing.PAYLOAD_TYPE_ANON_REQ
	case framing.RESP_CODE_CHANNEL_MSG_RECV, framing.RESP_CODE_CHANNEL_MSG_RECV_V3:
		return rfPayloadType == framing.PAYLOAD_TYPE_GRP_TXT
	case framing.RESP_CODE_CHANNEL_DATA_RECV:
		return rfPayloadType == framing.PAYLOAD_TYPE_GRP_DATA
	default:
		return false
	}
}

func matchesPathLen(msgPathLen byte, entry stagedRX) bool {
	if msgPathLen == framing.PathLenDirect {
		return entry.effectivePathLen == framing.PathLenDirect || entry.pkt.HashCount == 0
	}
	return entry.effectivePathLen == msgPathLen || entry.pkt.PathLen == msgPathLen
}
