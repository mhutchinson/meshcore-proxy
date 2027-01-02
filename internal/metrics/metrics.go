package metrics

import (
	"bytes"
	"fmt"
	"io"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

var defaultDurationBuckets = []float64{
	0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
}

// ListenerSessionCount captures the active downstream session count for a single listener.
type ListenerSessionCount struct {
	Listener string
	Role     string
	Count    int
}

// CursorSnapshot captures the current bookmark and unread lag for a single cursor group.
type CursorSnapshot struct {
	Group  string
	SeqID  uint64
	Unread uint64
}

// Snapshot represents a point-in-time view of live proxy state for /metrics, /healthz, and /readyz.
type Snapshot struct {
	UpstreamConnected bool
	RingBufferHead    uint64
	RingBufferOldest  uint64
	RingBufferSize    int
	CachedPaths       int
	ListenerSessions  []ListenerSessionCount
	Cursors           []CursorSnapshot
}

type upstreamCmdKey struct {
	opcode byte
	status string
}

type downstreamCmdKey struct {
	listener string
	role     string
	action   string
}

type rfPacketKey struct {
	routeType   string
	payloadType string
}

type listenerKey struct {
	listener string
	role     string
}

type downstreamDisconnectKey struct {
	listener string
	reason   string
}

// Registry records thread-safe Prometheus counters and latency histograms using only Go stdlib primitives.
type Registry struct {
	upstreamReconnects   atomic.Uint64
	storageErrors        atomic.Uint64
	outboundEchoesCh     atomic.Uint64
	outboundEchoesDM     atomic.Uint64
	sendAcksRouted       atomic.Uint64
	sendAcksOrphaned     atomic.Uint64
	channelCacheHits     atomic.Uint64
	messagesDeduplicated atomic.Uint64

	mu                    sync.RWMutex
	upstreamCmds          map[upstreamCmdKey]uint64
	downstreamCmds        map[downstreamCmdKey]uint64
	downstreamDisconnects map[downstreamDisconnectKey]uint64
	downstreamSessions    map[listenerKey]int
	registeredCursors     map[string]struct{}
	pushFrames              map[byte]uint64
	rfPackets               map[rfPacketKey]uint64
	advertQueries           map[string]uint64
	seenChannelHashes       [256]bool
	knownChannelHashes      [256]bool
	rfChannelPacketsKnown   uint64
	rfChannelPacketsUnknown uint64
	harvestedDirect         uint64
	harvestedChannel        uint64

	histMu        sync.Mutex
	cmdDurBuckets []uint64
	cmdDurCount   uint64
	cmdDurSum     float64
}

// NewRegistry creates an initialized Registry ready for concurrent instrumentation.
func NewRegistry() *Registry {
	return &Registry{
		upstreamCmds:          make(map[upstreamCmdKey]uint64),
		downstreamCmds:        make(map[downstreamCmdKey]uint64),
		downstreamDisconnects: make(map[downstreamDisconnectKey]uint64),
		downstreamSessions:    make(map[listenerKey]int),
		registeredCursors:     make(map[string]struct{}),
		pushFrames:            make(map[byte]uint64),
		rfPackets:             make(map[rfPacketKey]uint64),
		advertQueries: map[string]uint64{
			"hit":  0,
			"miss": 0,
		},
		cmdDurBuckets: make([]uint64, len(defaultDurationBuckets)),
	}
}

// RegisterListener pre-seeds a configured listener so its active session gauge emits 0 on boot.
func (r *Registry) RegisterListener(name, role string) {
	if r == nil {
		return
	}
	r.mu.Lock()
	r.downstreamSessions[listenerKey{listener: name, role: role}] = 0
	r.mu.Unlock()
}

// RegisterCursor pre-seeds a configured cursor group so cursor gauges emit 0 on boot.
func (r *Registry) RegisterCursor(group string) {
	if r == nil || group == "" {
		return
	}
	r.mu.Lock()
	r.registeredCursors[group] = struct{}{}
	r.mu.Unlock()
}

// IncUpstreamReconnects increments the upstream reconnection counter.
func (r *Registry) IncUpstreamReconnects() {
	if r == nil {
		return
	}
	r.upstreamReconnects.Add(1)
}

// IncStorageErrors increments the disk persistence failure counter (message log or cursor writes).
func (r *Registry) IncStorageErrors() {
	if r == nil {
		return
	}
	r.storageErrors.Add(1)
}

// IncOutboundEcho increments the synthesized outbound echo counter for "channel" or "dm".
func (r *Registry) IncOutboundEcho(kind string) {
	if r == nil {
		return
	}
	switch kind {
	case "channel":
		r.outboundEchoesCh.Add(1)
	case "dm":
		r.outboundEchoesDM.Add(1)
	}
}

// IncSendAck increments the PUSH_CODE_SEND_CONFIRMED (0x82) routing counter ("routed" or "orphaned").
func (r *Registry) IncSendAck(outcome string) {
	if r == nil {
		return
	}
	switch outcome {
	case "routed":
		r.sendAcksRouted.Add(1)
	case "orphaned":
		r.sendAcksOrphaned.Add(1)
	}
}

// IncChannelCacheHit increments the CMD_GET_CHANNEL (31) cache hit counter.
func (r *Registry) IncChannelCacheHit() {
	if r == nil {
		return
	}
	r.channelCacheHits.Add(1)
}

// IncMessageDeduplicated increments the count of duplicate received messages skipped by the Harvester.
func (r *Registry) IncMessageDeduplicated() {
	if r == nil {
		return
	}
	r.messagesDeduplicated.Add(1)
}

// RecordUpstreamCommand records an executed upstream command's outcome ("ok", "err", or "timeout") and duration.
func (r *Registry) RecordUpstreamCommand(opcode byte, status string, duration time.Duration) {
	if r == nil {
		return
	}
	r.mu.Lock()
	r.upstreamCmds[upstreamCmdKey{opcode: opcode, status: status}]++
	r.mu.Unlock()

	secs := duration.Seconds()
	if secs < 0 {
		secs = 0
	}
	r.histMu.Lock()
	r.cmdDurSum += secs
	r.cmdDurCount++
	for i, bound := range defaultDurationBuckets {
		if secs <= bound {
			r.cmdDurBuckets[i]++
			break
		}
	}
	r.histMu.Unlock()
}

// IncDownstreamCommand records a downstream command RBAC classification ("permit", "virtualize", or "deny").
func (r *Registry) IncDownstreamCommand(listener, role, action string) {
	if r == nil {
		return
	}
	r.mu.Lock()
	r.downstreamCmds[downstreamCmdKey{listener: listener, role: role, action: action}]++
	r.mu.Unlock()
}

// IncDownstreamDisconnect records a downstream client disconnection by listener and root-cause reason.
func (r *Registry) IncDownstreamDisconnect(listener, reason string) {
	if r == nil {
		return
	}
	r.mu.Lock()
	r.downstreamDisconnects[downstreamDisconnectKey{listener: listener, reason: reason}]++
	r.mu.Unlock()
}

// IncPushFrame records an asynchronous push frame received from the upstream radio.
func (r *Registry) IncPushFrame(opcode byte) {
	if r == nil {
		return
	}
	r.mu.Lock()
	r.pushFrames[opcode]++
	r.mu.Unlock()
}

// IncRFPacket records a decoded over-the-air LoRa RF packet from PUSH_CODE_LOG_RX_DATA (0x88).
func (r *Registry) IncRFPacket(routeType, payloadType string) {
	if r == nil {
		return
	}
	r.mu.Lock()
	r.rfPackets[rfPacketKey{routeType: routeType, payloadType: payloadType}]++
	r.mu.Unlock()
}

// SetKnownChannelHashes replaces the active set of known 1-byte channel hashes.
func (r *Registry) SetKnownChannelHashes(hashes []uint8) {
	if r == nil {
		return
	}
	var next [256]bool
	for _, h := range hashes {
		next[h] = true
	}
	r.mu.Lock()
	r.knownChannelHashes = next
	r.mu.Unlock()
}

// RecordRFChannelPacket records an observed over-the-air GRP_TXT/GRP_DATA packet's 1-byte channel hash.
func (r *Registry) RecordRFChannelPacket(channelHash uint8) {
	if r == nil {
		return
	}
	r.mu.Lock()
	r.seenChannelHashes[channelHash] = true
	if r.knownChannelHashes[channelHash] {
		r.rfChannelPacketsKnown++
	} else {
		r.rfChannelPacketsUnknown++
	}
	r.mu.Unlock()
}

// IncHarvestedMessage records a harvested offline message classified as "direct" or "channel".
func (r *Registry) IncHarvestedMessage(msgType string) {
	if r == nil {
		return
	}
	r.mu.Lock()
	switch msgType {
	case "direct":
		r.harvestedDirect++
	case "channel":
		r.harvestedChannel++
	}
	r.mu.Unlock()
}

// IncAdvertPathQuery records a CMD_GET_ADVERT_PATH (42) cache lookup hit or miss.
func (r *Registry) IncAdvertPathQuery(hit bool) {
	if r == nil {
		return
	}
	result := "miss"
	if hit {
		result = "hit"
	}
	r.mu.Lock()
	r.advertQueries[result]++
	r.mu.Unlock()
}

// RouteTypeName maps a LoRa RF header route_type nibble (0x00..0x03) to a low-cardinality Prometheus label.
func RouteTypeName(routeType byte) string {
	switch routeType {
	case 0x00:
		return "transport_flood"
	case 0x01:
		return "flood"
	case 0x02:
		return "direct"
	case 0x03:
		return "transport_direct"
	default:
		return fmt.Sprintf("unknown_0x%02x", routeType)
	}
}

// PayloadTypeName maps a LoRa RF header payload_type nibble (0x00..0x0F) to a low-cardinality Prometheus label.
func PayloadTypeName(payloadType byte) string {
	switch payloadType {
	case 0x00:
		return "req"
	case 0x01:
		return "response"
	case 0x02:
		return "txt_msg"
	case 0x03:
		return "ack"
	case 0x04:
		return "advert"
	case 0x05:
		return "grp_txt"
	case 0x06:
		return "grp_data"
	case 0x07:
		return "anon_req"
	case 0x08:
		return "path"
	case 0x09:
		return "trace"
	case 0x0A:
		return "multipart"
	case 0x0B:
		return "control"
	case 0x0F:
		return "raw_custom"
	default:
		return fmt.Sprintf("unknown_0x%02x", payloadType)
	}
}

func sanitizeLabelValue(v string) string {
	if !strings.ContainsAny(v, "\\\"\n") {
		return v
	}
	var b strings.Builder
	b.Grow(len(v) + 4)
	for i := 0; i < len(v); i++ {
		switch v[i] {
		case '\\':
			b.WriteString(`\\`)
		case '"':
			b.WriteString(`\"`)
		case '\n':
			b.WriteString(`\n`)
		default:
			b.WriteByte(v[i])
		}
	}
	return b.String()
}

// WritePrometheus renders all registered counters, histograms, and live snapshot gauges
// in Prometheus text exposition format (v0.0.4).
func (r *Registry) WritePrometheus(w io.Writer, snap Snapshot) error {
	var buf bytes.Buffer

	// 1. meshcore_upstream_connected
	upstreamVal := 0
	if snap.UpstreamConnected {
		upstreamVal = 1
	}
	buf.WriteString("# HELP meshcore_upstream_connected Whether the proxy is currently connected to the upstream physical radio (1 = connected, 0 = disconnected).\n")
	buf.WriteString("# TYPE meshcore_upstream_connected gauge\n")
	fmt.Fprintf(&buf, "meshcore_upstream_connected %d\n", upstreamVal)

	// 2. meshcore_upstream_reconnects_total
	buf.WriteString("# HELP meshcore_upstream_reconnects_total Total number of upstream radio reconnection attempts.\n")
	buf.WriteString("# TYPE meshcore_upstream_reconnects_total counter\n")
	fmt.Fprintf(&buf, "meshcore_upstream_reconnects_total %d\n", r.upstreamReconnects.Load())

	// 2b. meshcore_storage_errors_total
	buf.WriteString("# HELP meshcore_storage_errors_total Total number of disk persistence failures for harvested messages.\n")
	buf.WriteString("# TYPE meshcore_storage_errors_total counter\n")
	fmt.Fprintf(&buf, "meshcore_storage_errors_total %d\n", r.storageErrors.Load())

	// Copy map metrics under RLock to keep lock hold time minimal.
	r.mu.RLock()
	upCmds := make([]struct {
		k upstreamCmdKey
		v uint64
	}, 0, len(r.upstreamCmds))
	for k, v := range r.upstreamCmds {
		upCmds = append(upCmds, struct {
			k upstreamCmdKey
			v uint64
		}{k: k, v: v})
	}

	downCmds := make([]struct {
		k downstreamCmdKey
		v uint64
	}, 0, len(r.downstreamCmds))
	for k, v := range r.downstreamCmds {
		downCmds = append(downCmds, struct {
			k downstreamCmdKey
			v uint64
		}{k: k, v: v})
	}

	downDisconnects := make([]struct {
		k downstreamDisconnectKey
		v uint64
	}, 0, len(r.downstreamDisconnects))
	for k, v := range r.downstreamDisconnects {
		downDisconnects = append(downDisconnects, struct {
			k downstreamDisconnectKey
			v uint64
		}{k: k, v: v})
	}

	pushes := make([]struct {
		op byte
		v  uint64
	}, 0, len(r.pushFrames))
	for op, v := range r.pushFrames {
		pushes = append(pushes, struct {
			op byte
			v  uint64
		}{op: op, v: v})
	}

	rfs := make([]struct {
		k rfPacketKey
		v uint64
	}, 0, len(r.rfPackets))
	for k, v := range r.rfPackets {
		rfs = append(rfs, struct {
			k rfPacketKey
			v uint64
		}{k: k, v: v})
	}

	advQueries := make([]struct {
		res string
		v   uint64
	}, 0, len(r.advertQueries))
	for res, v := range r.advertQueries {
		advQueries = append(advQueries, struct {
			res string
			v   uint64
		}{res: res, v: v})
	}

	sessionMap := make(map[listenerKey]int, len(r.downstreamSessions)+len(snap.ListenerSessions))
	for k, v := range r.downstreamSessions {
		sessionMap[k] = v
	}
	cursorMap := make(map[string]CursorSnapshot, len(r.registeredCursors)+len(snap.Cursors))
	for group := range r.registeredCursors {
		cursorMap[group] = CursorSnapshot{Group: group}
	}

	rfChKnown := r.rfChannelPacketsKnown
	rfChUnknown := r.rfChannelPacketsUnknown
	harvDirect := r.harvestedDirect
	harvChannel := r.harvestedChannel
	var distinctKnown, distinctUnknown int
	for i := 0; i < 256; i++ {
		if r.seenChannelHashes[i] {
			if r.knownChannelHashes[i] {
				distinctKnown++
			} else {
				distinctUnknown++
			}
		}
	}
	r.mu.RUnlock()

	r.histMu.Lock()
	buckets := append([]uint64(nil), r.cmdDurBuckets...)
	durCount := r.cmdDurCount
	durSum := r.cmdDurSum
	r.histMu.Unlock()

	// 3. meshcore_upstream_commands_total
	sort.Slice(upCmds, func(i, j int) bool {
		if upCmds[i].k.opcode != upCmds[j].k.opcode {
			return upCmds[i].k.opcode < upCmds[j].k.opcode
		}
		return upCmds[i].k.status < upCmds[j].k.status
	})
	buf.WriteString("# HELP meshcore_upstream_commands_total Total upstream radio commands executed by decimal opcode and status.\n")
	buf.WriteString("# TYPE meshcore_upstream_commands_total counter\n")
	for _, item := range upCmds {
		fmt.Fprintf(&buf, "meshcore_upstream_commands_total{opcode=\"%d\",status=\"%s\"} %d\n",
			item.k.opcode, sanitizeLabelValue(item.k.status), item.v)
	}

	// 4. meshcore_upstream_command_duration_seconds
	buf.WriteString("# HELP meshcore_upstream_command_duration_seconds Duration of upstream radio commands in seconds.\n")
	buf.WriteString("# TYPE meshcore_upstream_command_duration_seconds histogram\n")
	var cum uint64
	for i, bound := range defaultDurationBuckets {
		cum += buckets[i]
		fmt.Fprintf(&buf, "meshcore_upstream_command_duration_seconds_bucket{le=\"%s\"} %d\n",
			strconv.FormatFloat(bound, 'g', -1, 64), cum)
	}
	fmt.Fprintf(&buf, "meshcore_upstream_command_duration_seconds_bucket{le=\"+Inf\"} %d\n", durCount)
	fmt.Fprintf(&buf, "meshcore_upstream_command_duration_seconds_sum %s\n", strconv.FormatFloat(durSum, 'g', -1, 64))
	fmt.Fprintf(&buf, "meshcore_upstream_command_duration_seconds_count %d\n", durCount)

	// 5. meshcore_downstream_active_sessions
	for _, ls := range snap.ListenerSessions {
		sessionMap[listenerKey{listener: ls.Listener, role: ls.Role}] = ls.Count
	}
	sessions := make([]ListenerSessionCount, 0, len(sessionMap))
	for k, cnt := range sessionMap {
		sessions = append(sessions, ListenerSessionCount{
			Listener: k.listener,
			Role:     k.role,
			Count:    cnt,
		})
	}
	sort.Slice(sessions, func(i, j int) bool {
		if sessions[i].Listener != sessions[j].Listener {
			return sessions[i].Listener < sessions[j].Listener
		}
		return sessions[i].Role < sessions[j].Role
	})
	buf.WriteString("# HELP meshcore_downstream_active_sessions Current number of active downstream client connections per listener.\n")
	buf.WriteString("# TYPE meshcore_downstream_active_sessions gauge\n")
	for _, ls := range sessions {
		fmt.Fprintf(&buf, "meshcore_downstream_active_sessions{listener=\"%s\",role=\"%s\"} %d\n",
			sanitizeLabelValue(ls.Listener), sanitizeLabelValue(ls.Role), ls.Count)
	}

	// 6. meshcore_downstream_commands_total
	sort.Slice(downCmds, func(i, j int) bool {
		if downCmds[i].k.listener != downCmds[j].k.listener {
			return downCmds[i].k.listener < downCmds[j].k.listener
		}
		if downCmds[i].k.role != downCmds[j].k.role {
			return downCmds[i].k.role < downCmds[j].k.role
		}
		return downCmds[i].k.action < downCmds[j].k.action
	})
	buf.WriteString("# HELP meshcore_downstream_commands_total Total downstream client commands processed by listener, role, and RBAC action.\n")
	buf.WriteString("# TYPE meshcore_downstream_commands_total counter\n")
	for _, item := range downCmds {
		fmt.Fprintf(&buf, "meshcore_downstream_commands_total{listener=\"%s\",role=\"%s\",action=\"%s\"} %d\n",
			sanitizeLabelValue(item.k.listener), sanitizeLabelValue(item.k.role), sanitizeLabelValue(item.k.action), item.v)
	}

	// 6b. meshcore_downstream_disconnects_total
	sort.Slice(downDisconnects, func(i, j int) bool {
		if downDisconnects[i].k.listener != downDisconnects[j].k.listener {
			return downDisconnects[i].k.listener < downDisconnects[j].k.listener
		}
		return downDisconnects[i].k.reason < downDisconnects[j].k.reason
	})
	buf.WriteString("# HELP meshcore_downstream_disconnects_total Total downstream client disconnections by listener and root-cause reason.\n")
	buf.WriteString("# TYPE meshcore_downstream_disconnects_total counter\n")
	for _, item := range downDisconnects {
		fmt.Fprintf(&buf, "meshcore_downstream_disconnects_total{listener=\"%s\",reason=\"%s\"} %d\n",
			sanitizeLabelValue(item.k.listener), sanitizeLabelValue(item.k.reason), item.v)
	}

	// 7. meshcore_push_frames_total
	sort.Slice(pushes, func(i, j int) bool {
		return pushes[i].op < pushes[j].op
	})
	buf.WriteString("# HELP meshcore_push_frames_total Total asynchronous push frames received from the upstream radio by hex opcode.\n")
	buf.WriteString("# TYPE meshcore_push_frames_total counter\n")
	for _, item := range pushes {
		fmt.Fprintf(&buf, "meshcore_push_frames_total{opcode=\"0x%02x\"} %d\n", item.op, item.v)
	}

	// 8. meshcore_rf_packets_total
	sort.Slice(rfs, func(i, j int) bool {
		if rfs[i].k.routeType != rfs[j].k.routeType {
			return rfs[i].k.routeType < rfs[j].k.routeType
		}
		return rfs[i].k.payloadType < rfs[j].k.payloadType
	})
	buf.WriteString("# HELP meshcore_rf_packets_total Total decoded over-the-air LoRa RF packets from PUSH_CODE_LOG_RX_DATA (0x88).\n")
	buf.WriteString("# TYPE meshcore_rf_packets_total counter\n")
	for _, item := range rfs {
		fmt.Fprintf(&buf, "meshcore_rf_packets_total{route_type=\"%s\",payload_type=\"%s\"} %d\n",
			sanitizeLabelValue(item.k.routeType), sanitizeLabelValue(item.k.payloadType), item.v)
	}

	// 8b. meshcore_rf_channel_packets_total
	buf.WriteString("# HELP meshcore_rf_channel_packets_total Total decoded over-the-air GRP_TXT and GRP_DATA packets classified by known vs unknown 1-byte channel hash.\n")
	buf.WriteString("# TYPE meshcore_rf_channel_packets_total counter\n")
	fmt.Fprintf(&buf, "meshcore_rf_channel_packets_total{status=\"known\"} %d\n", rfChKnown)
	fmt.Fprintf(&buf, "meshcore_rf_channel_packets_total{status=\"unknown\"} %d\n", rfChUnknown)

	// 8c. meshcore_rf_distinct_channel_hashes
	buf.WriteString("# HELP meshcore_rf_distinct_channel_hashes Distinct 1-byte channel hashes observed over the air since startup by known vs unknown status (subject to 256-bucket birthday collisions).\n")
	buf.WriteString("# TYPE meshcore_rf_distinct_channel_hashes gauge\n")
	fmt.Fprintf(&buf, "meshcore_rf_distinct_channel_hashes{status=\"known\"} %d\n", distinctKnown)
	fmt.Fprintf(&buf, "meshcore_rf_distinct_channel_hashes{status=\"unknown\"} %d\n", distinctUnknown)

	// 9. meshcore_ring_buffer_head_seq_id
	buf.WriteString("# HELP meshcore_ring_buffer_head_seq_id Latest sequence ID assigned in the virtual message ring buffer.\n")
	buf.WriteString("# TYPE meshcore_ring_buffer_head_seq_id gauge\n")
	fmt.Fprintf(&buf, "meshcore_ring_buffer_head_seq_id %d\n", snap.RingBufferHead)

	// 10. meshcore_ring_buffer_oldest_seq_id
	buf.WriteString("# HELP meshcore_ring_buffer_oldest_seq_id Oldest retained sequence ID in the virtual message ring buffer.\n")
	buf.WriteString("# TYPE meshcore_ring_buffer_oldest_seq_id gauge\n")
	fmt.Fprintf(&buf, "meshcore_ring_buffer_oldest_seq_id %d\n", snap.RingBufferOldest)

	// 11. meshcore_ring_buffer_size
	buf.WriteString("# HELP meshcore_ring_buffer_size Current number of message entries retained in the virtual ring buffer.\n")
	buf.WriteString("# TYPE meshcore_ring_buffer_size gauge\n")
	fmt.Fprintf(&buf, "meshcore_ring_buffer_size %d\n", snap.RingBufferSize)

	// 12 & 13. meshcore_cursor_seq_id and meshcore_cursor_unread_messages
	for _, c := range snap.Cursors {
		cursorMap[c.Group] = c
	}
	cursors := make([]CursorSnapshot, 0, len(cursorMap))
	for _, c := range cursorMap {
		cursors = append(cursors, c)
	}
	sort.Slice(cursors, func(i, j int) bool {
		return cursors[i].Group < cursors[j].Group
	})
	buf.WriteString("# HELP meshcore_cursor_seq_id Current persisted sequence ID bookmark per cursor group.\n")
	buf.WriteString("# TYPE meshcore_cursor_seq_id gauge\n")
	for _, c := range cursors {
		fmt.Fprintf(&buf, "meshcore_cursor_seq_id{cursor_group=\"%s\"} %d\n",
			sanitizeLabelValue(c.Group), c.SeqID)
	}

	buf.WriteString("# HELP meshcore_cursor_unread_messages Number of unread messages remaining for each cursor group.\n")
	buf.WriteString("# TYPE meshcore_cursor_unread_messages gauge\n")
	for _, c := range cursors {
		fmt.Fprintf(&buf, "meshcore_cursor_unread_messages{cursor_group=\"%s\"} %d\n",
			sanitizeLabelValue(c.Group), c.Unread)
	}

	// 14. meshcore_path_store_contacts
	buf.WriteString("# HELP meshcore_path_store_contacts Number of contact advert paths currently cached in paths.json.\n")
	buf.WriteString("# TYPE meshcore_path_store_contacts gauge\n")
	fmt.Fprintf(&buf, "meshcore_path_store_contacts %d\n", snap.CachedPaths)

	// 15. meshcore_advert_path_queries_total
	sort.Slice(advQueries, func(i, j int) bool {
		return advQueries[i].res < advQueries[j].res
	})
	buf.WriteString("# HELP meshcore_advert_path_queries_total Total virtualized CMD_GET_ADVERT_PATH (42) lookups by cache result.\n")
	buf.WriteString("# TYPE meshcore_advert_path_queries_total counter\n")
	for _, item := range advQueries {
		fmt.Fprintf(&buf, "meshcore_advert_path_queries_total{result=\"%s\"} %d\n",
			sanitizeLabelValue(item.res), item.v)
	}

	// 16. meshcore_harvested_messages_total
	buf.WriteString("# HELP meshcore_harvested_messages_total Total offline messages harvested from the upstream radio queue by message type.\n")
	buf.WriteString("# TYPE meshcore_harvested_messages_total counter\n")
	fmt.Fprintf(&buf, "meshcore_harvested_messages_total{type=\"channel\"} %d\n", harvChannel)
	fmt.Fprintf(&buf, "meshcore_harvested_messages_total{type=\"direct\"} %d\n", harvDirect)

	// 17. meshcore_outbound_echoes_total
	buf.WriteString("# HELP meshcore_outbound_echoes_total Total synthesized outbound message echoes committed to the ring buffer by kind.\n")
	buf.WriteString("# TYPE meshcore_outbound_echoes_total counter\n")
	fmt.Fprintf(&buf, "meshcore_outbound_echoes_total{kind=\"channel\"} %d\n", r.outboundEchoesCh.Load())
	fmt.Fprintf(&buf, "meshcore_outbound_echoes_total{kind=\"dm\"} %d\n", r.outboundEchoesDM.Load())

	// 18. meshcore_send_acks_total
	buf.WriteString("# HELP meshcore_send_acks_total Total PUSH_CODE_SEND_CONFIRMED (0x82) delivery ACKs processed by routing outcome.\n")
	buf.WriteString("# TYPE meshcore_send_acks_total counter\n")
	fmt.Fprintf(&buf, "meshcore_send_acks_total{outcome=\"routed\"} %d\n", r.sendAcksRouted.Load())
	fmt.Fprintf(&buf, "meshcore_send_acks_total{outcome=\"orphaned\"} %d\n", r.sendAcksOrphaned.Load())

	// 19. meshcore_channel_cache_hits_total
	buf.WriteString("# HELP meshcore_channel_cache_hits_total Total CMD_GET_CHANNEL (31) requests served from the upstream channel cache.\n")
	buf.WriteString("# TYPE meshcore_channel_cache_hits_total counter\n")
	fmt.Fprintf(&buf, "meshcore_channel_cache_hits_total %d\n", r.channelCacheHits.Load())

	// 20. meshcore_messages_deduplicated_total
	buf.WriteString("# HELP meshcore_messages_deduplicated_total Total duplicate received messages suppressed by the Harvester dedup window.\n")
	buf.WriteString("# TYPE meshcore_messages_deduplicated_total counter\n")
	fmt.Fprintf(&buf, "meshcore_messages_deduplicated_total %d\n", r.messagesDeduplicated.Load())

	_, err := w.Write(buf.Bytes())
	return err
}
