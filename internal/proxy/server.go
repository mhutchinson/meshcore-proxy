package proxy

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mhutchinson/meshcore-proxy/internal/buffer"
	"github.com/mhutchinson/meshcore-proxy/internal/framing"
	"github.com/mhutchinson/meshcore-proxy/internal/metrics"
	"github.com/mhutchinson/meshcore-proxy/internal/pathspool"
	"github.com/mhutchinson/meshcore-proxy/internal/upstream"
)

const defaultClientWriteTimeout = 5 * time.Second

// maxConcurrentAdvertHarvests bounds background CMD_GET_ADVERT_PATH queries triggered by advert pushes.
const maxConcurrentAdvertHarvests = 4

// maxPendingACKs caps the in-memory ACK CRC -> session routing table.
const maxPendingACKs = 512

type ackRouteEntry struct {
	sessionID uint64
	expiresAt time.Time
}

// ServerOption configures optional Server parameters.
type ServerOption func(*Server)

// WithWriteTimeout sets the per-frame socket write deadline for downstream clients.
func WithWriteTimeout(d time.Duration) ServerOption {
	return func(s *Server) {
		if d > 0 {
			s.writeTimeout = d
		}
	}
}

// WithPathStore overrides the persistent advert path cache used for CMD_GET_ADVERT_PATH virtualization.
func WithPathStore(ps *pathspool.PathStore) ServerOption {
	return func(s *Server) {
		s.pathStore = ps
	}
}

// WithRXCorrelator overrides the RXCorrelator used to stage incoming 0x88 frames.
func WithRXCorrelator(corr *pathspool.RXCorrelator) ServerOption {
	return func(s *Server) {
		s.correlator = corr
	}
}

// WithMetrics attaches a Prometheus metrics Registry to record downstream commands, pushes, RF packets, and path lookups.
func WithMetrics(m *metrics.Registry) ServerOption {
	return func(s *Server) {
		s.metrics = m
	}
}

// Server coordinates the multi-port ingress listeners, enforces RBAC opcode filters,
// virtualizes local handshakes and cursor sync, and routes upstream radio transactions.
type Server struct {
	cfg          *Config
	upstream     *upstream.Client
	buffer       *buffer.RingBuffer
	harvester    *buffer.Harvester
	pathStore    *pathspool.PathStore
	correlator   *pathspool.RXCorrelator
	metrics      *metrics.Registry
	writeTimeout           time.Duration
	advertSem              chan struct{}
	hasChannelEchoListener bool
	hasDMEchoListener      bool

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu        sync.Mutex
	closed    bool
	listeners map[string]net.Listener

	sessionsMu sync.Mutex
	sessions   map[uint64]*Session
	nextSessID atomic.Uint64

	ackMu       sync.Mutex
	pendingACKs map[uint32]ackRouteEntry
}

// NewServer creates and initializes a multi-port proxy Server.
func NewServer(cfg *Config, u *upstream.Client, b *buffer.RingBuffer, h *buffer.Harvester, opts ...ServerOption) (*Server, error) {
	cfg.ApplyDefaults()

	ctx, cancel := context.WithCancel(context.Background())
	s := &Server{
		cfg:          cfg,
		upstream:     u,
		buffer:       b,
		harvester:    h,
		writeTimeout: defaultClientWriteTimeout,
		advertSem:    make(chan struct{}, maxConcurrentAdvertHarvests),
		ctx:          ctx,
		cancel:       cancel,
		listeners:    make(map[string]net.Listener),
		sessions:     make(map[uint64]*Session),
		pendingACKs:  make(map[uint32]ackRouteEntry),
	}

	for _, opt := range opts {
		opt(s)
	}

	if s.correlator == nil && h != nil {
		s.correlator = h.Correlator()
	}

	if s.pathStore == nil {
		var dir string
		if b != nil && b.Dir() != "" {
			dir = b.Dir()
		} else if cfg.Storage.Dir != "" {
			dir = cfg.Storage.Dir
		}
		ps, err := pathspool.NewPathStore(dir, pathspool.DefaultMaxPaths)
		if err != nil {
			cancel()
			return nil, fmt.Errorf("initializing path store: %w", err)
		}
		s.pathStore = ps
	}

	for _, lCfg := range cfg.Listeners {
		switch lCfg.EffectiveEchoOutbound() {
		case EchoOutboundChannels:
			s.hasChannelEchoListener = true
		case EchoOutboundAll:
			s.hasChannelEchoListener = true
			s.hasDMEchoListener = true
		}
	}

	for _, lCfg := range cfg.Listeners {
		ln, err := net.Listen("tcp", lCfg.Bind)
		if err != nil {
			_ = s.Close()
			return nil, fmt.Errorf("binding listener %q on %s: %w", lCfg.Name, lCfg.Bind, err)
		}
		s.listeners[lCfg.Name] = ln
		if s.metrics != nil {
			s.metrics.RegisterListener(lCfg.Name, lCfg.Role)
			s.metrics.RegisterCursor(lCfg.CursorGroup)
		}
		s.wg.Add(1)
		go s.listenLoop(ln, lCfg)
	}

	return s, nil
}

// New is an alias for NewServer.
func New(cfg *Config, u *upstream.Client, b *buffer.RingBuffer, h *buffer.Harvester, opts ...ServerOption) (*Server, error) {
	return NewServer(cfg, u, b, h, opts...)
}

func (s *Server) listenLoop(ln net.Listener, cfg ListenerConfig) {
	defer s.wg.Done()

	for {
		conn, err := ln.Accept()
		if err != nil {
			select {
			case <-s.ctx.Done():
				return
			default:
				s.mu.Lock()
				closed := s.closed
				s.mu.Unlock()
				if closed {
					return
				}
				continue
			}
		}

		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			_ = conn.Close()
			return
		}
		s.wg.Add(1)
		s.mu.Unlock()

		sessID := s.nextSessID.Add(1)
		sessCtx, sessCancel := context.WithCancel(s.ctx)
		sess := newSession(sessID, s, conn, cfg, sessCtx, sessCancel)

		slog.Info("downstream client connected",
			"listener", cfg.Name,
			"role", cfg.Role,
			"cursor_group", cfg.CursorGroup,
			"remote_addr", conn.RemoteAddr().String(),
		)

		s.addSession(sess)
		go func() {
			defer s.wg.Done()
			sess.serve()
		}()
	}
}

func (s *Server) addSession(sess *Session) {
	s.sessionsMu.Lock()
	defer s.sessionsMu.Unlock()
	s.sessions[sess.id] = sess
}

func (s *Server) removeSession(id uint64) {
	s.sessionsMu.Lock()
	defer s.sessionsMu.Unlock()
	delete(s.sessions, id)
}

// Harvester returns the associated Autonomous Queue Harvester.
func (s *Server) Harvester() *buffer.Harvester {
	return s.harvester
}

// PathStore returns the associated persistent advert path store.
func (s *Server) PathStore() *pathspool.PathStore {
	return s.pathStore
}

// ActiveSessions returns the number of active downstream client sessions.
func (s *Server) ActiveSessions() int {
	s.sessionsMu.Lock()
	defer s.sessionsMu.Unlock()
	return len(s.sessions)
}

// Snapshot collects a consistent point-in-time view of upstream connectivity, ring buffer state,
// cursor lag, cached advert paths, and per-listener active downstream sessions.
func (s *Server) Snapshot() metrics.Snapshot {
	var snap metrics.Snapshot
	if s.upstream != nil {
		snap.UpstreamConnected = s.upstream.Connected()
	}

	listenerCounts := make(map[string]int, len(s.cfg.Listeners))
	listenerRoles := make(map[string]string, len(s.cfg.Listeners))
	extraGroups := make([]string, 0, len(s.cfg.Listeners))
	for _, l := range s.cfg.Listeners {
		listenerCounts[l.Name] = 0
		listenerRoles[l.Name] = l.Role
		if l.CursorGroup != "" {
			extraGroups = append(extraGroups, l.CursorGroup)
		}
	}

	s.sessionsMu.Lock()
	for _, sess := range s.sessions {
		listenerCounts[sess.listenerName]++
		if _, ok := listenerRoles[sess.listenerName]; !ok {
			listenerRoles[sess.listenerName] = sess.role
		}
	}
	s.sessionsMu.Unlock()

	snap.ListenerSessions = make([]metrics.ListenerSessionCount, 0, len(listenerCounts))
	for name, cnt := range listenerCounts {
		snap.ListenerSessions = append(snap.ListenerSessions, metrics.ListenerSessionCount{
			Listener: name,
			Role:     listenerRoles[name],
			Count:    cnt,
		})
	}

	if s.buffer != nil {
		snap.RingBufferHead = s.buffer.HeadSeqID()
		snap.RingBufferOldest = s.buffer.OldestSeqID()
		snap.RingBufferSize = s.buffer.MessageCount()
		cursorStats := s.buffer.CursorStats(extraGroups...)
		snap.Cursors = make([]metrics.CursorSnapshot, 0, len(cursorStats))
		for _, cs := range cursorStats {
			snap.Cursors = append(snap.Cursors, metrics.CursorSnapshot{
				Group:  cs.Group,
				SeqID:  cs.SeqID,
				Unread: cs.Unread,
			})
		}
	}

	if s.pathStore != nil {
		snap.CachedPaths = s.pathStore.Count()
	}

	return snap
}

// ListenerAddr returns the bound network address for listener name (useful for ephemeral ports).
func (s *Server) ListenerAddr(name string) net.Addr {
	s.mu.Lock()
	defer s.mu.Unlock()
	if ln, ok := s.listeners[name]; ok {
		return ln.Addr()
	}
	return nil
}

// HandleUpstreamPush processes incoming push frames from the upstream radio link.
// Swallows PUSH_CODE_MSG_WAITING (0x83) to trigger the harvester silently;
// stages message RX logs and updates advert path cache from 0x88 / 0x80 / 0x81 / 0x8A;
// fans out all push opcodes (except 0x83) immediately to all connected clients.
func (s *Server) HandleUpstreamPush(payload []byte) {
	if len(payload) == 0 {
		return
	}

	opcode := payload[0]
	if framing.IsPush(opcode) && s.metrics != nil {
		s.metrics.IncPushFrame(opcode)
	}
	if opcode == framing.PUSH_CODE_MSG_WAITING {
		if s.harvester != nil {
			s.harvester.Trigger()
		}
		return
	}
	if opcode == framing.PUSH_CODE_SEND_CONFIRMED {
		s.routeSendConfirmed(payload)
		return
	}

	switch opcode {
	case framing.PUSH_CODE_LOG_RX_DATA:
		if pkt, err := pathspool.ParseLogRxData(payload); err == nil {
			routeName := metrics.RouteTypeName(pkt.RouteType)
			payloadName := metrics.PayloadTypeName(pkt.PayloadType)
			if s.metrics != nil {
				s.metrics.IncRFPacket(routeName, payloadName)
				if pkt.HasChannelHash {
					s.metrics.RecordRFChannelPacket(pkt.ChannelHash)
				}
			}
			slog.Debug("decoded RF packet",
				"route_type", routeName,
				"payload_type", payloadName,
				"snr", pkt.SNR,
				"rssi", pkt.RSSI,
				"hops", pkt.HashCount,
			)
			if pkt.PayloadType == framing.PAYLOAD_TYPE_ADVERT && len(pkt.AdvertPubKey) >= 7 && s.pathStore != nil {
				if err := s.pathStore.Upsert(pkt.AdvertPubKey, uint32(time.Now().Unix()), pkt.PathLen, pkt.Path, pkt.SNR, pkt.RSSI); err == nil {
					slog.Debug("learned advert path",
						"pub_key_prefix", hex.EncodeToString(pkt.AdvertPubKey[:7]),
						"name", pkt.AdvertName,
						"hops", pkt.HashCount,
						"snr", pkt.SNR,
						"rssi", pkt.RSSI,
					)
				}
			}
			if s.correlator != nil {
				s.correlator.StageRXLog(payload)
			}
		}

	case framing.PUSH_CODE_ADVERT, framing.PUSH_CODE_PATH_UPDATED, framing.PUSH_CODE_NEW_ADVERT:
		if len(payload) >= 33 && s.pathStore != nil && s.upstream != nil {
			s.spawnAdvertPathHarvest(bytes.Clone(payload[1:33]))
		}
	}

	if framing.IsPush(opcode) {
		s.broadcastPush(payload)
	}
}

func (s *Server) spawnAdvertPathHarvest(pubKey []byte) {
	// Drop the trigger when the harvest budget is exhausted: the path is learned from the next
	// advert or the 0x88 decoder, and an advert storm must not flood the upstream command queue.
	select {
	case s.advertSem <- struct{}{}:
	default:
		return
	}

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		<-s.advertSem
		return
	}
	s.wg.Add(1)
	s.mu.Unlock()

	go func() {
		defer s.wg.Done()
		defer func() { <-s.advertSem }()
		cmd := make([]byte, 2+len(pubKey))
		cmd[0] = framing.CMD_GET_ADVERT_PATH
		cmd[1] = 0x00
		copy(cmd[2:], pubKey)

		resp, err := s.upstream.Execute(s.ctx, cmd)
		if err == nil && len(resp) >= 6 && resp[0] == framing.RESP_CODE_ADVERT_PATH {
			_ = s.pathStore.UpsertFromResponse(pubKey, resp)
		}
	}()
}

func (s *Server) broadcastPush(payload []byte) {
	s.sessionsMu.Lock()
	sessions := make([]*Session, 0, len(s.sessions))
	for _, sess := range s.sessions {
		sessions = append(sessions, sess)
	}
	s.sessionsMu.Unlock()

	for _, sess := range sessions {
		sess.EnqueuePush(payload)
	}
}

func (s *Server) registerAckRoute(ackCRC uint32, sessionID uint64, ttl time.Duration) {
	now := time.Now()
	s.ackMu.Lock()
	defer s.ackMu.Unlock()
	if s.pendingACKs == nil {
		s.pendingACKs = make(map[uint32]ackRouteEntry)
	}
	for k, e := range s.pendingACKs {
		if !now.Before(e.expiresAt) {
			delete(s.pendingACKs, k)
		}
	}
	if _, exists := s.pendingACKs[ackCRC]; !exists && len(s.pendingACKs) >= maxPendingACKs {
		var oldestKey uint32
		var oldestExp time.Time
		first := true
		for k, e := range s.pendingACKs {
			if first || e.expiresAt.Before(oldestExp) {
				oldestKey = k
				oldestExp = e.expiresAt
				first = false
			}
		}
		if !first {
			delete(s.pendingACKs, oldestKey)
		}
	}
	s.pendingACKs[ackCRC] = ackRouteEntry{
		sessionID: sessionID,
		expiresAt: now.Add(ttl),
	}
}

func (s *Server) lookupAndConsumeAckRoute(ackCRC uint32) (uint64, bool) {
	now := time.Now()
	s.ackMu.Lock()
	defer s.ackMu.Unlock()
	if s.pendingACKs == nil {
		return 0, false
	}
	for k, e := range s.pendingACKs {
		if !now.Before(e.expiresAt) {
			delete(s.pendingACKs, k)
		}
	}
	entry, ok := s.pendingACKs[ackCRC]
	if !ok {
		return 0, false
	}
	delete(s.pendingACKs, ackCRC)
	return entry.sessionID, true
}

func (s *Server) routeSendConfirmed(payload []byte) {
	if len(payload) < 5 {
		if s.metrics != nil {
			s.metrics.IncSendAck("orphaned")
		}
		return
	}
	ackCRC := binary.LittleEndian.Uint32(payload[1:5])
	sessID, ok := s.lookupAndConsumeAckRoute(ackCRC)
	if !ok {
		if s.metrics != nil {
			s.metrics.IncSendAck("orphaned")
		}
		return
	}

	s.sessionsMu.Lock()
	sess := s.sessions[sessID]
	s.sessionsMu.Unlock()
	if sess == nil {
		if s.metrics != nil {
			s.metrics.IncSendAck("orphaned")
		}
		return
	}

	sess.EnqueuePush(payload)
	if s.metrics != nil {
		s.metrics.IncSendAck("routed")
	}
}

// NotifyClientsWithUnread synthesizes PUSH_CODE_MSG_WAITING (0x83) notifications
// strictly to clients whose assigned cursor group contains unread messages.
func (s *Server) NotifyClientsWithUnread() {
	if s.buffer == nil {
		return
	}

	s.sessionsMu.Lock()
	sessions := make([]*Session, 0, len(s.sessions))
	for _, sess := range s.sessions {
		sessions = append(sessions, sess)
	}
	s.sessionsMu.Unlock()

	for _, sess := range sessions {
		if s.buffer.HasUnreadFiltered(sess.cursorGroup, sess.entryFilter) {
			sess.EnqueuePush([]byte{framing.PUSH_CODE_MSG_WAITING})
		}
	}
}

// Close gracefully terminates all ingress listeners and client sessions.
func (s *Server) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	s.cancel()

	for _, ln := range s.listeners {
		_ = ln.Close()
	}
	s.mu.Unlock()

	s.sessionsMu.Lock()
	for _, sess := range s.sessions {
		sess.setDisconnectReason(disconnectReasonShutdown, nil)
		sess.stop()
	}
	s.sessions = make(map[uint64]*Session)
	s.sessionsMu.Unlock()

	s.wg.Wait()
	if s.pathStore != nil {
		_ = s.pathStore.Flush()
	}
	return nil
}
