package proxy

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"log/slog"
	"net"
	"sync"
	"time"

	"github.com/mhutchinson/meshcore-proxy/internal/buffer"
	"github.com/mhutchinson/meshcore-proxy/internal/framing"
	"github.com/mhutchinson/meshcore-proxy/internal/pathspool"
)

const (
	disconnectReasonEOF               = "eof"
	disconnectReasonReadError         = "read_error"
	disconnectReasonWriteTimeout      = "write_timeout"
	disconnectReasonWriteError        = "write_error"
	disconnectReasonPushQueueOverflow = "push_queue_overflow"
	disconnectReasonShutdown          = "shutdown"
)

// Session represents an active downstream client TCP connection.
type Session struct {
	id                    uint64
	server                *Server
	conn                  net.Conn
	listenerName          string
	role                  string
	cursorGroup           string
	allowPrivateKeyExport bool
	allowFactoryReset     bool
	replayRXLogOnSync     bool
	connectedAtSeqID      uint64
	writeTimeout          time.Duration

	writeMu sync.Mutex
	pushCh  chan []byte
	pushWg  sync.WaitGroup

	reasonMu         sync.Mutex
	disconnectSet    bool
	disconnectReason string
	disconnectErr    error

	ctx    context.Context
	cancel context.CancelFunc
}

func newSession(id uint64, s *Server, conn net.Conn, cfg ListenerConfig, ctx context.Context, cancel context.CancelFunc) *Session {
	var connectedAt uint64
	if s.buffer != nil {
		connectedAt = s.buffer.HeadSeqID()
	}
	wt := s.writeTimeout
	if wt <= 0 {
		wt = defaultClientWriteTimeout
	}

	return &Session{
		id:                    id,
		server:                s,
		conn:                  conn,
		listenerName:          cfg.Name,
		role:                  cfg.Role,
		cursorGroup:           cfg.CursorGroup,
		allowPrivateKeyExport: cfg.AllowPrivateKeyExport,
		allowFactoryReset:     cfg.AllowFactoryReset,
		replayRXLogOnSync:     cfg.ShouldReplayRXLogOnSync(),
		connectedAtSeqID:      connectedAt,
		writeTimeout:          wt,
		pushCh:                make(chan []byte, 64),
		ctx:                   ctx,
		cancel:                cancel,
	}
}

// EnqueuePush queues an asynchronous push frame for non-blocking delivery by the session's push writer.
// If the client's 64-frame outbound push buffer overflows due to a stalled socket, the stalled session is evicted.
func (s *Session) EnqueuePush(payload []byte) {
	select {
	case <-s.ctx.Done():
		return
	case s.pushCh <- bytes.Clone(payload):
	default:
		s.setDisconnectReason(disconnectReasonPushQueueOverflow, nil)
		s.stop()
	}
}

func (s *Session) setDisconnectReason(reason string, err error) {
	s.reasonMu.Lock()
	defer s.reasonMu.Unlock()
	if s.disconnectSet {
		return
	}
	s.disconnectSet = true
	s.disconnectReason = reason
	s.disconnectErr = err
}

func (s *Session) getDisconnectReason() (string, error) {
	s.reasonMu.Lock()
	defer s.reasonMu.Unlock()
	if !s.disconnectSet {
		return disconnectReasonShutdown, nil
	}
	return s.disconnectReason, s.disconnectErr
}

// WriteFrame transmits a radio response or push frame to the client under writeMu with write deadline enforcement.
func (s *Session) WriteFrame(payload []byte) error {
	return s.WriteFrames(payload)
}

// WriteFrames transmits one or more frames atomically under a single writeMu acquisition with write deadline enforcement.
func (s *Session) WriteFrames(frames ...[]byte) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	select {
	case <-s.ctx.Done():
		return s.ctx.Err()
	default:
	}

	timeout := s.writeTimeout
	if timeout <= 0 {
		timeout = defaultClientWriteTimeout
	}

	for _, payload := range frames {
		if len(payload) == 0 {
			continue
		}
		_ = s.conn.SetWriteDeadline(time.Now().Add(timeout))
		if err := framing.WriteRadioFrame(s.conn, payload); err != nil {
			var netErr net.Error
			switch {
			case errors.As(err, &netErr) && netErr.Timeout():
				s.setDisconnectReason(disconnectReasonWriteTimeout, err)
			case s.ctx.Err() != nil:
				s.setDisconnectReason(disconnectReasonShutdown, nil)
			default:
				s.setDisconnectReason(disconnectReasonWriteError, err)
			}
			s.cancel()
			_ = s.conn.Close()
			return err
		}
	}
	return nil
}

func (s *Session) stop() {
	s.cancel()
	_ = s.conn.Close()
}

func (s *Session) pushLoop(sessionDone <-chan struct{}) {
	defer s.pushWg.Done()
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-sessionDone:
			return
		case payload := <-s.pushCh:
			if err := s.WriteFrame(payload); err != nil {
				return
			}
		}
	}
}

func (s *Session) serve() {
	sessionDone := make(chan struct{})
	go func() {
		select {
		case <-s.ctx.Done():
			s.setDisconnectReason(disconnectReasonShutdown, nil)
			_ = s.conn.Close()
		case <-sessionDone:
		}
	}()

	s.pushWg.Add(1)
	go s.pushLoop(sessionDone)

	defer func() {
		s.stop()
		close(sessionDone)
		s.pushWg.Wait()
		reason, err := s.getDisconnectReason()
		if s.server.metrics != nil {
			s.server.metrics.IncDownstreamDisconnect(s.listenerName, reason)
		}
		attrs := []any{
			"listener", s.listenerName,
			"role", s.role,
			"cursor_group", s.cursorGroup,
			"remote_addr", s.conn.RemoteAddr().String(),
			"reason", reason,
		}
		if err != nil {
			attrs = append(attrs, "error", err)
		}
		slog.Info("downstream client disconnected", attrs...)
		s.server.removeSession(s.id)
	}()

	for {
		cmd, err := framing.ReadClientFrame(s.conn)
		if err != nil {
			switch {
			case errors.Is(err, io.EOF):
				s.setDisconnectReason(disconnectReasonEOF, nil)
			case s.ctx.Err() != nil:
				s.setDisconnectReason(disconnectReasonShutdown, nil)
			default:
				s.setDisconnectReason(disconnectReasonReadError, err)
			}
			return
		}
		if len(cmd) == 0 {
			continue
		}
		s.handleCommand(cmd)
	}
}

func (s *Session) handleCommand(cmd []byte) {
	opcode := cmd[0]
	action := EvaluateOpcode(s.role, opcode, s.allowPrivateKeyExport, s.allowFactoryReset)

	switch action {
	case ActionDenied:
		if s.server.metrics != nil {
			s.server.metrics.IncDownstreamCommand(s.listenerName, s.role, "deny")
		}
		slog.Warn("rbac command denied",
			"listener", s.listenerName,
			"role", s.role,
			"opcode", opcode,
			"remote_addr", s.conn.RemoteAddr().String(),
		)
		_ = s.WriteFrame([]byte{framing.RESP_CODE_DISABLED})

	case ActionVirtualized:
		if s.server.metrics != nil {
			s.server.metrics.IncDownstreamCommand(s.listenerName, s.role, "virtualize")
		}
		s.handleVirtualized(opcode, cmd)

	case ActionPermitted:
		if s.server.metrics != nil {
			s.server.metrics.IncDownstreamCommand(s.listenerName, s.role, "permit")
		}
		s.handlePermitted(opcode, cmd)
	}
}

func (s *Session) handleVirtualized(opcode byte, cmd []byte) {
	switch opcode {
	case framing.CMD_DEVICE_QUERY:
		devInfo, err := s.server.upstream.CachedDeviceInfo(s.ctx)
		if err != nil || len(devInfo) == 0 {
			_ = s.WriteFrame([]byte{framing.RESP_CODE_ERR})
			return
		}
		_ = s.WriteFrame(devInfo)

	case framing.CMD_APP_START:
		selfInfo, err := s.server.upstream.CachedSelfInfo(s.ctx)
		if err != nil || len(selfInfo) == 0 {
			_ = s.WriteFrame([]byte{framing.RESP_CODE_ERR})
			return
		}
		if err := s.WriteFrame(selfInfo); err != nil {
			return
		}

		// Post-Handshake Sync Push (1.5.5)
		if selfInfo[0] == framing.RESP_CODE_SELF_INFO && s.server.buffer != nil && s.server.buffer.HasUnread(s.cursorGroup) {
			_ = s.WriteFrame([]byte{framing.PUSH_CODE_MSG_WAITING})
		}

	case framing.CMD_SYNC_NEXT_MESSAGE:
		if s.server.buffer == nil {
			_ = s.WriteFrame([]byte{framing.RESP_CODE_NO_MORE_MESSAGES})
			return
		}
		_ = s.server.buffer.SyncNextEntry(s.cursorGroup, func(entry buffer.MessageEntry) error {
			if s.replayRXLogOnSync && len(entry.RXLogPayload) > 0 && entry.SeqID > 0 && entry.SeqID <= s.connectedAtSeqID {
				return s.WriteFrames(entry.RXLogPayload, entry.Payload)
			}
			return s.WriteFrame(entry.Payload)
		})

	case framing.CMD_GET_ADVERT_PATH:
		if len(cmd) < 9 {
			_ = s.WriteFrame([]byte{framing.RESP_CODE_ERR, framing.ERR_CODE_ILLEGAL_ARG})
			return
		}
		pubKeyQuery := cmd[2:]
		if s.server.pathStore != nil {
			if rec, ok := s.server.pathStore.Lookup(pubKeyQuery); ok {
				if resp, err := pathspool.EncodeAdvertPathResponse(rec); err == nil {
					if s.server.metrics != nil {
						s.server.metrics.IncAdvertPathQuery(true)
					}
					_ = s.WriteFrame(resp)
					return
				}
			}
		}
		if s.server.metrics != nil {
			s.server.metrics.IncAdvertPathQuery(false)
		}
		if len(cmd) < 34 {
			_ = s.WriteFrame([]byte{framing.RESP_CODE_ERR, framing.ERR_CODE_NOT_FOUND})
			return
		}
		if s.server.upstream == nil {
			_ = s.WriteFrame([]byte{framing.RESP_CODE_ERR})
			return
		}
		resp, err := s.server.upstream.Execute(s.ctx, cmd)
		if err != nil || len(resp) == 0 {
			_ = s.WriteFrame([]byte{framing.RESP_CODE_ERR})
			return
		}
		if resp[0] == framing.RESP_CODE_ADVERT_PATH && len(resp) >= 6 && s.server.pathStore != nil {
			pathLen := resp[5]
			hashSize := int((pathLen >> 6) + 1)
			hashCount := int(pathLen & 63)
			pathByteLen := hashSize * hashCount
			if hashSize <= 3 && 6+pathByteLen <= len(resp) {
				ts := binary.LittleEndian.Uint32(resp[1:5])
				_ = s.server.pathStore.Upsert(pubKeyQuery, ts, pathLen, resp[6:6+pathByteLen], 0, 0)
			}
		}
		_ = s.WriteFrame(resp)
	}
}

func (s *Session) handlePermitted(opcode byte, cmd []byte) {
	if s.server.upstream == nil {
		_ = s.WriteFrame([]byte{framing.RESP_CODE_ERR})
		return
	}

	if opcode == framing.CMD_GET_CONTACTS {
		_ = s.server.upstream.ExecuteStream(s.ctx, cmd, func(frame []byte) error {
			return s.WriteFrame(frame)
		})
		return
	}

	resp, err := s.server.upstream.Execute(s.ctx, cmd)
	if err != nil || len(resp) == 0 {
		_ = s.WriteFrame([]byte{framing.RESP_CODE_ERR})
		return
	}
	_ = s.WriteFrame(resp)
}
