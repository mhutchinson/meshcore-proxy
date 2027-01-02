package upstream

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/mhutchinson/meshcore-proxy/internal/framing"
	"github.com/mhutchinson/meshcore-proxy/internal/metrics"
)

// UpstreamSubmitter defines the single-flight command execution interface required by Harvester.
type UpstreamSubmitter interface {
	Execute(ctx context.Context, cmd []byte) ([]byte, error)
}

// Client manages the persistent upstream transport to the physical MeshCore companion radio,
// serializes downstream commands through a non-reentrant FIFO lock, caches protocol V3
// handshake state, and coordinates multi-frame streaming responses with drain-on-disconnect.
type Client struct {
	address          string
	reconnectDelay   time.Duration
	commandTimeout   time.Duration
	readinessTimeout time.Duration
	onPush           func(payload []byte)
	onConnected      func()
	metrics          *metrics.Registry

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	pushCh chan []byte

	mu               sync.Mutex
	closed           bool
	conn             net.Conn
	handshakeConn    net.Conn
	connected        bool
	readyCh          chan struct{}
	readyOnce        sync.Once
	cachedDeviceInfo []byte
	cachedSelfInfo   []byte
	channelHashes    map[byte]uint8
	cachedChannels   map[byte][]byte

	txMu     sync.Mutex
	activeTx *activeTransaction
}

type activeTransaction struct {
	cmd     []byte
	frameCh chan []byte
	onResp  func([]byte)
}

// Option configures Client parameters.
type Option func(*Client)

// WithReconnectDelay sets the delay before attempting reconnection after a transport drop.
func WithReconnectDelay(d time.Duration) Option {
	return func(c *Client) {
		c.reconnectDelay = d
	}
}

// WithCommandTimeout sets the maximum time to wait for a radio response before timeout error synthesis.
func WithCommandTimeout(d time.Duration) Option {
	return func(c *Client) {
		c.commandTimeout = d
	}
}

// WithReadinessTimeout sets the maximum duration to wait for cold-boot handshake cache population.
func WithReadinessTimeout(d time.Duration) Option {
	return func(c *Client) {
		c.readinessTimeout = d
	}
}

// WithOnPush registers the callback invoked when asynchronous push frames (payload[0] >= 0x80) arrive.
func WithOnPush(fn func(payload []byte)) Option {
	return func(c *Client) {
		c.onPush = fn
	}
}

// WithOnConnected registers the callback invoked after a connection and handshake completes.
func WithOnConnected(fn func()) Option {
	return func(c *Client) {
		c.onConnected = fn
	}
}

// WithMetrics attaches a Prometheus metrics Registry to record upstream commands, latencies, and reconnects.
func WithMetrics(m *metrics.Registry) Option {
	return func(c *Client) {
		c.metrics = m
	}
}

// New creates and starts an upstream Client connected to address.
func New(address string, opts ...Option) *Client {
	ctx, cancel := context.WithCancel(context.Background())
	c := &Client{
		address:          address,
		reconnectDelay:   2 * time.Second,
		commandTimeout:   5 * time.Second,
		readinessTimeout: 5 * time.Second,
		pushCh:           make(chan []byte, 256),
		readyCh:          make(chan struct{}),
		ctx:              ctx,
		cancel:           cancel,
	}

	for _, opt := range opts {
		opt(c)
	}

	c.wg.Add(2)
	go c.pushLoop()
	go c.connectLoop()

	return c
}

func (c *Client) pushLoop() {
	defer c.wg.Done()
	for {
		select {
		case <-c.ctx.Done():
			return
		case payload := <-c.pushCh:
			if c.onPush != nil {
				c.onPush(payload)
			}
		}
	}
}

func (c *Client) connectLoop() {
	defer c.wg.Done()
	dialer := &net.Dialer{Timeout: 3 * time.Second}

	attempt := 0
	for {
		select {
		case <-c.ctx.Done():
			return
		default:
		}

		if attempt > 0 && c.metrics != nil {
			c.metrics.IncUpstreamReconnects()
		}
		attempt++

		conn, err := dialer.DialContext(c.ctx, "tcp", c.address)
		if err != nil {
			if c.ctx.Err() == nil {
				slog.Warn("upstream dial failed", "address", c.address, "attempt", attempt, "error", err)
			}
			select {
			case <-c.ctx.Done():
				return
			case <-time.After(c.reconnectDelay):
				continue
			}
		}

		sessionErr := c.runSession(conn)
		if c.ctx.Err() == nil {
			slog.Warn("upstream disconnected", "address", c.address, "error", sessionErr)
		}

		select {
		case <-c.ctx.Done():
			return
		case <-time.After(c.reconnectDelay):
		}
	}
}

func (c *Client) runSession(conn net.Conn) error {
	defer func() { _ = conn.Close() }()

	c.mu.Lock()
	if c.closed || c.ctx.Err() != nil {
		c.mu.Unlock()
		return context.Canceled
	}
	c.handshakeConn = conn
	c.mu.Unlock()

	defer func() {
		c.mu.Lock()
		if c.handshakeConn == conn {
			c.handshakeConn = nil
		}
		c.mu.Unlock()
	}()

	_ = conn.SetDeadline(time.Now().Add(c.commandTimeout))

	// Handshake Step 1: CMD_DEVICE_QUERY with protocol version 3
	if err := framing.WriteClientFrame(conn, []byte{framing.CMD_DEVICE_QUERY, 3}); err != nil {
		return err
	}
	devInfo, err := c.readHandshakeFrame(conn, framing.RESP_CODE_DEVICE_INFO)
	if err != nil {
		return err
	}

	// Handshake Step 2: CMD_APP_START
	if err := framing.WriteClientFrame(conn, []byte{framing.CMD_APP_START, 1, 'p', 'r', 'o', 'x', 'y', 0}); err != nil {
		return err
	}
	selfInfo, err := c.readHandshakeFrame(conn, framing.RESP_CODE_SELF_INFO)
	if err != nil {
		return err
	}

	// Handshake Step 3: Probe configured channel slots (caching CHANNEL_INFO and 1-byte secret hashes).
	channelHashes, cachedChannels, err := c.probeChannels(conn, devInfo)
	if err != nil {
		return err
	}

	_ = conn.SetDeadline(time.Time{})

	// Cache handshake responses
	c.mu.Lock()
	if c.closed || c.ctx.Err() != nil {
		c.mu.Unlock()
		return context.Canceled
	}
	c.handshakeConn = nil
	c.conn = conn
	c.connected = true
	c.cachedDeviceInfo = devInfo
	c.cachedSelfInfo = selfInfo
	c.channelHashes = channelHashes
	c.cachedChannels = cachedChannels
	knownHashes := collectChannelHashesLocked(channelHashes)
	c.readyOnce.Do(func() {
		close(c.readyCh)
	})
	c.mu.Unlock()

	if c.metrics != nil {
		c.metrics.SetKnownChannelHashes(knownHashes)
	}

	protoVer := byte(0)
	if len(devInfo) >= 2 {
		protoVer = devInfo[1]
	}
	slog.Info("upstream connected and handshake completed", "address", c.address, "protocol_version", protoVer)

	if c.onConnected != nil {
		go c.onConnected()
	}

	// Run reader loop until socket terminates
	readErr := c.readerLoop(conn)

	c.mu.Lock()
	c.connected = false
	if c.conn == conn {
		c.conn = nil
	}
	tx := c.activeTx
	c.mu.Unlock()

	if tx != nil {
		close(tx.frameCh)
	}

	return readErr
}

// readHandshakeFrame reads the synchronous reply to a handshake command, routing any interleaved
// asynchronous push frames (frame[0] >= 0x80) to the ordered push worker so they are never lost or
// mistaken for the handshake response. The reply opcode must equal expectedOpcode.
func (c *Client) readHandshakeFrame(conn net.Conn, expectedOpcode byte) ([]byte, error) {
	for {
		frame, err := framing.ReadRadioFrame(conn)
		if err != nil {
			return nil, err
		}
		if framing.IsPush(frame[0]) {
			if c.onPush != nil {
				select {
				case c.pushCh <- bytes.Clone(frame):
				case <-c.ctx.Done():
					return nil, c.ctx.Err()
				}
			}
			continue
		}
		if frame[0] != expectedOpcode {
			return nil, fmt.Errorf("%w: got opcode %d, expected %d", ErrUnexpectedHandshake, frame[0], expectedOpcode)
		}
		return frame, nil
	}
}

const maxProbedChannels = 64

func isAllZero(b []byte) bool {
	for _, v := range b {
		if v != 0 {
			return false
		}
	}
	return true
}

func collectChannelHashesLocked(m map[byte]uint8) []uint8 {
	hashes := make([]uint8, 0, len(m))
	for _, h := range m {
		hashes = append(hashes, h)
	}
	return hashes
}

func (c *Client) probeChannels(conn net.Conn, devInfo []byte) (map[byte]uint8, map[byte][]byte, error) {
	slotHashes := make(map[byte]uint8)
	slotChannels := make(map[byte][]byte)
	if len(devInfo) < 4 {
		return slotHashes, slotChannels, nil
	}
	maxChannels := int(devInfo[3])
	if maxChannels > maxProbedChannels {
		maxChannels = maxProbedChannels
	}
	for idx := 0; idx < maxChannels; idx++ {
		_ = conn.SetDeadline(time.Now().Add(c.commandTimeout))
		if err := framing.WriteClientFrame(conn, []byte{framing.CMD_GET_CHANNEL, byte(idx)}); err != nil {
			return nil, nil, err
		}
		frame, err := c.readChannelProbeFrame(conn)
		if err != nil {
			return nil, nil, err
		}
		if frame[0] == framing.RESP_CODE_ERR {
			if len(frame) >= 2 && frame[1] == framing.ERR_CODE_UNSUPPORTED_CMD {
				break
			}
			continue
		}
		if frame[0] == framing.RESP_CODE_CHANNEL_INFO && len(frame) >= 2 {
			slotChannels[frame[1]] = bytes.Clone(frame)
		}
		if len(frame) >= 50 && (!isAllZero(frame[2:34]) || !isAllZero(frame[34:50])) {
			sum := sha256.Sum256(frame[34:50])
			slotHashes[frame[1]] = sum[0]
		}
	}
	return slotHashes, slotChannels, nil
}

func (c *Client) readChannelProbeFrame(conn net.Conn) ([]byte, error) {
	for {
		frame, err := framing.ReadRadioFrame(conn)
		if err != nil {
			return nil, err
		}
		if framing.IsPush(frame[0]) {
			if c.onPush != nil {
				select {
				case c.pushCh <- bytes.Clone(frame):
				case <-c.ctx.Done():
					return nil, c.ctx.Err()
				}
			}
			continue
		}
		if frame[0] != framing.RESP_CODE_CHANNEL_INFO && frame[0] != framing.RESP_CODE_ERR {
			return nil, fmt.Errorf("%w: got opcode %d, expected %d", ErrUnexpectedHandshake, frame[0], framing.RESP_CODE_CHANNEL_INFO)
		}
		return frame, nil
	}
}

func (c *Client) readerLoop(conn net.Conn) error {
	for {
		frame, err := framing.ReadRadioFrame(conn)
		if err != nil {
			return err
		}
		if len(frame) == 0 {
			continue
		}

		if framing.IsPush(frame[0]) {
			// Self-telemetry quirk: CMD_SEND_TELEMETRY_REQ (len == 4) replies directly with 0x8B.
			if frame[0] == framing.PUSH_CODE_TELEMETRY_RESPONSE {
				c.mu.Lock()
				tx := c.activeTx
				c.mu.Unlock()
				if tx != nil && len(tx.cmd) == 4 && tx.cmd[0] == framing.CMD_SEND_TELEMETRY_REQ {
					select {
					case tx.frameCh <- frame:
					case <-c.ctx.Done():
						return c.ctx.Err()
					}
					continue
				}
			}

			// Asynchronous Push: enqueue on ordered FIFO push worker
			if c.onPush != nil {
				select {
				case c.pushCh <- bytes.Clone(frame):
				case <-c.ctx.Done():
					return c.ctx.Err()
				}
			}
			continue
		}

		// Synchronous Response: route to active transaction
		c.mu.Lock()
		tx := c.activeTx
		c.mu.Unlock()

		if tx != nil {
			if tx.onResp != nil {
				tx.onResp(frame)
			}
			select {
			case tx.frameCh <- frame:
			case <-c.ctx.Done():
				return c.ctx.Err()
			}
		}
	}
}

// Connected reports whether the upstream radio transport is actively connected.
func (c *Client) Connected() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.connected
}

// CachedDeviceInfo returns the cached RESP_CODE_DEVICE_INFO payload, waiting up to
// readinessTimeout if called during cold boot before initial handshake completion.
func (c *Client) CachedDeviceInfo(ctx context.Context) ([]byte, error) {
	c.mu.Lock()
	if len(c.cachedDeviceInfo) > 0 {
		info := bytes.Clone(c.cachedDeviceInfo)
		c.mu.Unlock()
		return info, nil
	}
	readyCh := c.readyCh
	c.mu.Unlock()

	timer := time.NewTimer(c.readinessTimeout)
	defer timer.Stop()

	select {
	case <-readyCh:
		c.mu.Lock()
		info := bytes.Clone(c.cachedDeviceInfo)
		c.mu.Unlock()
		return info, nil
	case <-timer.C:
		return []byte{framing.RESP_CODE_ERR}, nil
	case <-c.ctx.Done():
		return []byte{framing.RESP_CODE_ERR}, c.ctx.Err()
	case <-ctx.Done():
		return []byte{framing.RESP_CODE_ERR}, ctx.Err()
	}
}

// CachedSelfInfo returns the cached RESP_CODE_SELF_INFO payload, waiting up to
// readinessTimeout if called during cold boot before initial handshake completion.
func (c *Client) CachedSelfInfo(ctx context.Context) ([]byte, error) {
	c.mu.Lock()
	if len(c.cachedSelfInfo) > 0 {
		info := bytes.Clone(c.cachedSelfInfo)
		c.mu.Unlock()
		return info, nil
	}
	readyCh := c.readyCh
	c.mu.Unlock()

	timer := time.NewTimer(c.readinessTimeout)
	defer timer.Stop()

	select {
	case <-readyCh:
		c.mu.Lock()
		info := bytes.Clone(c.cachedSelfInfo)
		c.mu.Unlock()
		return info, nil
	case <-timer.C:
		return []byte{framing.RESP_CODE_ERR}, nil
	case <-c.ctx.Done():
		return []byte{framing.RESP_CODE_ERR}, c.ctx.Err()
	case <-ctx.Done():
		return []byte{framing.RESP_CODE_ERR}, ctx.Err()
	}
}

// UpdateCachedSelfInfo updates the cached self info payload upon administrative changes.
func (c *Client) UpdateCachedSelfInfo(payload []byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.cachedSelfInfo = bytes.Clone(payload)
}

// SelfName returns the cached local node display name from RESP_CODE_SELF_INFO (offset 58),
// or "" if unavailable or shorter than 59 bytes.
func (c *Client) SelfName() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.cachedSelfInfo) < 59 {
		return ""
	}
	return strings.TrimRight(string(c.cachedSelfInfo[58:]), "\x00")
}

// CachedChannel returns a cloned cached RESP_CODE_CHANNEL_INFO (18) frame for channel_idx.
func (c *Client) CachedChannel(idx byte) ([]byte, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	frame, ok := c.cachedChannels[idx]
	if !ok || len(frame) == 0 {
		return nil, false
	}
	return bytes.Clone(frame), true
}

// SetCachedChannel stores a cloned RESP_CODE_CHANNEL_INFO (18) frame for channel_idx.
func (c *Client) SetCachedChannel(idx byte, resp []byte) {
	if len(resp) < 2 || resp[0] != framing.RESP_CODE_CHANNEL_INFO {
		return
	}
	c.mu.Lock()
	if c.cachedChannels == nil {
		c.cachedChannels = make(map[byte][]byte)
	}
	c.cachedChannels[idx] = bytes.Clone(resp)
	c.mu.Unlock()
}

// ClearChannelCache clears cached channel info frames and channel hashes.
func (c *Client) ClearChannelCache() {
	c.mu.Lock()
	c.cachedChannels = make(map[byte][]byte)
	c.channelHashes = make(map[byte]uint8)
	c.mu.Unlock()
	if c.metrics != nil {
		c.metrics.SetKnownChannelHashes(nil)
	}
}

// KnownChannelHashes returns a copy of the slotIndex -> 1-byte SHA-256 secret hash map.
func (c *Client) KnownChannelHashes() map[byte]uint8 {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make(map[byte]uint8, len(c.channelHashes))
	for k, v := range c.channelHashes {
		out[k] = v
	}
	return out
}

func (c *Client) updateChannelFromSetCmd(cmd []byte) {
	if len(cmd) < 50 {
		return
	}
	slotIdx := cmd[1]
	empty := isAllZero(cmd[2:34]) && isAllZero(cmd[34:50])
	var hash uint8
	if !empty {
		sum := sha256.Sum256(cmd[34:50])
		hash = sum[0]
	}

	channelInfo := make([]byte, 50)
	channelInfo[0] = framing.RESP_CODE_CHANNEL_INFO
	copy(channelInfo[1:50], cmd[1:50])

	c.mu.Lock()
	if c.channelHashes == nil {
		c.channelHashes = make(map[byte]uint8)
	}
	if c.cachedChannels == nil {
		c.cachedChannels = make(map[byte][]byte)
	}
	if empty {
		delete(c.channelHashes, slotIdx)
	} else {
		c.channelHashes[slotIdx] = hash
	}
	c.cachedChannels[slotIdx] = channelInfo
	knownHashes := collectChannelHashesLocked(c.channelHashes)
	c.mu.Unlock()

	if c.metrics != nil {
		c.metrics.SetKnownChannelHashes(knownHashes)
	}
}

func isHandshakeMutatingCommand(opcode byte) bool {
	switch opcode {
	case framing.CMD_SET_ADVERT_NAME,
		framing.CMD_SET_RADIO_PARAMS,
		framing.CMD_SET_RADIO_TX_POWER,
		framing.CMD_SET_ADVERT_LATLON,
		framing.CMD_REBOOT,
		framing.CMD_IMPORT_PRIVATE_KEY,
		framing.CMD_SET_DEVICE_PIN,
		framing.CMD_SET_OTHER_PARAMS,
		framing.CMD_SET_PATH_HASH_MODE:
		return true
	default:
		return false
	}
}

// Execute dispatches a single-frame synchronous command through the FIFO transaction serializer.
// If the upstream transport is disconnected, it immediately synthesizes [RESP_CODE_ERR] without blocking.
func (c *Client) Execute(ctx context.Context, cmd []byte) ([]byte, error) {
	return c.ExecuteWithHook(ctx, cmd, nil)
}

// ExecuteWithHook dispatches a single-frame synchronous command through the FIFO transaction
// serializer, invoking onResp synchronously inside readerLoop when the reply arrives (before
// subsequent radio push frames are read from the wire).
func (c *Client) ExecuteWithHook(ctx context.Context, cmd []byte, onResp func(resp []byte)) ([]byte, error) {
	start := time.Now()
	c.txMu.Lock()
	defer c.txMu.Unlock()

	c.mu.Lock()
	conn := c.conn
	connected := c.connected
	c.mu.Unlock()

	if !connected || conn == nil {
		resp := []byte{framing.RESP_CODE_ERR}
		c.recordCommandMetric(cmd, resp, nil, time.Since(start))
		return resp, nil
	}

	resp, err := c.executeLocked(ctx, conn, cmd, onResp)
	c.recordCommandMetric(cmd, resp, err, time.Since(start))
	if err == nil && len(resp) > 0 && resp[0] == framing.RESP_CODE_OK && len(cmd) > 0 {
		if cmd[0] == framing.CMD_SET_CHANNEL && len(cmd) >= 50 {
			c.updateChannelFromSetCmd(cmd)
		}
		if cmd[0] == framing.CMD_FACTORY_RESET {
			c.ClearChannelCache()
			c.refreshChannelsLocked(ctx)
		}
		if isHandshakeMutatingCommand(cmd[0]) {
			c.refreshHandshakeLocked(ctx)
		}
	}
	return resp, err
}

func (c *Client) recordCommandMetric(cmd []byte, resp []byte, err error, dur time.Duration) {
	if c.metrics == nil || len(cmd) == 0 {
		return
	}
	status := "ok"
	switch {
	case errors.Is(err, ErrTimeout) || errors.Is(err, context.DeadlineExceeded):
		status = "timeout"
	case err != nil || len(resp) == 0 || resp[0] == framing.RESP_CODE_ERR:
		status = "err"
	}
	c.metrics.RecordUpstreamCommand(cmd[0], status, dur)
}

func (c *Client) executeLocked(ctx context.Context, conn net.Conn, cmd []byte, onResp func([]byte)) ([]byte, error) {
	frameCh := make(chan []byte, 8)
	c.mu.Lock()
	if !c.connected || c.conn != conn {
		c.mu.Unlock()
		return []byte{framing.RESP_CODE_ERR}, nil
	}
	c.activeTx = &activeTransaction{cmd: bytes.Clone(cmd), frameCh: frameCh, onResp: onResp}
	c.mu.Unlock()

	defer func() {
		c.mu.Lock()
		c.activeTx = nil
		c.mu.Unlock()
	}()

	if err := framing.WriteClientFrame(conn, cmd); err != nil {
		c.forceDisconnect(conn)
		return []byte{framing.RESP_CODE_ERR}, nil
	}

	timer := time.NewTimer(c.commandTimeout)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		// The caller went away after the command was written. Drain the in-flight reply (bounded by
		// the command timeout) instead of tearing down the shared radio link for every client.
		select {
		case frame := <-frameCh:
			if frame == nil {
				return []byte{framing.RESP_CODE_ERR}, ctx.Err()
			}
		case <-timer.C:
			c.forceDisconnect(conn)
		case <-c.ctx.Done():
			c.forceDisconnect(conn)
		}
		return []byte{framing.RESP_CODE_ERR}, ctx.Err()
	case <-c.ctx.Done():
		c.forceDisconnect(conn)
		return []byte{framing.RESP_CODE_ERR}, c.ctx.Err()
	case <-timer.C:
		c.forceDisconnect(conn)
		return []byte{framing.RESP_CODE_ERR}, ErrTimeout
	case frame := <-frameCh:
		if frame == nil {
			return []byte{framing.RESP_CODE_ERR}, nil
		}
		return frame, nil
	}
}

func (c *Client) refreshHandshakeLocked(ctx context.Context) {
	c.mu.Lock()
	conn := c.conn
	connected := c.connected
	c.mu.Unlock()
	if !connected || conn == nil {
		return
	}

	if devInfo, err := c.executeLocked(ctx, conn, []byte{framing.CMD_DEVICE_QUERY, 3}, nil); err == nil && len(devInfo) > 0 && devInfo[0] == framing.RESP_CODE_DEVICE_INFO {
		c.mu.Lock()
		c.cachedDeviceInfo = devInfo
		c.mu.Unlock()
	}

	c.mu.Lock()
	conn = c.conn
	connected = c.connected
	c.mu.Unlock()
	if !connected || conn == nil {
		return
	}

	if selfInfo, err := c.executeLocked(ctx, conn, []byte{framing.CMD_APP_START, 1, 'p', 'r', 'o', 'x', 'y', 0}, nil); err == nil && len(selfInfo) > 0 && selfInfo[0] == framing.RESP_CODE_SELF_INFO {
		c.mu.Lock()
		c.cachedSelfInfo = selfInfo
		c.mu.Unlock()
	}
}

func (c *Client) refreshChannelsLocked(ctx context.Context) {
	c.mu.Lock()
	conn := c.conn
	connected := c.connected
	devInfo := c.cachedDeviceInfo
	c.mu.Unlock()
	if !connected || conn == nil || len(devInfo) < 4 {
		return
	}
	maxChannels := int(devInfo[3])
	if maxChannels > maxProbedChannels {
		maxChannels = maxProbedChannels
	}

	slotHashes := make(map[byte]uint8)
	slotChannels := make(map[byte][]byte)
	for idx := 0; idx < maxChannels; idx++ {
		frame, err := c.executeLocked(ctx, conn, []byte{framing.CMD_GET_CHANNEL, byte(idx)}, nil)
		if err != nil || len(frame) == 0 {
			return
		}
		if frame[0] == framing.RESP_CODE_ERR {
			if len(frame) >= 2 && frame[1] == framing.ERR_CODE_UNSUPPORTED_CMD {
				break
			}
			continue
		}
		if frame[0] == framing.RESP_CODE_CHANNEL_INFO && len(frame) >= 2 {
			slotChannels[frame[1]] = bytes.Clone(frame)
		}
		if len(frame) >= 50 && (!isAllZero(frame[2:34]) || !isAllZero(frame[34:50])) {
			sum := sha256.Sum256(frame[34:50])
			slotHashes[frame[1]] = sum[0]
		}
	}

	c.mu.Lock()
	c.channelHashes = slotHashes
	c.cachedChannels = slotChannels
	knownHashes := collectChannelHashesLocked(slotHashes)
	c.mu.Unlock()

	if c.metrics != nil {
		c.metrics.SetKnownChannelHashes(knownHashes)
	}
}

// ExecuteStream coordinates a multi-frame streaming transaction (such as CMD_GET_CONTACTS).
// It holds the exclusive FIFO lock across all intermediate frames until a terminal frame arrives.
// If the caller disconnects mid-stream (onFrame returns error or ctx canceled), it continues
// reading and discarding incoming frames until RESP_CODE_END_OF_CONTACTS before releasing the lock.
func (c *Client) ExecuteStream(ctx context.Context, cmd []byte, onFrame func(frame []byte) error) (retErr error) {
	start := time.Now()
	var lastOpcode byte
	defer func() {
		if c.metrics == nil || len(cmd) == 0 {
			return
		}
		status := "ok"
		switch {
		case errors.Is(retErr, ErrTimeout) || errors.Is(retErr, context.DeadlineExceeded):
			status = "timeout"
		case retErr != nil || lastOpcode == framing.RESP_CODE_ERR:
			status = "err"
		}
		c.metrics.RecordUpstreamCommand(cmd[0], status, time.Since(start))
	}()

	c.txMu.Lock()
	defer c.txMu.Unlock()

	c.mu.Lock()
	conn := c.conn
	connected := c.connected
	c.mu.Unlock()

	if !connected || conn == nil {
		_ = onFrame([]byte{framing.RESP_CODE_ERR})
		return ErrDisconnected
	}

	frameCh := make(chan []byte, 32)
	c.mu.Lock()
	if !c.connected || c.conn != conn {
		c.mu.Unlock()
		_ = onFrame([]byte{framing.RESP_CODE_ERR})
		return ErrDisconnected
	}
	c.activeTx = &activeTransaction{cmd: bytes.Clone(cmd), frameCh: frameCh}
	c.mu.Unlock()

	defer func() {
		c.mu.Lock()
		c.activeTx = nil
		c.mu.Unlock()
	}()

	if err := framing.WriteClientFrame(conn, cmd); err != nil {
		c.forceDisconnect(conn)
		_ = onFrame([]byte{framing.RESP_CODE_ERR})
		return err
	}

	timer := time.NewTimer(c.commandTimeout)
	defer timer.Stop()

	draining := false
	var streamErr error

	for {
		if !draining && ctx.Err() != nil {
			draining = true
			streamErr = ctx.Err()
		}

		select {
		case <-c.ctx.Done():
			c.forceDisconnect(conn)
			if !draining {
				_ = onFrame([]byte{framing.RESP_CODE_ERR})
			}
			return c.ctx.Err()

		case <-timer.C:
			c.forceDisconnect(conn)
			if !draining {
				_ = onFrame([]byte{framing.RESP_CODE_ERR})
			}
			return ErrTimeout

		case frame := <-frameCh:
			if frame == nil {
				if !draining {
					_ = onFrame([]byte{framing.RESP_CODE_ERR})
				}
				if streamErr != nil {
					return streamErr
				}
				return ErrDisconnected
			}

			// Reset per-frame timeout timer
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(c.commandTimeout)

			opcode := frame[0]
			lastOpcode = opcode

			if !draining {
				if err := onFrame(frame); err != nil {
					draining = true
					streamErr = err
				}
			}

			// Terminal frames: END_OF_CONTACTS, ERR, DISABLED
			switch opcode {
			case framing.RESP_CODE_END_OF_CONTACTS, framing.RESP_CODE_ERR, framing.RESP_CODE_DISABLED:
				return streamErr
			}
		}
	}
}

func (c *Client) forceDisconnect(conn net.Conn) {
	if conn != nil {
		_ = conn.Close()
	}
	c.mu.Lock()
	if c.conn == conn {
		c.connected = false
		c.conn = nil
	}
	c.mu.Unlock()
}

// Close gracefully terminates the upstream client connection and background worker.
func (c *Client) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	conn := c.conn
	hsConn := c.handshakeConn
	c.conn = nil
	c.handshakeConn = nil
	c.connected = false
	c.cancel()
	c.mu.Unlock()

	if conn != nil {
		_ = conn.Close()
	}
	if hsConn != nil && hsConn != conn {
		_ = hsConn.Close()
	}

	c.wg.Wait()
	return nil
}
