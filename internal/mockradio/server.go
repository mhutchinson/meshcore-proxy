package mockradio

import (
	"bytes"
	"context"
	"encoding/binary"
	"hash/fnv"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mhutchinson/meshcore-proxy/internal/framing"
)

// MaxAdvertPaths is the volatile 16-entry circular SRAM table capacity on ESP32 firmware.
const MaxAdvertPaths = 16

// MaxMockChannels is the maximum number of group channel slots supported by MockRadio.
const MaxMockChannels = 64

type channelSlot struct {
	name   [32]byte
	secret [16]byte
}

type advertPathEntry struct {
	pubKey        [32]byte
	recvTimestamp uint32
	pathLen       byte
	path          []byte
}

// Server is a stateful virtual companion radio test double that faithfully emulates
// ESP32 single-socket TCP eviction, SRAM offline message queues, contact stream hazards,
// and scriptable push injection.
type Server struct {
	listenAddr   string
	listener     net.Listener
	ctx      context.Context
	cancel   context.CancelFunc
	wg       sync.WaitGroup

	mu           sync.Mutex
	closed       bool
	activeClient *clientConn

	evictedConnections atomic.Int64
	abortedStreams     atomic.Int64
	ackCounter         atomic.Uint32

	queue *sramQueue

	sentMessages     [][]byte
	receivedCommands []byte
	advertPaths      []advertPathEntry

	contactStreamDelay     time.Duration
	responseDelay          time.Duration
	contacts               [][]byte
	deviceInfo             []byte
	selfInfo               []byte
	defaultProtocolVersion byte
	commandHandlers        map[byte]func(cmd []byte) []byte
	channels               [MaxMockChannels]channelSlot
}

// MockRadio is a type alias for Server.
type MockRadio = Server

// Option configures Server options.
type Option func(*Server)

// Config holds initial configuration for Server.
type Config struct {
	ListenAddr             string
	ContactStreamDelay     time.Duration
	ResponseDelay          time.Duration
	Contacts               [][]byte
	DeviceInfo             []byte
	SelfInfo               []byte
	DefaultProtocolVersion byte
}

// WithListenAddr sets the TCP address to listen on (default "127.0.0.1:0").
func WithListenAddr(addr string) Option {
	return func(s *Server) {
		s.listenAddr = addr
	}
}

// WithContactStreamDelay sets the pacing delay between streamed contacts.
func WithContactStreamDelay(d time.Duration) Option {
	return func(s *Server) {
		s.contactStreamDelay = d
	}
}

// WithResponseDelay sets the artificial delay applied before answering commands.
func WithResponseDelay(d time.Duration) Option {
	return func(s *Server) {
		s.responseDelay = d
	}
}

// WithContacts configures the initial contact list.
func WithContacts(contacts [][]byte) Option {
	return func(s *Server) {
		s.contacts = make([][]byte, len(contacts))
		for i, c := range contacts {
			s.contacts[i] = bytes.Clone(c)
		}
	}
}

// WithDeviceInfo configures the response payload for CMD_DEVICE_QUERY (22).
func WithDeviceInfo(info []byte) Option {
	return func(s *Server) {
		s.deviceInfo = bytes.Clone(info)
	}
}

// WithSelfInfo configures the response payload for CMD_APP_START (1).
func WithSelfInfo(info []byte) Option {
	return func(s *Server) {
		s.selfInfo = bytes.Clone(info)
	}
}

// WithDefaultProtocolVersion sets the initial protocol version before negotiation.
func WithDefaultProtocolVersion(v byte) Option {
	return func(s *Server) {
		s.defaultProtocolVersion = v
	}
}

// WithChannel configures an initial group channel slot (0..63).
func WithChannel(idx byte, name string, secret [16]byte) Option {
	return func(s *Server) {
		if int(idx) < MaxMockChannels {
			var slot channelSlot
			copy(slot.name[:], name)
			slot.secret = secret
			s.channels[idx] = slot
		}
	}
}

// New creates and starts a new MockRadio Server.
func New(opts ...Option) (*Server, error) {
	ctx, cancel := context.WithCancel(context.Background())
	s := &Server{
		listenAddr:             "127.0.0.1:0",
		ctx:                    ctx,
		cancel:                 cancel,
		queue:                  newSRAMQueue(),
		commandHandlers:        make(map[byte]func(cmd []byte) []byte),
		defaultProtocolVersion: 1,
		contacts: [][]byte{
			[]byte("Alice (M0AAA)"),
			[]byte("Bob (M0BBB)"),
			[]byte("Charlie (M0CCC)"),
		},
		deviceInfo: []byte{framing.RESP_CODE_DEVICE_INFO, 0x03, 0x01, 0x08, 0x00, 0x00, 0x00, 0x00, 'M', 'e', 's', 'h', 'C', 'o', 'r', 'e'},
		selfInfo:   defaultSelfInfo("MOCK-RADIO"),
	}

	for _, opt := range opts {
		opt(s)
	}

	ln, err := net.Listen("tcp", s.listenAddr)
	if err != nil {
		cancel()
		return nil, err
	}
	s.listener = ln

	s.wg.Add(1)
	go s.acceptLoop()

	return s, nil
}

// NewWithAddr creates a new Server listening on the specified address.
func NewWithAddr(addr string, opts ...Option) (*Server, error) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}

	ctx, cancel := context.WithCancel(context.Background())
	s := &Server{
		listener:               ln,
		ctx:                    ctx,
		cancel:                 cancel,
		queue:                  newSRAMQueue(),
		commandHandlers:        make(map[byte]func(cmd []byte) []byte),
		defaultProtocolVersion: 1,
		contacts: [][]byte{
			[]byte("Alice (M0AAA)"),
			[]byte("Bob (M0BBB)"),
			[]byte("Charlie (M0CCC)"),
		},
		deviceInfo: []byte{framing.RESP_CODE_DEVICE_INFO, 0x03, 0x01, 0x08, 0x00, 0x00, 0x00, 0x00, 'M', 'e', 's', 'h', 'C', 'o', 'r', 'e'},
		selfInfo:   defaultSelfInfo("MOCK-RADIO"),
	}

	for _, opt := range opts {
		opt(s)
	}

	s.wg.Add(1)
	go s.acceptLoop()

	return s, nil
}

// NewServer creates a new Server using a Config struct.
func NewServer(cfg Config) (*Server, error) {
	addr := cfg.ListenAddr
	if addr == "" {
		addr = "127.0.0.1:0"
	}
	var opts []Option
	if cfg.ContactStreamDelay > 0 {
		opts = append(opts, WithContactStreamDelay(cfg.ContactStreamDelay))
	}
	if cfg.ResponseDelay > 0 {
		opts = append(opts, WithResponseDelay(cfg.ResponseDelay))
	}
	if cfg.Contacts != nil {
		opts = append(opts, WithContacts(cfg.Contacts))
	}
	if cfg.DeviceInfo != nil {
		opts = append(opts, WithDeviceInfo(cfg.DeviceInfo))
	}
	if cfg.SelfInfo != nil {
		opts = append(opts, WithSelfInfo(cfg.SelfInfo))
	}
	if cfg.DefaultProtocolVersion > 0 {
		opts = append(opts, WithDefaultProtocolVersion(cfg.DefaultProtocolVersion))
	}
	return NewWithAddr(addr, opts...)
}

func (s *Server) acceptLoop() {
	defer s.wg.Done()
	for {
		conn, err := s.listener.Accept()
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

		s.handleNewConnection(conn)
	}
}

func (s *Server) handleNewConnection(conn net.Conn) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		_ = conn.Close()
		return
	}

	oldClient := s.activeClient
	if oldClient != nil {
		s.evictedConnections.Add(1)
		s.activeClient = nil
	}

	clientCtx, clientCancel := context.WithCancel(s.ctx)
	client := newClientConn(s, conn, clientCtx, clientCancel)
	s.activeClient = client
	s.mu.Unlock()

	// Terminate incumbent connection outside lock to prevent blocking
	if oldClient != nil {
		oldClient.stop()
	}

	go client.serve()
}

func (s *Server) onClientDisconnected(c *clientConn) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.activeClient == c {
		s.activeClient = nil
	}
}

// Addr returns the listener network address.
func (s *Server) Addr() net.Addr {
	return s.listener.Addr()
}

// Close gracefully terminates the server, active client connections, and listener.
func (s *Server) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	client := s.activeClient
	s.activeClient = nil
	s.cancel()
	err := s.listener.Close()
	s.mu.Unlock()

	if client != nil {
		client.stop()
	}

	s.wg.Wait()
	return err
}

// Stop is an alias for Close.
func (s *Server) Stop() error {
	return s.Close()
}

// EvictedConnections returns the total count of clients evicted by incoming connections.
func (s *Server) EvictedConnections() int64 {
	return s.evictedConnections.Load()
}

// AbortedStreams returns the total count of contact streams aborted by CMD_APP_START.
func (s *Server) AbortedStreams() int64 {
	return s.abortedStreams.Load()
}

// ResetCounters resets the eviction and aborted stream telemetry counters.
func (s *Server) ResetCounters() {
	s.evictedConnections.Store(0)
	s.abortedStreams.Store(0)
}

// SentMessages returns a cloned snapshot of all outbound messages recorded via CMD_SEND_*.
func (s *Server) SentMessages() [][]byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	res := make([][]byte, len(s.sentMessages))
	for i, m := range s.sentMessages {
		res[i] = bytes.Clone(m)
	}
	return res
}

// ReceivedCommands returns a copy of all opcodes processed by the radio.
func (s *Server) ReceivedCommands() []byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	res := make([]byte, len(s.receivedCommands))
	copy(res, s.receivedCommands)
	return res
}

// ClearCaptured clears the sent messages and received commands history.
func (s *Server) ClearCaptured() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sentMessages = nil
	s.receivedCommands = nil
}

func (s *Server) recordSentMessage(msg []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sentMessages = append(s.sentMessages, bytes.Clone(msg))
}

func (s *Server) recordCommand(opcode byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.receivedCommands = append(s.receivedCommands, opcode)
}

// QueueDepth returns the current number of staged messages in SRAM.
func (s *Server) QueueDepth() int {
	return s.queue.depth()
}

// ClearQueue empties the volatile SRAM message queue.
func (s *Server) ClearQueue() {
	s.queue.clear()
}

// QueueIncomingMessage stages a direct or channel message into volatile SRAM and optionally notifies client.
func (s *Server) QueueIncomingMessage(isChannel bool, body []byte, pushNotify bool) {
	s.queue.push(stagedMessage{
		isChannel: isChannel,
		body:      body,
	})

	if pushNotify {
		s.mu.Lock()
		client := s.activeClient
		s.mu.Unlock()
		if client != nil {
			_ = client.writeFrame(framing.PrefixRadioToClient, []byte{framing.PUSH_CODE_MSG_WAITING})
		}
	}
}

// QueueMessage is an alias for QueueIncomingMessage.
func (s *Server) QueueMessage(isChannel bool, body []byte, pushNotify bool) {
	s.QueueIncomingMessage(isChannel, body, pushNotify)
}

// QueueRawMessageFrame stages an explicit framed response payload into volatile SRAM and optionally notifies client.
func (s *Server) QueueRawMessageFrame(respPayload []byte, pushNotify bool) {
	s.queue.push(stagedMessage{
		rawPayload: respPayload,
	})

	if pushNotify {
		s.mu.Lock()
		client := s.activeClient
		s.mu.Unlock()
		if client != nil {
			_ = client.writeFrame(framing.PrefixRadioToClient, []byte{framing.PUSH_CODE_MSG_WAITING})
		}
	}
}

// QueueRawMessage is an alias for QueueRawMessageFrame.
func (s *Server) QueueRawMessage(respPayload []byte, pushNotify bool) {
	s.QueueRawMessageFrame(respPayload, pushNotify)
}

// EmitPush writes an asynchronous push frame (0x80..0xFF) to the active client.
func (s *Server) EmitPush(opcode byte, payload []byte) error {
	s.mu.Lock()
	client := s.activeClient
	s.mu.Unlock()

	if client == nil {
		return ErrNoClient
	}

	pushPayload := make([]byte, 1+len(payload))
	pushPayload[0] = opcode
	copy(pushPayload[1:], payload)

	return client.writeFrame(framing.PrefixRadioToClient, pushPayload)
}

// DisconnectActiveClient forcibly terminates the active client socket.
func (s *Server) DisconnectActiveClient() {
	s.mu.Lock()
	client := s.activeClient
	s.activeClient = nil
	s.mu.Unlock()

	if client != nil {
		client.stop()
	}
}

// SetResponseDelay sets the artificial delay applied before answering commands.
func (s *Server) SetResponseDelay(d time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.responseDelay = d
}

// SetContactStreamDelay sets the pacing delay between streamed contacts.
func (s *Server) SetContactStreamDelay(d time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.contactStreamDelay = d
}

// SetContacts updates the list of contacts to stream.
func (s *Server) SetContacts(contacts [][]byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.contacts = make([][]byte, len(contacts))
	for i, c := range contacts {
		s.contacts[i] = bytes.Clone(c)
	}
}

// SetDeviceInfo updates the response payload for CMD_DEVICE_QUERY.
func (s *Server) SetDeviceInfo(info []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.deviceInfo = bytes.Clone(info)
}

// SetSelfInfo updates the response payload for CMD_APP_START.
func (s *Server) SetSelfInfo(info []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.selfInfo = bytes.Clone(info)
}

// SetCommandHandler registers a custom response handler for a given opcode.
func (s *Server) SetCommandHandler(opcode byte, h func(cmd []byte) []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.commandHandlers[opcode] = h
}

func (s *Server) getCommandHandler(opcode byte) func(cmd []byte) []byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.commandHandlers[opcode]
}

func (s *Server) applyResponseDelay() {
	s.mu.Lock()
	d := s.responseDelay
	s.mu.Unlock()
	if d > 0 {
		time.Sleep(d)
	}
}

func (s *Server) getContactStreamDelay() time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.contactStreamDelay
}

func (s *Server) getContacts() [][]byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	res := make([][]byte, len(s.contacts))
	for i, c := range s.contacts {
		res[i] = bytes.Clone(c)
	}
	return res
}

func (s *Server) getDeviceInfo() []byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	return bytes.Clone(s.deviceInfo)
}

func (s *Server) getSelfInfo() []byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	return bytes.Clone(s.selfInfo)
}

func (s *Server) maxChannelsLocked() int {
	if len(s.deviceInfo) >= 4 {
		n := int(s.deviceInfo[3])
		if n > MaxMockChannels {
			n = MaxMockChannels
		}
		return n
	}
	return 8
}

// SetChannel configures or clears a group channel slot (0..63) on the mock radio.
func (s *Server) SetChannel(idx byte, name string, secret [16]byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if int(idx) >= MaxMockChannels {
		return
	}
	var slot channelSlot
	copy(slot.name[:], name)
	slot.secret = secret
	s.channels[idx] = slot
}

func (s *Server) getChannelInfo(idx byte) ([]byte, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if int(idx) >= s.maxChannelsLocked() {
		return nil, false
	}
	slot := s.channels[idx]
	resp := make([]byte, 50)
	resp[0] = framing.RESP_CODE_CHANNEL_INFO
	resp[1] = idx
	copy(resp[2:34], slot.name[:])
	copy(resp[34:50], slot.secret[:])
	return resp, true
}

func (s *Server) setChannelInfo(idx byte, name []byte, secret []byte) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if int(idx) >= s.maxChannelsLocked() || len(name) < 32 || len(secret) < 16 {
		return false
	}
	var slot channelSlot
	copy(slot.name[:], name[:32])
	copy(slot.secret[:], secret[:16])
	s.channels[idx] = slot
	return true
}

func defaultSelfInfo(name string) []byte {
	frame := make([]byte, 58+len(name))
	frame[0] = framing.RESP_CODE_SELF_INFO
	frame[1] = 1  // adv_type
	frame[2] = 22 // tx_power
	frame[3] = 22 // max_tx_power
	for i := 4; i < 36; i++ {
		frame[i] = byte(i)
	}
	binary.LittleEndian.PutUint32(frame[48:52], 869525) // freq kHz
	binary.LittleEndian.PutUint32(frame[52:56], 250000) // bw Hz
	frame[56] = 11                                    // sf
	frame[57] = 5                                     // cr
	copy(frame[58:], name)
	return frame
}

func (s *Server) nextAckTag(cmd []byte) uint32 {
	seq := s.ackCounter.Add(1)
	h := fnv.New32a()
	_, _ = h.Write(cmd)
	tag := h.Sum32() ^ (seq * 0x9e3779b9)
	if tag == 0 {
		tag = seq
	}
	if tag == 0 {
		tag = 1
	}
	return tag
}

func (s *Server) setAdvertName(name string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.selfInfo) >= 58 {
		updated := make([]byte, 58+len(name))
		copy(updated, s.selfInfo[:58])
		copy(updated[58:], name)
		s.selfInfo = updated
		return
	}
	s.selfInfo = defaultSelfInfo(name)
}

// ClearAdvertPaths clears the volatile 16-entry SRAM advert_paths table (simulating reboot).
func (s *Server) ClearAdvertPaths() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.advertPaths = nil
}

func (s *Server) upsertAdvertPath(pubKey []byte, recvTimestamp uint32, pathLen byte, path []byte) {
	if len(pubKey) < 7 {
		return
	}
	var pk [32]byte
	copy(pk[:], pubKey)

	s.mu.Lock()
	defer s.mu.Unlock()

	for i := range s.advertPaths {
		if bytes.Equal(s.advertPaths[i].pubKey[:7], pk[:7]) {
			s.advertPaths = append(s.advertPaths[:i], s.advertPaths[i+1:]...)
			break
		}
	}
	if len(s.advertPaths) >= MaxAdvertPaths {
		s.advertPaths = s.advertPaths[1:]
	}
	s.advertPaths = append(s.advertPaths, advertPathEntry{
		pubKey:        pk,
		recvTimestamp: recvTimestamp,
		pathLen:       pathLen,
		path:          bytes.Clone(path),
	})
}

func (s *Server) lookupAdvertPath(prefix7 []byte) (advertPathEntry, bool) {
	if len(prefix7) < 7 {
		return advertPathEntry{}, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := len(s.advertPaths) - 1; i >= 0; i-- {
		if bytes.Equal(s.advertPaths[i].pubKey[:7], prefix7[:7]) {
			e := s.advertPaths[i]
			e.path = bytes.Clone(e.path)
			return e, true
		}
	}
	return advertPathEntry{}, false
}

// QueueIncomingMessageWithPath emits a PUSH_CODE_LOG_RX_DATA (0x88) frame with the given RF metrics
// and repeater path, queues a corresponding V3 message frame in volatile SRAM, and optionally emits 0x83.
func (s *Server) QueueIncomingMessageWithPath(isChannel bool, snr int8, rssi int8, pathLen byte, path []byte, body []byte, pushNotify bool) {
	var routeType byte
	var rfPathLen byte
	var rfPath []byte
	var v3PathLen byte

	if pathLen == framing.PathLenDirect {
		routeType = framing.ROUTE_TYPE_DIRECT
		rfPathLen = 0
		rfPath = nil
		v3PathLen = framing.PathLenDirect
	} else {
		routeType = framing.ROUTE_TYPE_FLOOD
		rfPathLen = pathLen
		rfPath = path
		v3PathLen = pathLen
	}

	payloadType := framing.PAYLOAD_TYPE_TXT_MSG
	if isChannel {
		payloadType = framing.PAYLOAD_TYPE_GRP_TXT
	}
	header := (payloadType << 2) | routeType

	rxLog := make([]byte, 0, 5+len(rfPath)+len(body))
	rxLog = append(rxLog, framing.PUSH_CODE_LOG_RX_DATA, byte(snr), byte(rssi), header, rfPathLen)
	rxLog = append(rxLog, rfPath...)
	rxLog = append(rxLog, body...)

	var v3Frame []byte
	if isChannel {
		// [17][snr_x4:i8][res:2][channel_idx:1][path_len:1][txt_type:1][ts:4][text...]
		v3Frame = make([]byte, 11+len(body))
		v3Frame[0] = framing.RESP_CODE_CHANNEL_MSG_RECV_V3
		v3Frame[1] = byte(snr)
		v3Frame[4] = 0x00
		v3Frame[5] = v3PathLen
		v3Frame[6] = 0x00
		copy(v3Frame[11:], body)
	} else {
		// [16][snr_x4:i8][res:2][pub_key_prefix:6][path_len:1][txt_type:1][ts:4][text...]
		v3Frame = make([]byte, 16+len(body))
		v3Frame[0] = framing.RESP_CODE_CONTACT_MSG_RECV_V3
		v3Frame[1] = byte(snr)
		copy(v3Frame[4:10], []byte{0x11, 0x22, 0x33, 0x44, 0x55, 0x66})
		v3Frame[10] = v3PathLen
		v3Frame[11] = 0x00
		copy(v3Frame[16:], body)
	}

	s.mu.Lock()
	client := s.activeClient
	s.mu.Unlock()

	if client != nil {
		_ = client.writeFrame(framing.PrefixRadioToClient, rxLog)
	}

	s.queue.push(stagedMessage{
		rawPayload: v3Frame,
	})

	if pushNotify && client != nil {
		_ = client.writeFrame(framing.PrefixRadioToClient, []byte{framing.PUSH_CODE_MSG_WAITING})
	}
}

// InjectAdvertWithPath stores an advert path in the 16-entry volatile SRAM ring and emits
// both PUSH_CODE_LOG_RX_DATA (0x88, PAYLOAD_TYPE_ADVERT) and PUSH_CODE_ADVERT (0x80).
func (s *Server) InjectAdvertWithPath(pubKey [32]byte, pathLen byte, path []byte, snr int8, rssi int8) {
	nowUnix := uint32(time.Now().Unix())
	s.upsertAdvertPath(pubKey[:], nowUnix, pathLen, path)

	header := (framing.PAYLOAD_TYPE_ADVERT << 2) | framing.ROUTE_TYPE_FLOOD
	rxLog := make([]byte, 5+len(path)+100)
	rxLog[0] = framing.PUSH_CODE_LOG_RX_DATA
	rxLog[1] = byte(snr)
	rxLog[2] = byte(rssi)
	rxLog[3] = header
	rxLog[4] = pathLen
	copy(rxLog[5:], path)
	advOff := 5 + len(path)
	copy(rxLog[advOff:advOff+32], pubKey[:])
	binary.LittleEndian.PutUint32(rxLog[advOff+32:advOff+36], nowUnix)

	pushAdv := make([]byte, 33)
	pushAdv[0] = framing.PUSH_CODE_ADVERT
	copy(pushAdv[1:], pubKey[:])

	s.mu.Lock()
	client := s.activeClient
	s.mu.Unlock()

	if client != nil {
		_ = client.writeFrame(framing.PrefixRadioToClient, rxLog)
		_ = client.writeFrame(framing.PrefixRadioToClient, pushAdv)
	}
}
