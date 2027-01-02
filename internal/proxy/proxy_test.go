package proxy

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/mhutchinson/meshcore-proxy/internal/buffer"
	"github.com/mhutchinson/meshcore-proxy/internal/framing"
	"github.com/mhutchinson/meshcore-proxy/internal/metrics"
	"github.com/mhutchinson/meshcore-proxy/internal/mockradio"
	"github.com/mhutchinson/meshcore-proxy/internal/pathspool"
	"github.com/mhutchinson/meshcore-proxy/internal/upstream"
)

func TestEvaluateOpcodeRBAC(t *testing.T) {
	// Virtualized opcodes across all roles
	virtualized := []byte{framing.CMD_APP_START, framing.CMD_SYNC_NEXT_MESSAGE, framing.CMD_DEVICE_QUERY, framing.CMD_GET_ADVERT_PATH}
	roles := []string{RoleObserver, RoleChat, RoleOperator, RoleAdmin}
	for _, r := range roles {
		for _, op := range virtualized {
			if act := EvaluateOpcode(r, op, false, false); act != ActionVirtualized {
				t.Fatalf("role %s op %d expected ActionVirtualized, got %v", r, op, act)
			}
		}
	}

	// Observer: read-only opcodes permitted, mutations denied
	if EvaluateOpcode(RoleObserver, framing.CMD_GET_CONTACTS, false, false) != ActionPermitted {
		t.Fatal("observer should be permitted CMD_GET_CONTACTS")
	}
	if EvaluateOpcode(RoleObserver, framing.CMD_SEND_TXT_MSG, false, false) != ActionDenied {
		t.Fatal("observer should be denied CMD_SEND_TXT_MSG")
	}

	// Chat: text messages permitted, channel settings denied
	if EvaluateOpcode(RoleChat, framing.CMD_SEND_TXT_MSG, false, false) != ActionPermitted {
		t.Fatal("chat should be permitted CMD_SEND_TXT_MSG")
	}
	if EvaluateOpcode(RoleChat, framing.CMD_SET_CHANNEL, false, false) != ActionDenied {
		t.Fatal("chat should be denied CMD_SET_CHANNEL")
	}

	// Operator: channel settings permitted, factory reset denied
	if EvaluateOpcode(RoleOperator, framing.CMD_SET_CHANNEL, false, false) != ActionPermitted {
		t.Fatal("operator should be permitted CMD_SET_CHANNEL")
	}
	if EvaluateOpcode(RoleOperator, framing.CMD_FACTORY_RESET, false, false) != ActionDenied {
		t.Fatal("operator should be denied CMD_FACTORY_RESET")
	}

	// Admin: guarded opcodes check flags
	if EvaluateOpcode(RoleAdmin, framing.CMD_EXPORT_PRIVATE_KEY, false, false) != ActionDenied {
		t.Fatal("admin should be denied CMD_EXPORT_PRIVATE_KEY when flag is false")
	}
	if EvaluateOpcode(RoleAdmin, framing.CMD_EXPORT_PRIVATE_KEY, true, false) != ActionPermitted {
		t.Fatal("admin should be permitted CMD_EXPORT_PRIVATE_KEY when flag is true")
	}
	if EvaluateOpcode(RoleAdmin, framing.CMD_FACTORY_RESET, false, false) != ActionDenied {
		t.Fatal("admin should be denied CMD_FACTORY_RESET when flag is false")
	}
	if EvaluateOpcode(RoleAdmin, framing.CMD_FACTORY_RESET, false, true) != ActionPermitted {
		t.Fatal("admin should be permitted CMD_FACTORY_RESET when flag is true")
	}
}

func setupTestProxyWithDir(t *testing.T, radio *mockradio.Server, dir string, opts ...ServerOption) (*Server, *upstream.Client, *buffer.RingBuffer, *buffer.Harvester) {
	t.Helper()
	ring, err := buffer.NewRingBuffer(dir, 100)
	if err != nil {
		t.Fatalf("failed to create ring: %v", err)
	}

	var proxyRef atomic.Pointer[Server]
	var harvRef atomic.Pointer[buffer.Harvester]

	up := upstream.New(radio.Addr().String(),
		upstream.WithReconnectDelay(50*time.Millisecond),
		upstream.WithOnPush(func(payload []byte) {
			if srv := proxyRef.Load(); srv != nil {
				srv.HandleUpstreamPush(payload)
			}
		}),
		upstream.WithOnConnected(func() {
			if h := harvRef.Load(); h != nil {
				h.Trigger()
			}
		}),
	)

	harv := buffer.NewHarvester(up, ring,
		buffer.WithOnMessagesAvailable(func() {
			if srv := proxyRef.Load(); srv != nil {
				srv.NotifyClientsWithUnread()
			}
		}),
	)
	harvRef.Store(harv)

	cfg := &Config{
		Listeners: []ListenerConfig{
			{Name: "phone", Role: RoleChat, Bind: "127.0.0.1:0", CursorGroup: "phone"},
			{Name: "ha", Role: RoleOperator, Bind: "127.0.0.1:0", CursorGroup: "ha"},
			{Name: "metrics", Role: RoleObserver, Bind: "127.0.0.1:0", CursorGroup: "metrics"},
			{Name: "admin", Role: RoleAdmin, Bind: "127.0.0.1:0", CursorGroup: "admin", AllowPrivateKeyExport: true, AllowFactoryReset: false},
		},
	}

	srv, err := NewServer(cfg, up, ring, harv, opts...)
	if err != nil {
		t.Fatalf("failed to create server: %v", err)
	}
	proxyRef.Store(srv)

	// Wait for upstream handshake
	for i := 0; i < 40; i++ {
		if up.Connected() {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if up.Connected() {
		harv.Trigger()
	}
	// Allow initial connect harvest cycle to settle before test clears captured commands.
	time.Sleep(30 * time.Millisecond)

	return srv, up, ring, harv
}

func setupTestProxy(t *testing.T, radio *mockradio.Server) (*Server, *upstream.Client, *buffer.RingBuffer, *buffer.Harvester) {
	return setupTestProxyWithDir(t, radio, t.TempDir())
}

func TestRBACIngressRejection(t *testing.T) {
	radio, err := mockradio.New()
	if err != nil {
		t.Fatalf("failed to start radio: %v", err)
	}
	defer radio.Close()

	srv, up, ring, harv := setupTestProxy(t, radio)
	defer srv.Close()
	defer up.Close()
	defer ring.Close()
	defer harv.Close()

	// Clear radio captured commands so we only track commands from this test
	radio.ClearCaptured()

	// Connect to observer listener
	obsAddr := srv.ListenerAddr("metrics").String()
	conn, err := net.Dial("tcp", obsAddr)
	if err != nil {
		t.Fatalf("dial observer failed: %v", err)
	}
	defer conn.Close()

	// Send unauthorized CMD_SEND_TXT_MSG on observer port
	txtCmd := []byte{framing.CMD_SEND_TXT_MSG, 0x01, 'B', 'a', 'd'}
	if err := framing.WriteClientFrame(conn, txtCmd); err != nil {
		t.Fatalf("write failed: %v", err)
	}

	resp, err := framing.ReadRadioFrame(conn)
	if err != nil {
		t.Fatalf("read failed: %v", err)
	}
	if resp[0] != framing.RESP_CODE_DISABLED {
		t.Fatalf("expected RESP_CODE_DISABLED (15), got %d", resp[0])
	}

	// Verify command was NEVER passed to radio
	if len(radio.SentMessages()) != 0 {
		t.Fatalf("expected 0 sent messages reaching radio, got %d", len(radio.SentMessages()))
	}
}

func TestVirtualizedHandshakeAndSync(t *testing.T) {
	radio, err := mockradio.New()
	if err != nil {
		t.Fatalf("failed to start radio: %v", err)
	}
	defer radio.Close()

	srv, up, ring, harv := setupTestProxy(t, radio)
	defer srv.Close()
	defer up.Close()
	defer ring.Close()
	defer harv.Close()

	radio.ClearCaptured()

	phoneAddr := srv.ListenerAddr("phone").String()
	conn, err := net.Dial("tcp", phoneAddr)
	if err != nil {
		t.Fatalf("dial phone failed: %v", err)
	}
	defer conn.Close()

	// 1. Virtualized CMD_DEVICE_QUERY
	if err := framing.WriteClientFrame(conn, []byte{framing.CMD_DEVICE_QUERY, 3}); err != nil {
		t.Fatalf("write CMD_DEVICE_QUERY failed: %v", err)
	}
	resp, err := framing.ReadRadioFrame(conn)
	if err != nil || resp[0] != framing.RESP_CODE_DEVICE_INFO {
		t.Fatalf("expected RESP_CODE_DEVICE_INFO (13), got %v, err %v", resp, err)
	}

	// 2. Virtualized CMD_APP_START
	if err := framing.WriteClientFrame(conn, []byte{framing.CMD_APP_START}); err != nil {
		t.Fatalf("write CMD_APP_START failed: %v", err)
	}
	resp, err = framing.ReadRadioFrame(conn)
	if err != nil || resp[0] != framing.RESP_CODE_SELF_INFO {
		t.Fatalf("expected RESP_CODE_SELF_INFO (5), got %v, err %v", resp, err)
	}

	// 3. Virtualized CMD_SYNC_NEXT_MESSAGE (empty ring buffer)
	if err := framing.WriteClientFrame(conn, []byte{framing.CMD_SYNC_NEXT_MESSAGE}); err != nil {
		t.Fatalf("write CMD_SYNC_NEXT_MESSAGE failed: %v", err)
	}
	resp, err = framing.ReadRadioFrame(conn)
	if err != nil || resp[0] != framing.RESP_CODE_NO_MORE_MESSAGES {
		t.Fatalf("expected RESP_CODE_NO_MORE_MESSAGES (10), got %v, err %v", resp, err)
	}

	// Verify radio never received opcodes 1, 10, or 22 from downstream
	for _, op := range radio.ReceivedCommands() {
		if op == framing.CMD_APP_START || op == framing.CMD_DEVICE_QUERY || op == framing.CMD_SYNC_NEXT_MESSAGE {
			t.Fatalf("radio unexpectedly received virtualized opcode: %d", op)
		}
	}
}

func TestPostHandshakeSyncPush(t *testing.T) {
	radio, err := mockradio.New()
	if err != nil {
		t.Fatalf("failed to start radio: %v", err)
	}
	defer radio.Close()

	srv, up, ring, harv := setupTestProxy(t, radio)
	defer srv.Close()
	defer up.Close()
	defer ring.Close()
	defer harv.Close()

	// Pre-populate ring buffer with an unread message for phone
	_ = ring.Append([]byte{framing.RESP_CODE_CONTACT_MSG_RECV_V3, 0x01, 'H', 'e', 'l', 'l', 'o'})

	phoneAddr := srv.ListenerAddr("phone").String()
	conn, err := net.Dial("tcp", phoneAddr)
	if err != nil {
		t.Fatalf("dial phone failed: %v", err)
	}
	defer conn.Close()

	// Send CMD_APP_START
	if err := framing.WriteClientFrame(conn, []byte{framing.CMD_APP_START}); err != nil {
		t.Fatalf("write CMD_APP_START failed: %v", err)
	}

	// Frame 1: RESP_CODE_SELF_INFO
	frame1, err := framing.ReadRadioFrame(conn)
	if err != nil || frame1[0] != framing.RESP_CODE_SELF_INFO {
		t.Fatalf("expected RESP_CODE_SELF_INFO, got %v, err %v", frame1, err)
	}

	// Frame 2: Immediately synthesized PUSH_CODE_MSG_WAITING (0x83)
	frame2, err := framing.ReadRadioFrame(conn)
	if err != nil || frame2[0] != framing.PUSH_CODE_MSG_WAITING {
		t.Fatalf("expected PUSH_CODE_MSG_WAITING (0x83), got %v, err %v", frame2, err)
	}
}

func TestPushFanOutAndHarvesterIsolation(t *testing.T) {
	radio, err := mockradio.New()
	if err != nil {
		t.Fatalf("failed to start radio: %v", err)
	}
	defer radio.Close()

	srv, up, ring, harv := setupTestProxy(t, radio)
	defer srv.Close()
	defer up.Close()
	defer ring.Close()
	defer harv.Close()

	// Connect phone and ha
	phoneConn, _ := net.Dial("tcp", srv.ListenerAddr("phone").String())
	defer phoneConn.Close()
	haConn, _ := net.Dial("tcp", srv.ListenerAddr("ha").String())
	defer haConn.Close()

	time.Sleep(30 * time.Millisecond)

	// Radio emits PUSH_CODE_ADVERT (0x80) -> fanned out to both
	advPayload := []byte("new-advert-node")
	_ = radio.EmitPush(framing.PUSH_CODE_ADVERT, advPayload)

	for _, c := range []net.Conn{phoneConn, haConn} {
		_ = c.SetReadDeadline(time.Now().Add(1 * time.Second))
		frame, err := framing.ReadRadioFrame(c)
		if err != nil || frame[0] != framing.PUSH_CODE_ADVERT {
			t.Fatalf("expected PUSH_CODE_ADVERT (0x80), got %v, err %v", frame, err)
		}
		if !bytes.Equal(frame[1:], advPayload) {
			t.Fatalf("payload mismatch")
		}
	}
}

func TestMultiClientE2EConcurrentIntegration(t *testing.T) {
	contacts := make([][]byte, 10)
	for i := range contacts {
		contacts[i] = []byte("Node Contact")
	}

	radio, err := mockradio.New(
		mockradio.WithContactStreamDelay(15*time.Millisecond),
		mockradio.WithContacts(contacts),
	)
	if err != nil {
		t.Fatalf("failed to start radio: %v", err)
	}
	defer radio.Close()

	srv, up, ring, harv := setupTestProxy(t, radio)
	defer srv.Close()
	defer up.Close()
	defer ring.Close()
	defer harv.Close()

	// 1. Connect phone (chat) and ha (operator)
	phoneConn, err := net.Dial("tcp", srv.ListenerAddr("phone").String())
	if err != nil {
		t.Fatalf("phone dial failed: %v", err)
	}
	defer phoneConn.Close()

	haConn, err := net.Dial("tcp", srv.ListenerAddr("ha").String())
	if err != nil {
		t.Fatalf("ha dial failed: %v", err)
	}
	defer haConn.Close()

	time.Sleep(20 * time.Millisecond)

	// 2. HA starts slow CMD_GET_CONTACTS
	if err := framing.WriteClientFrame(haConn, []byte{framing.CMD_GET_CONTACTS}); err != nil {
		t.Fatalf("ha write CMD_GET_CONTACTS failed: %v", err)
	}

	// HA reads RESP_CODE_CONTACTS_START
	frame, err := framing.ReadRadioFrame(haConn)
	if err != nil || frame[0] != framing.RESP_CODE_CONTACTS_START {
		t.Fatalf("ha expected RESP_CODE_CONTACTS_START, got %v, err %v", frame, err)
	}

	// 3. While HA is streaming contacts, Phone sends CMD_APP_START and CMD_DEVICE_QUERY!
	// Because proxy virtualizes them, radio iteration is NOT aborted!
	if err := framing.WriteClientFrame(phoneConn, []byte{framing.CMD_APP_START}); err != nil {
		t.Fatalf("phone write CMD_APP_START failed: %v", err)
	}
	selfInfo, err := framing.ReadRadioFrame(phoneConn)
	if err != nil || selfInfo[0] != framing.RESP_CODE_SELF_INFO {
		t.Fatalf("phone expected RESP_CODE_SELF_INFO, got %v, err %v", selfInfo, err)
	}

	// 4. HA consumes all remaining contact frames without interruption
	contactCount := 0
	for {
		f, err := framing.ReadRadioFrame(haConn)
		if err != nil {
			t.Fatalf("ha read contact stream failed: %v", err)
		}
		if f[0] == framing.RESP_CODE_CONTACT {
			contactCount++
		}
		if f[0] == framing.RESP_CODE_END_OF_CONTACTS {
			break
		}
	}

	if contactCount != 10 {
		t.Fatalf("expected 10 contacts streamed to HA, got %d", contactCount)
	}

	// Radio AbortedStreams MUST remain 0!
	if radio.AbortedStreams() != 0 {
		t.Fatalf("expected 0 aborted streams on radio, got %d", radio.AbortedStreams())
	}

	// Radio EvictedConnections MUST be 0 (proxy maintained exactly one link)!
	if radio.EvictedConnections() != 0 {
		t.Fatalf("expected 0 evicted connections on radio, got %d", radio.EvictedConnections())
	}
}

func TestDrainOnDisconnectThroughProxy(t *testing.T) {
	contacts := make([][]byte, 10)
	for i := range contacts {
		contacts[i] = []byte("Contact")
	}

	radio, err := mockradio.New(
		mockradio.WithContactStreamDelay(15*time.Millisecond),
		mockradio.WithContacts(contacts),
	)
	if err != nil {
		t.Fatalf("failed to start radio: %v", err)
	}
	defer radio.Close()

	srv, up, ring, harv := setupTestProxy(t, radio)
	defer srv.Close()
	defer up.Close()
	defer ring.Close()
	defer harv.Close()

	// Client 1 connects to HA port, starts contacts, and abruptly closes socket
	haConn, err := net.Dial("tcp", srv.ListenerAddr("ha").String())
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	_ = framing.WriteClientFrame(haConn, []byte{framing.CMD_GET_CONTACTS})
	_, _ = framing.ReadRadioFrame(haConn) // read START
	_ = haConn.Close()                    // Abrupt disconnect!

	// Client 2 connects to phone port and sends a command
	phoneConn, err := net.Dial("tcp", srv.ListenerAddr("phone").String())
	if err != nil {
		t.Fatalf("dial phone failed: %v", err)
	}
	defer phoneConn.Close()

	time.Sleep(50 * time.Millisecond)

	// Send CMD_GET_DEVICE_TIME
	if err := framing.WriteClientFrame(phoneConn, []byte{framing.CMD_GET_DEVICE_TIME}); err != nil {
		t.Fatalf("phone write failed: %v", err)
	}
	resp, err := framing.ReadRadioFrame(phoneConn)
	if err != nil || resp[0] != framing.RESP_CODE_OK {
		t.Fatalf("expected RESP_CODE_OK (0), got %v, err %v", resp, err)
	}
}

func TestLoadConfigWithInlineComments(t *testing.T) {
	yamlContent := `
upstream: # radio connection settings
  type: tcp # or "serial"
  address: "192.168.1.50:5000"
  # device: "/dev/ttyACM0"
  # baud_rate: 115200
  reconnect_delay: 2s
  command_timeout: 5s

storage: # persistence configuration
  dir: "/var/lib/meshcore-proxy"
  ring_buffer_capacity: 5000

listeners: # client listener ports
  - name: "phone-chat" # mobile app listener
    role: "chat"
    bind: "0.0.0.0:5000"
    cursor_group: "phone"

  - name: "home-assistant" # home automation integration
    role: "operator"
    bind: "0.0.0.0:5001"
    cursor_group: "ha"

  - name: "metrics-observer" # prometheus exporter
    role: "observer"
    bind: "0.0.0.0:5002"
    cursor_group: "metrics"

  - name: "local-admin" # administration port
    role: "admin"
    bind: "127.0.0.1:5003"
    allow_private_key_export: false
`

	assertConfigFields := func(t *testing.T, cfg *Config, name string) {
		t.Helper()
		if cfg.Upstream.Type != "tcp" {
			t.Errorf("[%s] expected upstream.type 'tcp', got '%s'", name, cfg.Upstream.Type)
		}
		if cfg.Upstream.Address != "192.168.1.50:5000" {
			t.Errorf("[%s] expected upstream.address '192.168.1.50:5000', got '%s'", name, cfg.Upstream.Address)
		}
		if cfg.Upstream.ReconnectDelay != 2*time.Second {
			t.Errorf("[%s] expected reconnect_delay 2s, got %v", name, cfg.Upstream.ReconnectDelay)
		}
		if cfg.Upstream.CommandTimeout != 5*time.Second {
			t.Errorf("[%s] expected command_timeout 5s, got %v", name, cfg.Upstream.CommandTimeout)
		}
		if cfg.Storage.Dir != "/var/lib/meshcore-proxy" {
			t.Errorf("[%s] expected storage.dir '/var/lib/meshcore-proxy', got '%s'", name, cfg.Storage.Dir)
		}
		if cfg.Storage.RingBufferCapacity != 5000 {
			t.Errorf("[%s] expected ring_buffer_capacity 5000, got %d", name, cfg.Storage.RingBufferCapacity)
		}
		if len(cfg.Listeners) != 4 {
			t.Fatalf("[%s] expected 4 listeners, got %d", name, len(cfg.Listeners))
		}

		// Listener 0: phone-chat
		if l := cfg.Listeners[0]; l.Name != "phone-chat" || l.Role != "chat" || l.Bind != "0.0.0.0:5000" || l.CursorGroup != "phone" {
			t.Errorf("[%s] listener 0 mismatch: %+v", name, l)
		}

		// Listener 1: home-assistant
		if l := cfg.Listeners[1]; l.Name != "home-assistant" || l.Role != "operator" || l.Bind != "0.0.0.0:5001" || l.CursorGroup != "ha" {
			t.Errorf("[%s] listener 1 mismatch: %+v", name, l)
		}

		// Listener 2: metrics-observer
		if l := cfg.Listeners[2]; l.Name != "metrics-observer" || l.Role != "observer" || l.Bind != "0.0.0.0:5002" || l.CursorGroup != "metrics" {
			t.Errorf("[%s] listener 2 mismatch: %+v", name, l)
		}

		// Listener 3: local-admin
		if l := cfg.Listeners[3]; l.Name != "local-admin" || l.Role != "admin" || l.Bind != "127.0.0.1:5003" || l.CursorGroup != "local-admin" || l.AllowPrivateKeyExport != false {
			t.Errorf("[%s] listener 3 mismatch: %+v", name, l)
		}
	}

	// Test LoadConfig from temporary file
	tmpFile := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(tmpFile, []byte(yamlContent), 0o600); err != nil {
		t.Fatalf("writing temp config failed: %v", err)
	}

	cfgLoaded, err := LoadConfig(tmpFile)
	if err != nil {
		t.Fatalf("LoadConfig failed: %v", err)
	}
	assertConfigFields(t, cfgLoaded, "LoadConfig")
}

func TestAdvertPathPersistenceBeyond16EntryEvictionAndRestart(t *testing.T) {
	radio, err := mockradio.New()
	if err != nil {
		t.Fatalf("failed to start radio: %v", err)
	}
	defer radio.Close()

	dir := t.TempDir()
	srv, up, ring, harv := setupTestProxyWithDir(t, radio, dir)

	// Inject 20 contact adverts (exceeding mockradio's 16-entry volatile SRAM table)
	pubKeys := make([][32]byte, 20)
	for i := 0; i < 20; i++ {
		for j := range pubKeys[i] {
			pubKeys[i][j] = byte(i + 1)
		}
		pubKeys[i][0] = byte(0xA0 + i)
		path := []byte{byte(0x10 + i), byte(0x50 + i)}
		radio.InjectAdvertWithPath(pubKeys[i], 0x02, path, int8(10+i), int8(-80-i))
	}

	// Wait for proxy PathStore to absorb all 20 adverts
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if srv.PathStore().Count() == 20 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if srv.PathStore().Count() != 20 {
		t.Fatalf("expected 20 cached advert paths, got %d", srv.PathStore().Count())
	}

	// Simulate radio reboot clearing volatile SRAM advert_paths[] table
	radio.ClearAdvertPaths()
	radio.ClearCaptured()

	phoneConn, err := net.Dial("tcp", srv.ListenerAddr("phone").String())
	if err != nil {
		t.Fatalf("dial phone failed: %v", err)
	}

	for i := 0; i < 20; i++ {
		cmd := make([]byte, 34)
		cmd[0] = framing.CMD_GET_ADVERT_PATH
		cmd[1] = 0x00
		copy(cmd[2:], pubKeys[i][:])
		if err := framing.WriteClientFrame(phoneConn, cmd); err != nil {
			t.Fatalf("write CMD_GET_ADVERT_PATH %d failed: %v", i, err)
		}
		_ = phoneConn.SetReadDeadline(time.Now().Add(time.Second))
		resp, err := framing.ReadRadioFrame(phoneConn)
		if err != nil || resp[0] != framing.RESP_CODE_ADVERT_PATH {
			t.Fatalf("contact %d expected RESP_CODE_ADVERT_PATH (22), got %v, err %v", i, resp, err)
		}
		if resp[5] != 0x02 || !bytes.Equal(resp[6:], []byte{byte(0x10 + i), byte(0x50 + i)}) {
			t.Fatalf("contact %d path mismatch: %x", i, resp)
		}
	}
	_ = phoneConn.Close()

	// Verify radio never received CMD_GET_ADVERT_PATH from downstream queries (served from cache)
	for _, op := range radio.ReceivedCommands() {
		if op == framing.CMD_GET_ADVERT_PATH {
			t.Fatal("radio unexpectedly received CMD_GET_ADVERT_PATH on cache hit")
		}
	}

	// Restart proxy against the same storage directory
	_ = srv.Close()
	_ = harv.Close()
	_ = up.Close()
	_ = ring.Close()

	srv2, up2, ring2, harv2 := setupTestProxyWithDir(t, radio, dir)
	defer srv2.Close()
	defer up2.Close()
	defer ring2.Close()
	defer harv2.Close()

	phoneConn2, err := net.Dial("tcp", srv2.ListenerAddr("phone").String())
	if err != nil {
		t.Fatalf("dial phone after restart failed: %v", err)
	}
	defer phoneConn2.Close()

	// Query contact 0 (the oldest evicted one) using 7-byte prefix only
	cmd0 := make([]byte, 9)
	cmd0[0] = framing.CMD_GET_ADVERT_PATH
	cmd0[1] = 0x00
	copy(cmd0[2:], pubKeys[0][:7])
	if err := framing.WriteClientFrame(phoneConn2, cmd0); err != nil {
		t.Fatalf("write CMD_GET_ADVERT_PATH after restart failed: %v", err)
	}
	_ = phoneConn2.SetReadDeadline(time.Now().Add(time.Second))
	resp0, err := framing.ReadRadioFrame(phoneConn2)
	if err != nil || resp0[0] != framing.RESP_CODE_ADVERT_PATH {
		t.Fatalf("expected RESP_CODE_ADVERT_PATH after restart, got %v, err %v", resp0, err)
	}
	if !bytes.Equal(resp0[6:], []byte{0x10, 0x50}) {
		t.Fatalf("reloaded path mismatch: got %x", resp0[6:])
	}

	// Short < 34-byte prefix miss must return ERR_CODE_NOT_FOUND locally without calling upstream
	radio.ClearCaptured()
	missCmd := []byte{framing.CMD_GET_ADVERT_PATH, 0, 0xDE, 0xAD, 0xBE, 0xEF, 0x01, 0x02, 0x03}
	if err := framing.WriteClientFrame(phoneConn2, missCmd); err != nil {
		t.Fatalf("write short miss failed: %v", err)
	}
	missResp, err := framing.ReadRadioFrame(phoneConn2)
	if err != nil || missResp[0] != framing.RESP_CODE_ERR || len(missResp) < 2 || missResp[1] != framing.ERR_CODE_NOT_FOUND {
		t.Fatalf("expected ERR_CODE_NOT_FOUND on <34B cache miss, got %v, err %v", missResp, err)
	}
	for _, op := range radio.ReceivedCommands() {
		if op == framing.CMD_GET_ADVERT_PATH {
			t.Fatal("radio unexpectedly received <34B CMD_GET_ADVERT_PATH on cache miss")
		}
	}
}

func TestOfflineMessagePathReplayAndLiveNoDuplicate(t *testing.T) {
	radio, err := mockradio.New()
	if err != nil {
		t.Fatalf("failed to start radio: %v", err)
	}
	defer radio.Close()

	srv, up, ring, harv := setupTestProxy(t, radio)
	defer srv.Close()
	defer up.Close()
	defer ring.Close()
	defer harv.Close()

	// Connect HA while phone remains offline
	haConn, err := net.Dial("tcp", srv.ListenerAddr("ha").String())
	if err != nil {
		t.Fatalf("dial ha failed: %v", err)
	}
	defer haConn.Close()

	time.Sleep(30 * time.Millisecond)

	// 1. Inject 3-hop flood DM and 0-hop direct DM while HA is live and phone is offline
	radio.QueueIncomingMessageWithPath(false, 18, -82, 0x03, []byte{0xAA, 0xBB, 0xCC}, []byte("hop3-msg"), true)
	radio.QueueIncomingMessageWithPath(false, 32, -60, framing.PathLenDirect, nil, []byte("direct-msg"), true)

	// HA should receive live broadcast 0x88 frames and synthesized 0x83
	liveRXCount := 0
	gotMsgWaiting := false
	_ = haConn.SetReadDeadline(time.Now().Add(2 * time.Second))
	for liveRXCount < 2 || !gotMsgWaiting {
		f, err := framing.ReadRadioFrame(haConn)
		if err != nil {
			t.Fatalf("ha read live frames failed: %v", err)
		}
		if f[0] == framing.PUSH_CODE_LOG_RX_DATA {
			liveRXCount++
		}
		if f[0] == framing.PUSH_CODE_MSG_WAITING {
			gotMsgWaiting = true
		}
	}

	// Wait until harvester commits both messages
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if ring.HeadSeqID() >= 2 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if ring.HeadSeqID() != 2 {
		t.Fatalf("expected 2 harvested messages, got %d", ring.HeadSeqID())
	}

	// When HA syncs, it must NOT receive duplicate 0x88 frames (it was live when they arrived)
	for i := 0; i < 2; i++ {
		if err := framing.WriteClientFrame(haConn, []byte{framing.CMD_SYNC_NEXT_MESSAGE}); err != nil {
			t.Fatalf("ha sync write %d failed: %v", i, err)
		}
		f, err := framing.ReadRadioFrame(haConn)
		if err != nil || f[0] != framing.RESP_CODE_CONTACT_MSG_RECV_V3 {
			t.Fatalf("ha sync %d expected direct RESP_CODE_CONTACT_MSG_RECV_V3 without duplicate 0x88, got %v, err %v", i, f, err)
		}
	}

	// Now phone connects AFTER the messages were already harvested while phone was offline
	phoneConn, err := net.Dial("tcp", srv.ListenerAddr("phone").String())
	if err != nil {
		t.Fatalf("dial phone failed: %v", err)
	}
	defer phoneConn.Close()

	if err := framing.WriteClientFrame(phoneConn, []byte{framing.CMD_APP_START}); err != nil {
		t.Fatalf("phone CMD_APP_START failed: %v", err)
	}
	_ = phoneConn.SetReadDeadline(time.Now().Add(2 * time.Second))
	if f, err := framing.ReadRadioFrame(phoneConn); err != nil || f[0] != framing.RESP_CODE_SELF_INFO {
		t.Fatalf("expected SELF_INFO, got %v, err %v", f, err)
	}
	if f, err := framing.ReadRadioFrame(phoneConn); err != nil || f[0] != framing.PUSH_CODE_MSG_WAITING {
		t.Fatalf("expected PUSH_CODE_MSG_WAITING, got %v, err %v", f, err)
	}

	// Sync message 1: must receive correlated 0x88 with [0xAA, 0xBB, 0xCC] immediately BEFORE 16!
	if err := framing.WriteClientFrame(phoneConn, []byte{framing.CMD_SYNC_NEXT_MESSAGE}); err != nil {
		t.Fatalf("phone sync 1 failed: %v", err)
	}
	rx1, err := framing.ReadRadioFrame(phoneConn)
	if err != nil || rx1[0] != framing.PUSH_CODE_LOG_RX_DATA {
		t.Fatalf("expected replayed 0x88 before msg 1, got %v, err %v", rx1, err)
	}
	pkt1, err := pathspool.ParseLogRxData(rx1)
	if err != nil || !bytes.Equal(pkt1.Path, []byte{0xAA, 0xBB, 0xCC}) {
		t.Fatalf("replayed path mismatch: err=%v path=%x", err, pkt1.Path)
	}
	msg1, err := framing.ReadRadioFrame(phoneConn)
	if err != nil || msg1[0] != framing.RESP_CODE_CONTACT_MSG_RECV_V3 {
		t.Fatalf("expected RESP_CODE_CONTACT_MSG_RECV_V3 after 0x88, got %v, err %v", msg1, err)
	}

	// Sync message 2 (0-hop direct): must receive correlated 0x88 BEFORE 16!
	if err := framing.WriteClientFrame(phoneConn, []byte{framing.CMD_SYNC_NEXT_MESSAGE}); err != nil {
		t.Fatalf("phone sync 2 failed: %v", err)
	}
	rx2, err := framing.ReadRadioFrame(phoneConn)
	if err != nil || rx2[0] != framing.PUSH_CODE_LOG_RX_DATA {
		t.Fatalf("expected replayed 0x88 before msg 2, got %v, err %v", rx2, err)
	}
	pkt2, err := pathspool.ParseLogRxData(rx2)
	if err != nil || pkt2.HashCount != 0 || pkt2.RouteType != framing.ROUTE_TYPE_DIRECT {
		t.Fatalf("expected 0-hop direct rx2, got err=%v pkt=%+v", err, pkt2)
	}
	msg2, err := framing.ReadRadioFrame(phoneConn)
	if err != nil || msg2[0] != framing.RESP_CODE_CONTACT_MSG_RECV_V3 {
		t.Fatalf("expected RESP_CODE_CONTACT_MSG_RECV_V3 for msg 2, got %v, err %v", msg2, err)
	}

	// Sync 3: NO_MORE_MESSAGES
	if err := framing.WriteClientFrame(phoneConn, []byte{framing.CMD_SYNC_NEXT_MESSAGE}); err != nil {
		t.Fatalf("phone sync 3 failed: %v", err)
	}
	noMore, err := framing.ReadRadioFrame(phoneConn)
	if err != nil || noMore[0] != framing.RESP_CODE_NO_MORE_MESSAGES {
		t.Fatalf("expected NO_MORE_MESSAGES, got %v, err %v", noMore, err)
	}
}

func TestSelfTelemetryQuirkAndHandshakeCacheRefresh(t *testing.T) {
	radio, err := mockradio.New()
	if err != nil {
		t.Fatalf("failed to start radio: %v", err)
	}
	defer radio.Close()

	srv, up, ring, harv := setupTestProxy(t, radio)
	defer srv.Close()
	defer up.Close()
	defer ring.Close()
	defer harv.Close()

	adminConn, err := net.Dial("tcp", srv.ListenerAddr("admin").String())
	if err != nil {
		t.Fatalf("dial admin failed: %v", err)
	}
	defer adminConn.Close()

	phoneConn, err := net.Dial("tcp", srv.ListenerAddr("phone").String())
	if err != nil {
		t.Fatalf("dial phone failed: %v", err)
	}
	defer phoneConn.Close()

	time.Sleep(30 * time.Millisecond)

	// 1. 4-byte self-telemetry request returns 0x8B synchronously ONLY to caller (no broadcast leak)
	if err := framing.WriteClientFrame(adminConn, []byte{framing.CMD_SEND_TELEMETRY_REQ, 0, 0, 0}); err != nil {
		t.Fatalf("write self-telemetry failed: %v", err)
	}
	_ = adminConn.SetReadDeadline(time.Now().Add(time.Second))
	telemResp, err := framing.ReadRadioFrame(adminConn)
	if err != nil || telemResp[0] != framing.PUSH_CODE_TELEMETRY_RESPONSE {
		t.Fatalf("expected synchronous 0x8B reply, got %v, err %v", telemResp, err)
	}

	_ = phoneConn.SetReadDeadline(time.Now().Add(80 * time.Millisecond))
	if extra, err := framing.ReadRadioFrame(phoneConn); err == nil {
		t.Fatalf("phone unexpectedly received broadcast of self-telemetry 0x8B: %v", extra)
	}

	// 2. CMD_SET_ADVERT_NAME refreshes cached SELF_INFO
	if err := framing.WriteClientFrame(adminConn, append([]byte{framing.CMD_SET_ADVERT_NAME}, []byte("MeshNode-Alpha")...)); err != nil {
		t.Fatalf("write CMD_SET_ADVERT_NAME failed: %v", err)
	}
	okResp, err := framing.ReadRadioFrame(adminConn)
	if err != nil || okResp[0] != framing.RESP_CODE_OK {
		t.Fatalf("expected RESP_CODE_OK, got %v, err %v", okResp, err)
	}

	if err := framing.WriteClientFrame(phoneConn, []byte{framing.CMD_APP_START}); err != nil {
		t.Fatalf("write CMD_APP_START failed: %v", err)
	}
	_ = phoneConn.SetReadDeadline(time.Now().Add(time.Second))
	selfInfo, err := framing.ReadRadioFrame(phoneConn)
	if err != nil || selfInfo[0] != framing.RESP_CODE_SELF_INFO {
		t.Fatalf("expected RESP_CODE_SELF_INFO, got %v, err %v", selfInfo, err)
	}
	if !bytes.Contains(selfInfo, []byte("MeshNode-Alpha")) {
		t.Fatalf("expected refreshed SELF_INFO to contain 'MeshNode-Alpha', got %q", selfInfo)
	}
}

func TestStalledClientEvictionDoesNotBlockHealthyClients(t *testing.T) {
	radio, err := mockradio.New()
	if err != nil {
		t.Fatalf("failed to start radio: %v", err)
	}
	defer radio.Close()

	srv, up, ring, harv := setupTestProxyWithDir(t, radio, t.TempDir(), WithWriteTimeout(40*time.Millisecond))
	defer srv.Close()
	defer up.Close()
	defer ring.Close()
	defer harv.Close()

	// Use an unbuffered net.Pipe for the stalled client so writes block deterministically
	// without depending on Linux loopback TCP autotuning buffer sizes.
	stalledSrvSide, stalledCliSide := net.Pipe()
	defer stalledCliSide.Close()

	sessCtx, sessCancel := context.WithCancel(srv.ctx)
	stalledSess := newSession(srv.nextSessID.Add(1), srv, stalledSrvSide, ListenerConfig{
		Name:        "stalled-phone",
		Role:        RoleChat,
		CursorGroup: "phone",
	}, sessCtx, sessCancel)
	srv.addSession(stalledSess)
	srv.wg.Add(1)
	go func() {
		defer srv.wg.Done()
		stalledSess.serve()
	}()

	healthyConn, err := net.Dial("tcp", srv.ListenerAddr("ha").String())
	if err != nil {
		t.Fatalf("dial healthy failed: %v", err)
	}
	defer healthyConn.Close()

	time.Sleep(30 * time.Millisecond)

	// Drain healthyConn concurrently
	healthyGot := make(chan int, 1)
	go func() {
		_ = healthyConn.SetReadDeadline(time.Now().Add(3 * time.Second))
		got := 0
		for {
			f, err := framing.ReadRadioFrame(healthyConn)
			if err != nil {
				break
			}
			if f[0] == framing.PUSH_CODE_RAW_DATA {
				got++
			}
			if got >= 10 {
				break
			}
		}
		healthyGot <- got
	}()

	// Emit 10 push frames; stalled client blocks on first frame and is evicted after 40ms write deadline
	for i := 0; i < 10; i++ {
		_ = radio.EmitPush(framing.PUSH_CODE_RAW_DATA, []byte{byte(i), 0x42})
	}

	select {
	case got := <-healthyGot:
		if got < 10 {
			t.Fatalf("healthy client only received %d pushes", got)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for healthy client to receive pushes")
	}

	// Wait for stalled session to hit write deadline and evict itself
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if srv.ActiveSessions() == 1 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if srv.ActiveSessions() != 1 {
		t.Fatalf("expected stalled session to be evicted leaving 1 active session, got %d", srv.ActiveSessions())
	}
}

func TestLoadConfigLoggingAndMetrics(t *testing.T) {
	yamlContent := `
upstream:
  address: "10.0.0.10:5000"

storage:
  dir: "/data"

logging: # structured logging settings
  level: "debug"
  format: "text"

metrics: # prometheus HTTP server
  bind: "0.0.0.0:9091"

listeners:
  - name: "phone-chat"
    role: "chat"
    bind: "0.0.0.0:5000"
    cursor_group: "phone"
`
	tmpFile := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(tmpFile, []byte(yamlContent), 0o600); err != nil {
		t.Fatalf("writing config failed: %v", err)
	}
	cfgLoaded, err := LoadConfig(tmpFile)
	if err != nil {
		t.Fatalf("LoadConfig failed: %v", err)
	}
	if cfgLoaded.Logging.Level != "debug" || cfgLoaded.Logging.Format != "text" || cfgLoaded.Metrics.Bind != "0.0.0.0:9091" {
		t.Fatalf("unexpected loaded config: logging=%+v metrics=%+v", cfgLoaded.Logging, cfgLoaded.Metrics)
	}

	// Partial YAML without logging/metrics preserves logging defaults and keeps metrics opt-in.
	partialFile := filepath.Join(t.TempDir(), "partial.yaml")
	if err := os.WriteFile(partialFile, []byte("upstream:\n  address: \"127.0.0.1:5000\"\nlisteners:\n  - name: main\n    bind: \"127.0.0.1:0\"\n"), 0o600); err != nil {
		t.Fatalf("writing partial config failed: %v", err)
	}
	cfgPartial, err := LoadConfig(partialFile)
	if err != nil {
		t.Fatalf("LoadConfig partial failed: %v", err)
	}
	if cfgPartial.Logging.Level != "info" || cfgPartial.Logging.Format != "json" || cfgPartial.Metrics.Bind != "" || cfgPartial.Metrics.Disabled {
		t.Fatalf("unexpected partial defaults: logging=%+v metrics=%+v", cfgPartial.Logging, cfgPartial.Metrics)
	}
}

func TestMetricsAndHealthEndpointsE2E(t *testing.T) {
	radio, err := mockradio.New()
	if err != nil {
		t.Fatalf("failed to start radio: %v", err)
	}
	defer radio.Close()

	dir := t.TempDir()
	ring, err := buffer.NewRingBuffer(dir, 100)
	if err != nil {
		t.Fatalf("failed to create ring: %v", err)
	}
	defer ring.Close()

	reg := metrics.NewRegistry()
	var proxyRef atomic.Pointer[Server]
	var harvRef atomic.Pointer[buffer.Harvester]

	up := upstream.New(radio.Addr().String(),
		upstream.WithReconnectDelay(50*time.Millisecond),
		upstream.WithMetrics(reg),
		upstream.WithOnPush(func(payload []byte) {
			if srv := proxyRef.Load(); srv != nil {
				srv.HandleUpstreamPush(payload)
			}
		}),
		upstream.WithOnConnected(func() {
			if h := harvRef.Load(); h != nil {
				h.Trigger()
			}
		}),
	)
	defer up.Close()

	harv := buffer.NewHarvester(up, ring,
		buffer.WithMetrics(reg),
		buffer.WithOnMessagesAvailable(func() {
			if srv := proxyRef.Load(); srv != nil {
				srv.NotifyClientsWithUnread()
			}
		}),
	)
	harvRef.Store(harv)
	defer harv.Close()

	cfg := &Config{
		Listeners: []ListenerConfig{
			{Name: "phone", Role: RoleChat, Bind: "127.0.0.1:0", CursorGroup: "phone"},
			{Name: "metrics", Role: RoleObserver, Bind: "127.0.0.1:0", CursorGroup: "metrics"},
		},
	}
	srv, err := NewServer(cfg, up, ring, harv, WithMetrics(reg))
	if err != nil {
		t.Fatalf("NewServer failed: %v", err)
	}
	proxyRef.Store(srv)
	defer srv.Close()

	metricsSrv, err := metrics.NewServer("127.0.0.1:0", reg, srv.Snapshot)
	if err != nil {
		t.Fatalf("metrics.NewServer failed: %v", err)
	}
	defer metricsSrv.Close()

	// Wait for upstream handshake
	for i := 0; i < 40; i++ {
		if up.Connected() {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if !up.Connected() {
		t.Fatal("upstream failed to connect")
	}

	// 1. Inject an advert with path so PathStore caches 1 contact and RF packet counter increments.
	var pubKey [32]byte
	pubKey[0] = 0xAA
	pubKey[1] = 0xBB
	radio.InjectAdvertWithPath(pubKey, 0x02, []byte{0x11, 0x22}, 14, -75)

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if srv.PathStore().Count() == 1 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if srv.PathStore().Count() != 1 {
		t.Fatalf("expected 1 cached path, got %d", srv.PathStore().Count())
	}

	// 2. Connect phone client, test permitted CMD_GET_DEVICE_TIME, advert hit, and advert miss.
	phoneConn, err := net.Dial("tcp", srv.ListenerAddr("phone").String())
	if err != nil {
		t.Fatalf("dial phone failed: %v", err)
	}
	defer phoneConn.Close()

	if err := framing.WriteClientFrame(phoneConn, []byte{framing.CMD_GET_DEVICE_TIME}); err != nil {
		t.Fatalf("write CMD_GET_DEVICE_TIME failed: %v", err)
	}
	if resp, err := framing.ReadRadioFrame(phoneConn); err != nil || resp[0] != framing.RESP_CODE_OK {
		t.Fatalf("expected RESP_CODE_OK, got %v, err %v", resp, err)
	}

	hitCmd := make([]byte, 9)
	hitCmd[0] = framing.CMD_GET_ADVERT_PATH
	copy(hitCmd[2:], pubKey[:7])
	_ = framing.WriteClientFrame(phoneConn, hitCmd)
	if resp, err := framing.ReadRadioFrame(phoneConn); err != nil || resp[0] != framing.RESP_CODE_ADVERT_PATH {
		t.Fatalf("expected advert path hit, got %v, err %v", resp, err)
	}

	missCmd := []byte{framing.CMD_GET_ADVERT_PATH, 0, 0xDE, 0xAD, 0xBE, 0xEF, 0x01, 0x02, 0x03}
	_ = framing.WriteClientFrame(phoneConn, missCmd)
	if resp, err := framing.ReadRadioFrame(phoneConn); err != nil || resp[0] != framing.RESP_CODE_ERR {
		t.Fatalf("expected advert path miss ERR, got %v, err %v", resp, err)
	}

	// 3. Connect observer and trigger an RBAC denial.
	obsConn, err := net.Dial("tcp", srv.ListenerAddr("metrics").String())
	if err != nil {
		t.Fatalf("dial observer failed: %v", err)
	}
	defer obsConn.Close()
	_ = framing.WriteClientFrame(obsConn, []byte{framing.CMD_SEND_TXT_MSG, 0x01, 'X'})
	if resp, err := framing.ReadRadioFrame(obsConn); err != nil || resp[0] != framing.RESP_CODE_DISABLED {
		t.Fatalf("expected RESP_CODE_DISABLED, got %v, err %v", resp, err)
	}

	// 4. Queue an incoming message so Harvester commits seq_id=1 and phone cursor lags by 1.
	radio.QueueIncomingMessageWithPath(false, 20, -70, 0x01, []byte{0x11}, []byte("hello-metrics"), true)
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if ring.HeadSeqID() >= 1 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if ring.HeadSeqID() != 1 {
		t.Fatalf("expected ring buffer head 1, got %d", ring.HeadSeqID())
	}

	baseURL := "http://" + metricsSrv.Addr().String()

	// Verify /metrics
	resp, err := http.Get(baseURL + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics failed: %v", err)
	}
	bodyBytes, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	metricsText := string(bodyBytes)

	expectedMetrics := []string{
		"meshcore_upstream_connected 1\n",
		"meshcore_ring_buffer_head_seq_id 1\n",
		"meshcore_ring_buffer_oldest_seq_id 1\n",
		"meshcore_ring_buffer_size 1\n",
		`meshcore_cursor_unread_messages{cursor_group="phone"} 1`,
		"meshcore_path_store_contacts 1\n",
		`meshcore_advert_path_queries_total{result="hit"} 1`,
		`meshcore_advert_path_queries_total{result="miss"} 1`,
		`meshcore_rf_packets_total{route_type="flood",payload_type="advert"} 1`,
		`meshcore_rf_packets_total{route_type="flood",payload_type="txt_msg"} 1`,
		`meshcore_push_frames_total{opcode="0x83"} 1`,
		`meshcore_push_frames_total{opcode="0x88"} 2`,
		`meshcore_downstream_active_sessions{listener="phone",role="chat"} 1`,
		`meshcore_downstream_commands_total{listener="metrics",role="observer",action="deny"} 1`,
		`meshcore_upstream_commands_total{opcode="5",status="ok"} 1`,
		`meshcore_harvested_messages_total{type="direct"} 1`,
		`meshcore_harvested_messages_total{type="channel"} 0`,
	}
	for _, want := range expectedMetrics {
		if !strings.Contains(metricsText, want) {
			t.Errorf("expected /metrics to contain %q\nFull output:\n%s", want, metricsText)
		}
	}

	// Verify /healthz and /readyz while connected
	hResp, err := http.Get(baseURL + "/healthz")
	if err != nil {
		t.Fatalf("GET /healthz failed: %v", err)
	}
	hBody, _ := io.ReadAll(hResp.Body)
	_ = hResp.Body.Close()
	if hResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on /healthz, got %d", hResp.StatusCode)
	}
	var hr metrics.HealthResponse
	if err := json.Unmarshal(hBody, &hr); err != nil {
		t.Fatalf("invalid /healthz JSON: %v", err)
	}
	if !hr.UpstreamConnected || hr.RingBufferHead != 1 || hr.CachedPaths != 1 {
		t.Fatalf("unexpected /healthz JSON: %+v", hr)
	}

	rResp, err := http.Get(baseURL + "/readyz")
	if err != nil {
		t.Fatalf("GET /readyz failed: %v", err)
	}
	_, _ = io.Copy(io.Discard, rResp.Body)
	_ = rResp.Body.Close()
	if rResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on /readyz, got %d", rResp.StatusCode)
	}

	// Disconnect radio -> /readyz must flip to 503 while /healthz stays 200
	_ = radio.Close()
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if !up.Connected() {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if up.Connected() {
		t.Fatal("expected upstream to report disconnected after radio.Close()")
	}

	rResp2, err := http.Get(baseURL + "/readyz")
	if err != nil {
		t.Fatalf("GET /readyz after disconnect failed: %v", err)
	}
	_, _ = io.Copy(io.Discard, rResp2.Body)
	_ = rResp2.Body.Close()
	if rResp2.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 on /readyz after disconnect, got %d", rResp2.StatusCode)
	}

	hResp2, err := http.Get(baseURL + "/healthz")
	if err != nil {
		t.Fatalf("GET /healthz after disconnect failed: %v", err)
	}
	_, _ = io.Copy(io.Discard, hResp2.Body)
	_ = hResp2.Body.Close()
	if hResp2.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on /healthz after disconnect, got %d", hResp2.StatusCode)
	}
}

func TestLoadConfigStrictValidation(t *testing.T) {
	const validListener = "listeners:\n  - name: a\n    role: chat\n    bind: \"127.0.0.1:5000\"\n"
	tests := []struct {
		name    string
		yaml    string
		wantErr string
	}{
		{"valid", "upstream:\n  address: \"1.2.3.4:5000\"\n" + validListener, ""},
		{"unknown top-level key", "upstrem:\n  address: x\n" + validListener, "upstrem"},
		{"unknown listener key", "listeners:\n  - name: a\n    bind: \"127.0.0.1:5000\"\n    rol: chat\n", "rol"},
		{"serial unsupported", "upstream:\n  type: serial\n" + validListener, "upstream.type"},
		{"no listeners", "upstream:\n  address: \"1.2.3.4:5000\"\n", "at least one listener"},
		{"unknown role", "listeners:\n  - name: a\n    role: adming\n    bind: \"127.0.0.1:5000\"\n", "unknown role"},
		{"duplicate name", "listeners:\n  - name: a\n    bind: \"127.0.0.1:5000\"\n  - name: a\n    bind: \"127.0.0.1:5001\"\n", "duplicate listener name"},
		{"duplicate bind", "listeners:\n  - name: a\n    bind: \"127.0.0.1:5000\"\n  - name: b\n    bind: \"127.0.0.1:5000\"\n", "duplicate listener bind"},
		{"empty bind", "listeners:\n  - name: a\n", "bind must not be empty"},
		{"bad log level", "logging:\n  level: loud\n" + validListener, "logging.level"},
		{"bad log format", "logging:\n  format: xml\n" + validListener, "logging.format"},
		{"malformed yaml", "listeners: [unterminated\n", "parsing yaml"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.yaml")
			if err := os.WriteFile(path, []byte(tc.yaml), 0o600); err != nil {
				t.Fatal(err)
			}
			_, err := LoadConfig(path)
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("expected valid config, got %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("expected error containing %q, got %v", tc.wantErr, err)
			}
		})
	}
}

func TestChannelSecretsRequireChatRole(t *testing.T) {
	cases := map[string]Action{
		RoleObserver: ActionDenied,
		RoleChat:     ActionPermitted,
		RoleOperator: ActionPermitted,
		RoleAdmin:    ActionPermitted,
	}
	for role, want := range cases {
		if got := EvaluateOpcode(role, framing.CMD_GET_CHANNEL, false, false); got != want {
			t.Errorf("role %s: CMD_GET_CHANNEL action = %v, want %v", role, got, want)
		}
	}
}

func TestAdvertPathHarvestIsBounded(t *testing.T) {
	// With the harvest budget exhausted, a trigger must be dropped without spawning a goroutine
	// or touching the upstream (nil here would panic if it were used).
	s := &Server{advertSem: make(chan struct{}, 1)}
	s.advertSem <- struct{}{}
	s.spawnAdvertPathHarvest(make([]byte, 32))
	s.wg.Wait()
	if len(s.advertSem) != 1 {
		t.Fatalf("expected harvest slot to remain held by the in-flight query, got %d", len(s.advertSem))
	}
}

type syncLogBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncLogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestDownstreamDisconnectReasonsAndMetrics(t *testing.T) {
	var logBuf syncLogBuffer
	prevLogger := slog.Default()
	slog.SetDefault(metrics.NewLogger("info", "json", &logBuf))
	defer slog.SetDefault(prevLogger)

	radio, err := mockradio.New()
	if err != nil {
		t.Fatalf("failed to start radio: %v", err)
	}
	defer radio.Close()

	reg := metrics.NewRegistry()
	srv, up, ring, harv := setupTestProxyWithDir(t, radio, t.TempDir(),
		WithMetrics(reg),
		WithWriteTimeout(25*time.Millisecond),
	)
	defer srv.Close()
	defer up.Close()
	defer ring.Close()
	defer harv.Close()

	waitSessionsZero := func(label string) {
		t.Helper()
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if srv.ActiveSessions() == 0 {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatalf("%s: timed out waiting for ActiveSessions() == 0, got %d", label, srv.ActiveSessions())
	}

	// 1. Clean client EOF over TCP
	tcpConn, err := net.Dial("tcp", srv.ListenerAddr("phone").String())
	if err != nil {
		t.Fatalf("dial phone failed: %v", err)
	}
	if err := framing.WriteClientFrame(tcpConn, []byte{framing.CMD_DEVICE_QUERY, 3}); err != nil {
		t.Fatalf("write failed: %v", err)
	}
	if _, err := framing.ReadRadioFrame(tcpConn); err != nil {
		t.Fatalf("read failed: %v", err)
	}
	_ = tcpConn.Close()
	waitSessionsZero("eof")

	// 2. Write deadline timeout using an unread unbuffered net.Pipe
	pipeSrv1, pipeCli1 := net.Pipe()
	defer pipeCli1.Close()
	sessCtx1, sessCancel1 := context.WithCancel(srv.ctx)
	sess1 := newSession(srv.nextSessID.Add(1), srv, pipeSrv1, ListenerConfig{
		Name:        "phone",
		Role:        RoleChat,
		CursorGroup: "phone",
	}, sessCtx1, sessCancel1)
	srv.addSession(sess1)
	srv.wg.Add(1)
	go func() {
		defer srv.wg.Done()
		sess1.serve()
	}()
	sess1.EnqueuePush([]byte{framing.PUSH_CODE_ADVERT, 0x01})
	waitSessionsZero("write_timeout")

	// 3. Push queue overflow eviction on a stalled session
	pipeSrv2, pipeCli2 := net.Pipe()
	defer pipeCli2.Close()
	sessCtx2, sessCancel2 := context.WithCancel(srv.ctx)
	sess2 := newSession(srv.nextSessID.Add(1), srv, pipeSrv2, ListenerConfig{
		Name:        "ha",
		Role:        RoleOperator,
		CursorGroup: "ha",
	}, sessCtx2, sessCancel2)
	sess2.writeTimeout = 5 * time.Second
	srv.addSession(sess2)
	srv.wg.Add(1)
	go func() {
		defer srv.wg.Done()
		sess2.serve()
	}()
	for i := 0; i < 80; i++ {
		sess2.EnqueuePush([]byte{framing.PUSH_CODE_ADVERT, byte(i)})
	}
	waitSessionsZero("push_queue_overflow")

	// 4. Client read error (invalid frame prefix)
	errConn, err := net.Dial("tcp", srv.ListenerAddr("metrics").String())
	if err != nil {
		t.Fatalf("dial metrics failed: %v", err)
	}
	if _, err := errConn.Write([]byte{'X'}); err != nil {
		t.Fatalf("write invalid prefix failed: %v", err)
	}
	_ = errConn.Close()
	waitSessionsZero("read_error")

	// 5. Server shutdown disconnects active client with reason=shutdown
	shutConn, err := net.Dial("tcp", srv.ListenerAddr("phone").String())
	if err != nil {
		t.Fatalf("dial phone for shutdown failed: %v", err)
	}
	defer shutConn.Close()
	if err := framing.WriteClientFrame(shutConn, []byte{framing.CMD_DEVICE_QUERY, 3}); err != nil {
		t.Fatalf("write failed: %v", err)
	}
	if _, err := framing.ReadRadioFrame(shutConn); err != nil {
		t.Fatalf("read failed: %v", err)
	}
	if err := srv.Close(); err != nil {
		t.Fatalf("srv.Close failed: %v", err)
	}
	waitSessionsZero("shutdown")

	// Verify Prometheus counter series
	var promBuf bytes.Buffer
	if err := reg.WritePrometheus(&promBuf, srv.Snapshot()); err != nil {
		t.Fatalf("WritePrometheus failed: %v", err)
	}
	promOut := promBuf.String()
	wantMetrics := []string{
		`meshcore_downstream_disconnects_total{listener="phone",reason="eof"} 1`,
		`meshcore_downstream_disconnects_total{listener="phone",reason="write_timeout"} 1`,
		`meshcore_downstream_disconnects_total{listener="ha",reason="push_queue_overflow"} 1`,
		`meshcore_downstream_disconnects_total{listener="metrics",reason="read_error"} 1`,
		`meshcore_downstream_disconnects_total{listener="phone",reason="shutdown"} 1`,
	}
	for _, want := range wantMetrics {
		if !strings.Contains(promOut, want) {
			t.Errorf("expected /metrics to contain %q\nOutput:\n%s", want, promOut)
		}
	}

	// Verify structured JSON disconnect logs contain root-cause reason (and error for write_timeout/read_error)
	logs := logBuf.String()
	var sawEOF, sawTimeoutWithErr, sawOverflow, sawReadErrWithErr, sawShutdown bool
	for _, line := range strings.Split(strings.TrimSpace(logs), "\n") {
		if line == "" {
			continue
		}
		var rec map[string]any
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			continue
		}
		if rec["msg"] != "downstream client disconnected" {
			continue
		}
		switch rec["reason"] {
		case "eof":
			sawEOF = true
		case "write_timeout":
			if errStr, _ := rec["error"].(string); errStr != "" {
				sawTimeoutWithErr = true
			}
		case "push_queue_overflow":
			sawOverflow = true
		case "read_error":
			if errStr, _ := rec["error"].(string); errStr != "" {
				sawReadErrWithErr = true
			}
		case "shutdown":
			sawShutdown = true
		}
	}
	if !sawEOF || !sawTimeoutWithErr || !sawOverflow || !sawReadErrWithErr || !sawShutdown {
		t.Fatalf("missing expected disconnect log fields (eof=%v write_timeout_with_err=%v push_queue_overflow=%v read_error_with_err=%v shutdown=%v)\nLogs:\n%s",
			sawEOF, sawTimeoutWithErr, sawOverflow, sawReadErrWithErr, sawShutdown, logs)
	}
}

func TestChannelHashObservabilityAndLiveSetChannelE2E(t *testing.T) {
	pubSecretBytes, err := hex.DecodeString("8b3387e9c5cdea6ac9e5edbaa115cd72")
	if err != nil {
		t.Fatal(err)
	}
	var pubSecret [16]byte
	copy(pubSecret[:], pubSecretBytes)
	pubHash := sha256.Sum256(pubSecret[:])[0]

	var customSecret [16]byte
	for i := range customSecret {
		customSecret[i] = byte(0xA0 + i)
	}
	customHash := sha256.Sum256(customSecret[:])[0]
	if customHash == pubHash {
		customSecret[0] ^= 0x01
		customHash = sha256.Sum256(customSecret[:])[0]
	}

	radio, err := mockradio.New(mockradio.WithChannel(0, "Public", pubSecret))
	if err != nil {
		t.Fatalf("failed to start radio: %v", err)
	}
	defer radio.Close()

	dir := t.TempDir()
	ring, err := buffer.NewRingBuffer(dir, 100)
	if err != nil {
		t.Fatalf("failed to create ring: %v", err)
	}
	defer ring.Close()

	reg := metrics.NewRegistry()
	var proxyRef atomic.Pointer[Server]
	var harvRef atomic.Pointer[buffer.Harvester]

	up := upstream.New(radio.Addr().String(),
		upstream.WithReconnectDelay(50*time.Millisecond),
		upstream.WithMetrics(reg),
		upstream.WithOnPush(func(payload []byte) {
			if srv := proxyRef.Load(); srv != nil {
				srv.HandleUpstreamPush(payload)
			}
		}),
		upstream.WithOnConnected(func() {
			if h := harvRef.Load(); h != nil {
				h.Trigger()
			}
		}),
	)
	defer up.Close()

	harv := buffer.NewHarvester(up, ring,
		buffer.WithMetrics(reg),
		buffer.WithSweepInterval(0),
	)
	harvRef.Store(harv)
	defer harv.Close()

	cfg := &Config{
		Listeners: []ListenerConfig{
			{Name: "ha", Role: RoleOperator, Bind: "127.0.0.1:0", CursorGroup: "ha"},
		},
	}
	srv, err := NewServer(cfg, up, ring, harv, WithMetrics(reg))
	if err != nil {
		t.Fatalf("NewServer failed: %v", err)
	}
	proxyRef.Store(srv)
	defer srv.Close()

	for i := 0; i < 60 && !up.Connected(); i++ {
		time.Sleep(15 * time.Millisecond)
	}
	if !up.Connected() {
		t.Fatal("upstream never connected")
	}

	// 1. Known GRP_TXT packet (Public hash) + harvested channel message
	radio.QueueIncomingMessageWithPath(true, 16, -75, 0x01, []byte{0xAA}, []byte{pubHash, 0x12, 0x34, 0x56}, true)
	// 2. Unknown GRP_DATA packet (customHash not yet configured)
	grpDataHeader := (framing.PAYLOAD_TYPE_GRP_DATA << 2) | framing.ROUTE_TYPE_FLOOD
	_ = radio.EmitPush(framing.PUSH_CODE_LOG_RX_DATA, []byte{10, 0xB0, grpDataHeader, 0x01, 0xBB, customHash, 0xDE, 0xAD})
	// 3. Direct TXT_MSG packet + harvested direct message (must not affect RF channel packet counters)
	radio.QueueIncomingMessageWithPath(false, 20, -68, framing.PathLenDirect, nil, []byte("direct-body"), true)

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if ring.HeadSeqID() >= 2 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if ring.HeadSeqID() != 2 {
		t.Fatalf("expected 2 harvested messages, got %d", ring.HeadSeqID())
	}

	scrape := func() string {
		var b bytes.Buffer
		if err := reg.WritePrometheus(&b, srv.Snapshot()); err != nil {
			t.Fatal(err)
		}
		return b.String()
	}

	// Poll briefly in case pushCh delivery of standalone 0x88 is still in flight
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		out := scrape()
		if strings.Contains(out, `meshcore_rf_channel_packets_total{status="known"} 1`) &&
			strings.Contains(out, `meshcore_rf_channel_packets_total{status="unknown"} 1`) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	out := scrape()
	for _, want := range []string{
		`meshcore_rf_channel_packets_total{status="known"} 1`,
		`meshcore_rf_channel_packets_total{status="unknown"} 1`,
		`meshcore_rf_distinct_channel_hashes{status="known"} 1`,
		`meshcore_rf_distinct_channel_hashes{status="unknown"} 1`,
		`meshcore_harvested_messages_total{type="channel"} 1`,
		`meshcore_harvested_messages_total{type="direct"} 1`,
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("before CMD_SET_CHANNEL expected %q in:\n%s", want, out)
		}
	}

	// 4. Add custom channel via downstream CMD_SET_CHANNEL on operator listener -> live reclassification!
	haConn, err := net.Dial("tcp", srv.ListenerAddr("ha").String())
	if err != nil {
		t.Fatalf("dial ha failed: %v", err)
	}
	defer haConn.Close()

	setCmd := make([]byte, 50)
	setCmd[0] = framing.CMD_SET_CHANNEL
	setCmd[1] = 1
	copy(setCmd[2:34], "#team")
	copy(setCmd[34:50], customSecret[:])
	if err := framing.WriteClientFrame(haConn, setCmd); err != nil {
		t.Fatalf("write CMD_SET_CHANNEL failed: %v", err)
	}
	setResp, err := framing.ReadRadioFrame(haConn)
	if err != nil || setResp[0] != framing.RESP_CODE_OK {
		t.Fatalf("expected RESP_CODE_OK, got %v err=%v", setResp, err)
	}

	// Emit another 0x88 GRP_DATA frame for customHash; should now classify as known!
	_ = radio.EmitPush(framing.PUSH_CODE_LOG_RX_DATA, []byte{14, 0xB2, grpDataHeader, 0x01, 0xCC, customHash, 0xBE, 0xEF})

	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		out = scrape()
		if strings.Contains(out, `meshcore_rf_channel_packets_total{status="known"} 2`) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	for _, want := range []string{
		`meshcore_rf_channel_packets_total{status="known"} 2`,
		`meshcore_rf_channel_packets_total{status="unknown"} 1`,
		`meshcore_rf_distinct_channel_hashes{status="known"} 2`,
		`meshcore_rf_distinct_channel_hashes{status="unknown"} 0`,
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("after CMD_SET_CHANNEL expected %q in:\n%s", want, out)
		}
	}
}

func TestLoadConfigMilestone5ValidationAndDefaults(t *testing.T) {
	const base = "upstream:\n  address: \"127.0.0.1:5000\"\n"
	tests := []struct {
		name    string
		yaml    string
		wantErr string
	}{
		{
			name: "valid defaults",
			yaml: base + "listeners:\n  - name: phone\n    role: chat\n    bind: \"127.0.0.1:5000\"\n",
		},
		{
			name: "valid echo and dedup",
			yaml: base + "storage:\n  dedup_window: 30s\nlisteners:\n  - name: phone\n    role: chat\n    bind: \"127.0.0.1:5000\"\n    echo_outbound: channels\n    deferred_cursor_ack: false\n  - name: laptop\n    role: chat\n    bind: \"127.0.0.1:5001\"\n    echo_outbound: all\n",
		},
		{
			name:    "invalid echo_outbound",
			yaml:    base + "listeners:\n  - name: phone\n    bind: \"127.0.0.1:5000\"\n    echo_outbound: dm_only\n",
			wantErr: "invalid echo_outbound",
		},
		{
			name:    "invalid dedup_window syntax",
			yaml:    base + "storage:\n  dedup_window: forever\nlisteners:\n  - name: phone\n    bind: \"127.0.0.1:5000\"\n",
			wantErr: "storage.dedup_window",
		},
		{
			name:    "negative dedup_window",
			yaml:    base + "storage:\n  dedup_window: -5s\nlisteners:\n  - name: phone\n    bind: \"127.0.0.1:5000\"\n",
			wantErr: "must not be negative",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			p := filepath.Join(t.TempDir(), "config.yaml")
			if err := os.WriteFile(p, []byte(tc.yaml), 0o600); err != nil {
				t.Fatal(err)
			}
			cfg, err := LoadConfig(p)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("expected error containing %q, got %v", tc.wantErr, err)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if tc.name == "valid defaults" {
				if cfg.Listeners[0].EchoOutbound != EchoOutboundNone {
					t.Fatalf("expected default EchoOutbound 'none', got %q", cfg.Listeners[0].EchoOutbound)
				}
				if !cfg.Listeners[0].ShouldDeferCursorAck() {
					t.Fatal("expected default DeferredCursorAck true")
				}
				if cfg.Storage.ParsedDedupWindow() != 0 {
					t.Fatalf("expected default dedup_window 0, got %v", cfg.Storage.ParsedDedupWindow())
				}
			}
			if tc.name == "valid echo and dedup" {
				if cfg.Storage.ParsedDedupWindow() != 30*time.Second {
					t.Fatalf("expected dedup_window 30s, got %v", cfg.Storage.ParsedDedupWindow())
				}
				if cfg.Listeners[0].ShouldDeferCursorAck() {
					t.Fatal("expected listener 0 DeferredCursorAck false")
				}
				if !cfg.Listeners[1].ShouldDeferCursorAck() {
					t.Fatal("expected listener 1 DeferredCursorAck default true")
				}
			}
		})
	}
}

func setupM5Proxy(t *testing.T, radio *mockradio.Server, listeners []ListenerConfig, dedupWindow time.Duration) (*Server, *upstream.Client, *buffer.RingBuffer, *buffer.Harvester, *metrics.Registry) {
	t.Helper()
	ring, err := buffer.NewRingBuffer(t.TempDir(), 200)
	if err != nil {
		t.Fatalf("NewRingBuffer failed: %v", err)
	}
	reg := metrics.NewRegistry()
	var proxyRef atomic.Pointer[Server]
	var harvRef atomic.Pointer[buffer.Harvester]

	up := upstream.New(radio.Addr().String(),
		upstream.WithReconnectDelay(50*time.Millisecond),
		upstream.WithMetrics(reg),
		upstream.WithOnPush(func(payload []byte) {
			if srv := proxyRef.Load(); srv != nil {
				srv.HandleUpstreamPush(payload)
			}
		}),
		upstream.WithOnConnected(func() {
			if h := harvRef.Load(); h != nil {
				h.Trigger()
			}
		}),
	)

	harv := buffer.NewHarvester(up, ring,
		buffer.WithMetrics(reg),
		buffer.WithSweepInterval(0),
		buffer.WithDedupWindow(dedupWindow),
		buffer.WithOnMessagesAvailable(func() {
			if srv := proxyRef.Load(); srv != nil {
				srv.NotifyClientsWithUnread()
			}
		}),
	)
	harvRef.Store(harv)

	cfg := &Config{Listeners: listeners}
	srv, err := NewServer(cfg, up, ring, harv, WithMetrics(reg))
	if err != nil {
		t.Fatalf("NewServer failed: %v", err)
	}
	proxyRef.Store(srv)

	for i := 0; i < 60 && !up.Connected(); i++ {
		time.Sleep(15 * time.Millisecond)
	}
	if !up.Connected() {
		t.Fatal("upstream never connected")
	}
	return srv, up, ring, harv, reg
}

func TestOutboundMessageEchoOptIn(t *testing.T) {
	radio, err := mockradio.New()
	if err != nil {
		t.Fatalf("failed to start radio: %v", err)
	}
	defer radio.Close()

	listeners := []ListenerConfig{
		{Name: "phone", Role: RoleChat, Bind: "127.0.0.1:0", CursorGroup: "phone", EchoOutbound: "none"},
		{Name: "ha", Role: RoleOperator, Bind: "127.0.0.1:0", CursorGroup: "ha", EchoOutbound: "none"},
		{Name: "laptop", Role: RoleChat, Bind: "127.0.0.1:0", CursorGroup: "laptop", EchoOutbound: "channels"},
		{Name: "tablet", Role: RoleChat, Bind: "127.0.0.1:0", CursorGroup: "tablet", EchoOutbound: "all"},
	}
	srv, up, ring, harv, reg := setupM5Proxy(t, radio, listeners, 0)
	defer srv.Close()
	defer up.Close()
	defer ring.Close()
	defer harv.Close()

	dial := func(name string) net.Conn {
		c, err := net.Dial("tcp", srv.ListenerAddr(name).String())
		if err != nil {
			t.Fatalf("dial %s failed: %v", name, err)
		}
		return c
	}
	phone := dial("phone")
	defer phone.Close()
	ha := dial("ha")
	defer ha.Close()
	laptop := dial("laptop")
	defer laptop.Close()
	tablet := dial("tablet")
	defer tablet.Close()

	time.Sleep(30 * time.Millisecond)

	// 1. Phone sends a channel text message (ch=2)
	chCmd := make([]byte, 7+len("hello mesh"))
	chCmd[0] = framing.CMD_SEND_CHANNEL_TXT_MSG
	chCmd[1] = 0 // txt_type
	chCmd[2] = 2 // channel_idx
	binary.LittleEndian.PutUint32(chCmd[3:7], 1700000001)
	copy(chCmd[7:], "hello mesh")

	if err := framing.WriteClientFrame(phone, chCmd); err != nil {
		t.Fatal(err)
	}
	_ = phone.SetReadDeadline(time.Now().Add(time.Second))
	okResp, err := framing.ReadRadioFrame(phone)
	if err != nil || okResp[0] != framing.RESP_CODE_OK {
		t.Fatalf("expected RESP_CODE_OK, got %v err=%v", okResp, err)
	}

	// Phone (self) and HA (echo_outbound=none) must NOT get 0x83!
	for _, c := range []net.Conn{phone, ha} {
		_ = c.SetReadDeadline(time.Now().Add(60 * time.Millisecond))
		if f, err := framing.ReadRadioFrame(c); err == nil {
			t.Fatalf("unexpected push frame %v on non-echo listener", f)
		}
	}

	// Laptop (channels) and Tablet (all) MUST get 0x83 and sync RESP_CODE_CHANNEL_MSG_RECV_V3 (17)
	for _, tc := range []struct {
		name string
		conn net.Conn
	}{
		{"laptop", laptop},
		{"tablet", tablet},
	} {
		_ = tc.conn.SetReadDeadline(time.Now().Add(time.Second))
		push, err := framing.ReadRadioFrame(tc.conn)
		if err != nil || push[0] != framing.PUSH_CODE_MSG_WAITING {
			t.Fatalf("%s expected 0x83, got %v err=%v", tc.name, push, err)
		}
		if err := framing.WriteClientFrame(tc.conn, []byte{framing.CMD_SYNC_NEXT_MESSAGE}); err != nil {
			t.Fatal(err)
		}
		msg, err := framing.ReadRadioFrame(tc.conn)
		if err != nil || msg[0] != framing.RESP_CODE_CHANNEL_MSG_RECV_V3 {
			t.Fatalf("%s expected opcode 17, got %v err=%v", tc.name, msg, err)
		}
		if msg[4] != 2 || msg[5] != framing.PathLenDirect || msg[6] != 0 {
			t.Fatalf("%s unexpected channel echo header: %x", tc.name, msg[:11])
		}
		if binary.LittleEndian.Uint32(msg[7:11]) != 1700000001 {
			t.Fatalf("%s unexpected timestamp: %x", tc.name, msg[7:11])
		}
		if gotText := string(msg[11:]); gotText != "MOCK-RADIO: hello mesh" {
			t.Fatalf("%s expected 'MOCK-RADIO: hello mesh', got %q", tc.name, gotText)
		}
		// Drain to NO_MORE_MESSAGES (standard MeshCore sync loop; also commits deferred cursor ack)
		if err := framing.WriteClientFrame(tc.conn, []byte{framing.CMD_SYNC_NEXT_MESSAGE}); err != nil {
			t.Fatal(err)
		}
		if noMore, err := framing.ReadRadioFrame(tc.conn); err != nil || noMore[0] != framing.RESP_CODE_NO_MORE_MESSAGES {
			t.Fatalf("%s expected NO_MORE_MESSAGES, got %v err=%v", tc.name, noMore, err)
		}
	}

	// 2. Phone sends plain DM (txt_type=0) AND CLI DM (txt_type=3)
	pubPrefix := []byte{0xAA, 0xBB, 0xCC, 0xDD, 0xEE, 0xFF}
	dmCmd := make([]byte, 13+len("secret hi"))
	dmCmd[0] = framing.CMD_SEND_TXT_MSG
	dmCmd[1] = 0 // plain text
	dmCmd[2] = 0 // attempt
	binary.LittleEndian.PutUint32(dmCmd[3:7], 1700000002)
	copy(dmCmd[7:13], pubPrefix)
	copy(dmCmd[13:], "secret hi")

	if err := framing.WriteClientFrame(phone, dmCmd); err != nil {
		t.Fatal(err)
	}
	_ = phone.SetReadDeadline(time.Now().Add(time.Second))
	sentResp, err := framing.ReadRadioFrame(phone)
	if err != nil || sentResp[0] != framing.RESP_CODE_SENT {
		t.Fatalf("expected RESP_CODE_SENT, got %v err=%v", sentResp, err)
	}

	// CLI command (txt_type == 3) must NEVER be echoed
	cliCmd := make([]byte, 13+len("ver"))
	cliCmd[0] = framing.CMD_SEND_TXT_MSG
	cliCmd[1] = 3
	binary.LittleEndian.PutUint32(cliCmd[3:7], 1700000003)
	copy(cliCmd[7:13], pubPrefix)
	copy(cliCmd[13:], "ver")
	if err := framing.WriteClientFrame(phone, cliCmd); err != nil {
		t.Fatal(err)
	}
	if r, err := framing.ReadRadioFrame(phone); err != nil || r[0] != framing.RESP_CODE_SENT {
		t.Fatalf("expected RESP_CODE_SENT for CLI, got %v err=%v", r, err)
	}

	// Laptop (channels) must NOT receive 0x83 for DM echo, and syncing returns NO_MORE_MESSAGES
	_ = laptop.SetReadDeadline(time.Now().Add(60 * time.Millisecond))
	if f, err := framing.ReadRadioFrame(laptop); err == nil {
		t.Fatalf("laptop (channels) unexpectedly received push %v for DM echo", f)
	}
	if err := framing.WriteClientFrame(laptop, []byte{framing.CMD_SYNC_NEXT_MESSAGE}); err != nil {
		t.Fatal(err)
	}
	_ = laptop.SetReadDeadline(time.Now().Add(time.Second))
	if f, err := framing.ReadRadioFrame(laptop); err != nil || f[0] != framing.RESP_CODE_NO_MORE_MESSAGES {
		t.Fatalf("laptop expected NO_MORE_MESSAGES (DM echo skipped), got %v err=%v", f, err)
	}

	// Tablet (all) receives 0x83 and syncs DM echo "[Sent] secret hi", then NO_MORE_MESSAGES (CLI not echoed)
	_ = tablet.SetReadDeadline(time.Now().Add(time.Second))
	if push, err := framing.ReadRadioFrame(tablet); err != nil || push[0] != framing.PUSH_CODE_MSG_WAITING {
		t.Fatalf("tablet expected 0x83 for DM echo, got %v err=%v", push, err)
	}
	if err := framing.WriteClientFrame(tablet, []byte{framing.CMD_SYNC_NEXT_MESSAGE}); err != nil {
		t.Fatal(err)
	}
	dmEcho, err := framing.ReadRadioFrame(tablet)
	if err != nil || dmEcho[0] != framing.RESP_CODE_CONTACT_MSG_RECV_V3 {
		t.Fatalf("tablet expected opcode 16, got %v err=%v", dmEcho, err)
	}
	if !bytes.Equal(dmEcho[4:10], pubPrefix) || dmEcho[10] != framing.PathLenDirect || dmEcho[11] != 0 {
		t.Fatalf("tablet unexpected DM echo header: %x", dmEcho[:16])
	}
	if string(dmEcho[16:]) != "[Sent] secret hi" {
		t.Fatalf("expected '[Sent] secret hi', got %q", dmEcho[16:])
	}
	if err := framing.WriteClientFrame(tablet, []byte{framing.CMD_SYNC_NEXT_MESSAGE}); err != nil {
		t.Fatal(err)
	}
	if f, err := framing.ReadRadioFrame(tablet); err != nil || f[0] != framing.RESP_CODE_NO_MORE_MESSAGES {
		t.Fatalf("tablet expected NO_MORE_MESSAGES (CLI not echoed), got %v err=%v", f, err)
	}

	// 3. Long multi-byte UTF-8 message truncates cleanly <= 172 bytes on rune boundary
	longText := strings.Repeat("€", 70) // 210 bytes UTF-8
	longCmd := make([]byte, 7+len(longText))
	longCmd[0] = framing.CMD_SEND_CHANNEL_TXT_MSG
	longCmd[1] = 0
	longCmd[2] = 0
	binary.LittleEndian.PutUint32(longCmd[3:7], 1700000004)
	copy(longCmd[7:], longText)
	if err := framing.WriteClientFrame(phone, longCmd); err != nil {
		t.Fatal(err)
	}
	if r, err := framing.ReadRadioFrame(phone); err != nil || r[0] != framing.RESP_CODE_OK {
		t.Fatalf("expected RESP_CODE_OK for long UTF-8 send, got %v err=%v", r, err)
	}
	if push, err := framing.ReadRadioFrame(tablet); err != nil || push[0] != framing.PUSH_CODE_MSG_WAITING {
		t.Fatalf("tablet expected 0x83 for long echo, got %v err=%v", push, err)
	}
	if err := framing.WriteClientFrame(tablet, []byte{framing.CMD_SYNC_NEXT_MESSAGE}); err != nil {
		t.Fatal(err)
	}
	longEcho, err := framing.ReadRadioFrame(tablet)
	if err != nil || longEcho[0] != framing.RESP_CODE_CHANNEL_MSG_RECV_V3 {
		t.Fatalf("tablet expected opcode 17, got %v err=%v", longEcho, err)
	}
	if len(longEcho) > framing.FirmwareMaxFrameSize {
		t.Fatalf("expected echo payload <= %d bytes, got %d", framing.FirmwareMaxFrameSize, len(longEcho))
	}
	if !utf8.Valid(longEcho[11:]) {
		t.Fatalf("expected valid UTF-8 after truncation, got %x", longEcho[11:])
	}

	var prom bytes.Buffer
	if err := reg.WritePrometheus(&prom, srv.Snapshot()); err != nil {
		t.Fatal(err)
	}
	promStr := prom.String()
	if !strings.Contains(promStr, `meshcore_outbound_echoes_total{kind="channel"} 2`) ||
		!strings.Contains(promStr, `meshcore_outbound_echoes_total{kind="dm"} 1`) {
		t.Fatalf("unexpected outbound echo metrics:\n%s", promStr)
	}
}

func TestDeferredCursorAckAtLeastOnceAndOptOut(t *testing.T) {
	radio, err := mockradio.New()
	if err != nil {
		t.Fatalf("failed to start radio: %v", err)
	}
	defer radio.Close()

	deferFalse := false
	listeners := []ListenerConfig{
		{Name: "deferred", Role: RoleChat, Bind: "127.0.0.1:0", CursorGroup: "deferred"}, // nil => true
		{Name: "immediate", Role: RoleChat, Bind: "127.0.0.1:0", CursorGroup: "immediate", DeferredCursorAck: &deferFalse},
	}
	srv, up, ring, harv, _ := setupM5Proxy(t, radio, listeners, 0)
	defer srv.Close()
	defer up.Close()
	defer ring.Close()
	defer harv.Close()

	_ = ring.Append([]byte{framing.RESP_CODE_CHANNEL_MSG_RECV_V3, 1, 0, 0, 0, 0xFF, 0, 1, 0, 0, 0, 'm', '1'})
	_ = ring.Append([]byte{framing.RESP_CODE_CHANNEL_MSG_RECV_V3, 2, 0, 0, 0, 0xFF, 0, 2, 0, 0, 0, 'm', '2'})

	// 1. Deferred listener: sync m1, disconnect WITHOUT sending next frame -> m1 re-delivered on reconnect!
	c1, err := net.Dial("tcp", srv.ListenerAddr("deferred").String())
	if err != nil {
		t.Fatal(err)
	}
	_ = c1.SetReadDeadline(time.Now().Add(time.Second))
	if err := framing.WriteClientFrame(c1, []byte{framing.CMD_SYNC_NEXT_MESSAGE}); err != nil {
		t.Fatal(err)
	}
	m1, err := framing.ReadRadioFrame(c1)
	if err != nil || string(m1[11:]) != "m1" {
		t.Fatalf("expected m1, got %v err=%v", m1, err)
	}
	_ = c1.Close()
	time.Sleep(30 * time.Millisecond)

	// Reconnect -> m1 must be re-delivered!
	c2, err := net.Dial("tcp", srv.ListenerAddr("deferred").String())
	if err != nil {
		t.Fatal(err)
	}
	defer c2.Close()
	_ = c2.SetReadDeadline(time.Now().Add(time.Second))
	if err := framing.WriteClientFrame(c2, []byte{framing.CMD_SYNC_NEXT_MESSAGE}); err != nil {
		t.Fatal(err)
	}
	m1Retry, err := framing.ReadRadioFrame(c2)
	if err != nil || string(m1Retry[11:]) != "m1" {
		t.Fatalf("expected m1 re-delivered after unacked disconnect, got %v err=%v", m1Retry, err)
	}

	// Next CMD_SYNC_NEXT_MESSAGE commits m1 and delivers m2
	if err := framing.WriteClientFrame(c2, []byte{framing.CMD_SYNC_NEXT_MESSAGE}); err != nil {
		t.Fatal(err)
	}
	m2, err := framing.ReadRadioFrame(c2)
	if err != nil || string(m2[11:]) != "m2" {
		t.Fatalf("expected m2, got %v err=%v", m2, err)
	}

	// Next non-sync frame (CMD_GET_DEVICE_TIME) commits m2!
	if err := framing.WriteClientFrame(c2, []byte{framing.CMD_GET_DEVICE_TIME}); err != nil {
		t.Fatal(err)
	}
	if okResp, err := framing.ReadRadioFrame(c2); err != nil || okResp[0] != framing.RESP_CODE_OK {
		t.Fatalf("expected RESP_CODE_OK, got %v err=%v", okResp, err)
	}
	_ = c2.Close()
	time.Sleep(30 * time.Millisecond)

	// Reconnect after commit -> NO_MORE_MESSAGES
	c3, err := net.Dial("tcp", srv.ListenerAddr("deferred").String())
	if err != nil {
		t.Fatal(err)
	}
	defer c3.Close()
	_ = c3.SetReadDeadline(time.Now().Add(time.Second))
	if err := framing.WriteClientFrame(c3, []byte{framing.CMD_SYNC_NEXT_MESSAGE}); err != nil {
		t.Fatal(err)
	}
	if noMore, err := framing.ReadRadioFrame(c3); err != nil || noMore[0] != framing.RESP_CODE_NO_MORE_MESSAGES {
		t.Fatalf("expected NO_MORE_MESSAGES after commit, got %v err=%v", noMore, err)
	}

	// 2. Immediate listener (deferred_cursor_ack: false): sync m1 and immediately disconnect -> reconnect gets m2
	imm1, err := net.Dial("tcp", srv.ListenerAddr("immediate").String())
	if err != nil {
		t.Fatal(err)
	}
	_ = imm1.SetReadDeadline(time.Now().Add(time.Second))
	if err := framing.WriteClientFrame(imm1, []byte{framing.CMD_SYNC_NEXT_MESSAGE}); err != nil {
		t.Fatal(err)
	}
	if f, err := framing.ReadRadioFrame(imm1); err != nil || string(f[11:]) != "m1" {
		t.Fatalf("immediate expected m1, got %v err=%v", f, err)
	}
	_ = imm1.Close()
	time.Sleep(30 * time.Millisecond)

	imm2, err := net.Dial("tcp", srv.ListenerAddr("immediate").String())
	if err != nil {
		t.Fatal(err)
	}
	defer imm2.Close()
	_ = imm2.SetReadDeadline(time.Now().Add(time.Second))
	if err := framing.WriteClientFrame(imm2, []byte{framing.CMD_SYNC_NEXT_MESSAGE}); err != nil {
		t.Fatal(err)
	}
	if f, err := framing.ReadRadioFrame(imm2); err != nil || string(f[11:]) != "m2" {
		t.Fatalf("immediate expected m2 on reconnect, got %v err=%v", f, err)
	}
}

func TestLateSendConfirmedAckUnicastRouting(t *testing.T) {
	radio, err := mockradio.New()
	if err != nil {
		t.Fatalf("failed to start radio: %v", err)
	}
	defer radio.Close()

	listeners := []ListenerConfig{
		{Name: "phone", Role: RoleChat, Bind: "127.0.0.1:0", CursorGroup: "phone"},
		{Name: "laptop", Role: RoleChat, Bind: "127.0.0.1:0", CursorGroup: "laptop"},
		{Name: "observer", Role: RoleObserver, Bind: "127.0.0.1:0", CursorGroup: "observer"},
	}
	srv, up, ring, harv, reg := setupM5Proxy(t, radio, listeners, 0)
	defer srv.Close()
	defer up.Close()
	defer ring.Close()
	defer harv.Close()

	phone, _ := net.Dial("tcp", srv.ListenerAddr("phone").String())
	defer phone.Close()
	laptop, _ := net.Dial("tcp", srv.ListenerAddr("laptop").String())
	defer laptop.Close()
	obs, _ := net.Dial("tcp", srv.ListenerAddr("observer").String())
	defer obs.Close()

	time.Sleep(30 * time.Millisecond)

	sendDM := func(c net.Conn, text string) []byte {
		cmd := make([]byte, 13+len(text))
		cmd[0] = framing.CMD_SEND_TXT_MSG
		cmd[1] = 0
		binary.LittleEndian.PutUint32(cmd[3:7], 1700000010)
		copy(cmd[7:13], []byte{1, 2, 3, 4, 5, 6})
		copy(cmd[13:], text)
		if err := framing.WriteClientFrame(c, cmd); err != nil {
			t.Fatal(err)
		}
		_ = c.SetReadDeadline(time.Now().Add(time.Second))
		resp, err := framing.ReadRadioFrame(c)
		if err != nil || len(resp) != 10 || resp[0] != framing.RESP_CODE_SENT {
			t.Fatalf("expected 10-byte RESP_CODE_SENT, got %v err=%v", resp, err)
		}
		return resp[2:6]
	}

	crcPhone := sendDM(phone, "from-phone")
	crcLaptop := sendDM(laptop, "from-laptop")

	// Emit 0x82 for crcPhone -> ONLY phone must receive it
	ackPhone := append(bytes.Clone(crcPhone), 0x20, 0x01, 0x00, 0x00)
	if err := radio.EmitPush(framing.PUSH_CODE_SEND_CONFIRMED, ackPhone); err != nil {
		t.Fatal(err)
	}
	_ = phone.SetReadDeadline(time.Now().Add(time.Second))
	fPhone, err := framing.ReadRadioFrame(phone)
	if err != nil || fPhone[0] != framing.PUSH_CODE_SEND_CONFIRMED || !bytes.Equal(fPhone[1:5], crcPhone) {
		t.Fatalf("phone expected 0x82 for crcPhone, got %v err=%v", fPhone, err)
	}
	for _, other := range []net.Conn{laptop, obs} {
		_ = other.SetReadDeadline(time.Now().Add(50 * time.Millisecond))
		if f, err := framing.ReadRadioFrame(other); err == nil {
			t.Fatalf("unexpected 0x82 leak to non-sender: %v", f)
		}
	}

	// Emit 0x82 for crcLaptop -> ONLY laptop must receive it
	ackLaptop := append(bytes.Clone(crcLaptop), 0x30, 0x01, 0x00, 0x00)
	if err := radio.EmitPush(framing.PUSH_CODE_SEND_CONFIRMED, ackLaptop); err != nil {
		t.Fatal(err)
	}
	_ = laptop.SetReadDeadline(time.Now().Add(time.Second))
	fLaptop, err := framing.ReadRadioFrame(laptop)
	if err != nil || fLaptop[0] != framing.PUSH_CODE_SEND_CONFIRMED || !bytes.Equal(fLaptop[1:5], crcLaptop) {
		t.Fatalf("laptop expected 0x82 for crcLaptop, got %v err=%v", fLaptop, err)
	}
	for _, other := range []net.Conn{phone, obs} {
		_ = other.SetReadDeadline(time.Now().Add(50 * time.Millisecond))
		if f, err := framing.ReadRadioFrame(other); err == nil {
			t.Fatalf("unexpected 0x82 leak to non-sender: %v", f)
		}
	}

	// Orphaned 0x82 (unknown CRC) -> dropped, never broadcast
	if err := radio.EmitPush(framing.PUSH_CODE_SEND_CONFIRMED, []byte{0xDE, 0xAD, 0xBE, 0xEF, 0x10, 0, 0, 0}); err != nil {
		t.Fatal(err)
	}
	for _, c := range []net.Conn{phone, laptop, obs} {
		_ = c.SetReadDeadline(time.Now().Add(50 * time.Millisecond))
		if f, err := framing.ReadRadioFrame(c); err == nil {
			t.Fatalf("orphaned 0x82 unexpectedly broadcast: %v", f)
		}
	}

	// Wait briefly for pushLoop to finish orphaned metric increment
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		var prom bytes.Buffer
		_ = reg.WritePrometheus(&prom, srv.Snapshot())
		s := prom.String()
		if strings.Contains(s, `meshcore_send_acks_total{outcome="routed"} 2`) &&
			strings.Contains(s, `meshcore_send_acks_total{outcome="orphaned"} 1`) {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	var prom bytes.Buffer
	_ = reg.WritePrometheus(&prom, srv.Snapshot())
	t.Fatalf("unexpected send_acks metrics:\n%s", prom.String())
}

func TestGetChannelReadCachingAndRBAC(t *testing.T) {
	var pubSecret [16]byte
	for i := range pubSecret {
		pubSecret[i] = byte(i + 1)
	}
	radio, err := mockradio.New(mockradio.WithChannel(0, "Public", pubSecret))
	if err != nil {
		t.Fatalf("failed to start radio: %v", err)
	}
	defer radio.Close()

	listeners := []ListenerConfig{
		{Name: "phone", Role: RoleChat, Bind: "127.0.0.1:0", CursorGroup: "phone"},
		{Name: "ha", Role: RoleOperator, Bind: "127.0.0.1:0", CursorGroup: "ha"},
		{Name: "observer", Role: RoleObserver, Bind: "127.0.0.1:0", CursorGroup: "observer"},
	}
	srv, up, ring, harv, reg := setupM5Proxy(t, radio, listeners, 0)
	defer srv.Close()
	defer up.Close()
	defer ring.Close()
	defer harv.Close()

	phone, _ := net.Dial("tcp", srv.ListenerAddr("phone").String())
	defer phone.Close()
	ha, _ := net.Dial("tcp", srv.ListenerAddr("ha").String())
	defer ha.Close()
	obs, _ := net.Dial("tcp", srv.ListenerAddr("observer").String())
	defer obs.Close()

	time.Sleep(30 * time.Millisecond)
	radio.ClearCaptured()

	// 1. Observer is STILL denied CMD_GET_CHANNEL (even when cached!)
	_ = framing.WriteClientFrame(obs, []byte{framing.CMD_GET_CHANNEL, 0})
	_ = obs.SetReadDeadline(time.Now().Add(time.Second))
	if resp, err := framing.ReadRadioFrame(obs); err != nil || resp[0] != framing.RESP_CODE_DISABLED {
		t.Fatalf("observer expected RESP_CODE_DISABLED, got %v err=%v", resp, err)
	}

	// 2. Chat hits cache for slot 0 without touching radio
	_ = framing.WriteClientFrame(phone, []byte{framing.CMD_GET_CHANNEL, 0})
	_ = phone.SetReadDeadline(time.Now().Add(time.Second))
	ch0, err := framing.ReadRadioFrame(phone)
	if err != nil || len(ch0) != 50 || ch0[0] != framing.RESP_CODE_CHANNEL_INFO || !bytes.HasPrefix(ch0[2:34], []byte("Public\x00")) {
		t.Fatalf("unexpected cached slot 0: %v err=%v", ch0, err)
	}
	for _, op := range radio.ReceivedCommands() {
		if op == framing.CMD_GET_CHANNEL {
			t.Fatal("radio unexpectedly received CMD_GET_CHANNEL on cache hit")
		}
	}

	// 3. Operator updates slot 1 via CMD_SET_CHANNEL -> cache updated -> chat hits cache
	setCmd := make([]byte, 50)
	setCmd[0] = framing.CMD_SET_CHANNEL
	setCmd[1] = 1
	copy(setCmd[2:34], "#m5")
	for i := 34; i < 50; i++ {
		setCmd[i] = 0x77
	}
	_ = framing.WriteClientFrame(ha, setCmd)
	_ = ha.SetReadDeadline(time.Now().Add(time.Second))
	if okResp, err := framing.ReadRadioFrame(ha); err != nil || okResp[0] != framing.RESP_CODE_OK {
		t.Fatalf("CMD_SET_CHANNEL failed: %v err=%v", okResp, err)
	}

	radio.ClearCaptured()
	_ = framing.WriteClientFrame(phone, []byte{framing.CMD_GET_CHANNEL, 1})
	ch1, err := framing.ReadRadioFrame(phone)
	if err != nil || len(ch1) != 50 || ch1[0] != framing.RESP_CODE_CHANNEL_INFO || !bytes.HasPrefix(ch1[2:34], []byte("#m5\x00")) {
		t.Fatalf("expected updated cached slot 1, got %v err=%v", ch1, err)
	}
	for _, op := range radio.ReceivedCommands() {
		if op == framing.CMD_GET_CHANNEL {
			t.Fatal("radio unexpectedly received CMD_GET_CHANNEL after CMD_SET_CHANNEL cache update")
		}
	}

	// 4. Cache miss (slot 99) forwards upstream and returns ERR_CODE_NOT_FOUND
	_ = framing.WriteClientFrame(phone, []byte{framing.CMD_GET_CHANNEL, 99})
	missResp, err := framing.ReadRadioFrame(phone)
	if err != nil || missResp[0] != framing.RESP_CODE_ERR || len(missResp) < 2 || missResp[1] != framing.ERR_CODE_NOT_FOUND {
		t.Fatalf("expected ERR_CODE_NOT_FOUND for slot 99 miss, got %v err=%v", missResp, err)
	}

	var prom bytes.Buffer
	if err := reg.WritePrometheus(&prom, srv.Snapshot()); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(prom.String(), "meshcore_channel_cache_hits_total 2\n") {
		t.Fatalf("expected 2 channel cache hits in metrics:\n%s", prom.String())
	}
}

func TestOutboundEchoSelfNameFallbackAndUpdate(t *testing.T) {
	radio, err := mockradio.New()
	if err != nil {
		t.Fatalf("failed to start radio: %v", err)
	}
	defer radio.Close()

	listeners := []ListenerConfig{
		{Name: "admin", Role: RoleAdmin, Bind: "127.0.0.1:0", CursorGroup: "admin", EchoOutbound: "none"},
		{Name: "laptop", Role: RoleChat, Bind: "127.0.0.1:0", CursorGroup: "laptop", EchoOutbound: "channels"},
	}
	srv, up, ring, harv, _ := setupM5Proxy(t, radio, listeners, 0)
	defer srv.Close()
	defer up.Close()
	defer ring.Close()
	defer harv.Close()

	admin, _ := net.Dial("tcp", srv.ListenerAddr("admin").String())
	defer admin.Close()
	laptop, _ := net.Dial("tcp", srv.ListenerAddr("laptop").String())
	defer laptop.Close()
	time.Sleep(20 * time.Millisecond)

	// 1. Force short SELF_INFO (<59 bytes) -> fallback name "Self"
	up.UpdateCachedSelfInfo(make([]byte, 58))
	chCmd := make([]byte, 9)
	chCmd[0] = framing.CMD_SEND_CHANNEL_TXT_MSG
	chCmd[1] = 0
	chCmd[2] = 0
	copy(chCmd[7:], "a1")
	_ = framing.WriteClientFrame(admin, chCmd)
	_ = admin.SetReadDeadline(time.Now().Add(time.Second))
	if r, err := framing.ReadRadioFrame(admin); err != nil || r[0] != framing.RESP_CODE_OK {
		t.Fatalf("send 1 failed: %v %v", r, err)
	}

	_ = laptop.SetReadDeadline(time.Now().Add(time.Second))
	if p, err := framing.ReadRadioFrame(laptop); err != nil || p[0] != framing.PUSH_CODE_MSG_WAITING {
		t.Fatalf("laptop expected 0x83, got %v %v", p, err)
	}
	_ = framing.WriteClientFrame(laptop, []byte{framing.CMD_SYNC_NEXT_MESSAGE})
	m1, err := framing.ReadRadioFrame(laptop)
	if err != nil || string(m1[11:]) != "Self: a1" {
		t.Fatalf("expected 'Self: a1', got %q err=%v", m1, err)
	}
	_ = framing.WriteClientFrame(laptop, []byte{framing.CMD_SYNC_NEXT_MESSAGE})
	_, _ = framing.ReadRadioFrame(laptop)

	// 2. Rename node via CMD_SET_ADVERT_NAME -> next channel echo uses new name
	_ = framing.WriteClientFrame(admin, append([]byte{framing.CMD_SET_ADVERT_NAME}, []byte("RelayHub")...))
	if r, err := framing.ReadRadioFrame(admin); err != nil || r[0] != framing.RESP_CODE_OK {
		t.Fatalf("rename failed: %v %v", r, err)
	}
	copy(chCmd[7:], "b2")
	_ = framing.WriteClientFrame(admin, chCmd)
	if r, err := framing.ReadRadioFrame(admin); err != nil || r[0] != framing.RESP_CODE_OK {
		t.Fatalf("send 2 failed: %v %v", r, err)
	}
	if p, err := framing.ReadRadioFrame(laptop); err != nil || p[0] != framing.PUSH_CODE_MSG_WAITING {
		t.Fatalf("laptop expected 0x83 #2, got %v %v", p, err)
	}
	_ = framing.WriteClientFrame(laptop, []byte{framing.CMD_SYNC_NEXT_MESSAGE})
	m2, err := framing.ReadRadioFrame(laptop)
	if err != nil || string(m2[11:]) != "RelayHub: b2" {
		t.Fatalf("expected 'RelayHub: b2', got %q err=%v", m2, err)
	}
}

func TestHarvesterDeduplicationE2E(t *testing.T) {
	radio, err := mockradio.New()
	if err != nil {
		t.Fatalf("failed to start radio: %v", err)
	}
	defer radio.Close()

	listeners := []ListenerConfig{
		{Name: "phone", Role: RoleChat, Bind: "127.0.0.1:0", CursorGroup: "phone"},
	}
	srv, up, ring, harv, reg := setupM5Proxy(t, radio, listeners, 30*time.Second)
	defer srv.Close()
	defer up.Close()
	defer ring.Close()
	defer harv.Close()

	// Inject same channel message twice (different SNR and path_len, same ch/ts/text)
	msg1 := []byte{framing.RESP_CODE_CHANNEL_MSG_RECV_V3, 24, 0, 0, 0, 0x01, 0, 50, 0, 0, 0, 'D', 'u', 'p', 'T', 'e', 's', 't'}
	msg2 := []byte{framing.RESP_CODE_CHANNEL_MSG_RECV_V3, 8, 0, 0, 0, 0x03, 0, 50, 0, 0, 0, 'D', 'u', 'p', 'T', 'e', 's', 't'}
	radio.QueueRawMessageFrame(msg1, true)
	radio.QueueRawMessageFrame(msg2, true)

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		var b bytes.Buffer
		_ = reg.WritePrometheus(&b, srv.Snapshot())
		if strings.Contains(b.String(), "meshcore_messages_deduplicated_total 1\n") {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if ring.MessageCount() != 1 {
		t.Fatalf("expected 1 message stored after dedup, got %d", ring.MessageCount())
	}
}

func TestOutboundEchoSkippedWhenNoListenerOptsIn(t *testing.T) {
	radio, err := mockradio.New()
	if err != nil {
		t.Fatalf("failed to start radio: %v", err)
	}
	defer radio.Close()

	listeners := []ListenerConfig{
		{Name: "phone", Role: RoleChat, Bind: "127.0.0.1:0", CursorGroup: "phone"}, // default "none"
		{Name: "ha", Role: RoleOperator, Bind: "127.0.0.1:0", CursorGroup: "ha", EchoOutbound: "none"},
	}
	srv, up, ring, harv, reg := setupM5Proxy(t, radio, listeners, 0)
	defer srv.Close()
	defer up.Close()
	defer ring.Close()
	defer harv.Close()

	phone, _ := net.Dial("tcp", srv.ListenerAddr("phone").String())
	defer phone.Close()
	time.Sleep(20 * time.Millisecond)

	// Send channel text
	chCmd := make([]byte, 12)
	chCmd[0] = framing.CMD_SEND_CHANNEL_TXT_MSG
	chCmd[1] = 0
	chCmd[2] = 0
	copy(chCmd[7:], "hello")
	_ = framing.WriteClientFrame(phone, chCmd)
	_ = phone.SetReadDeadline(time.Now().Add(time.Second))
	if r, err := framing.ReadRadioFrame(phone); err != nil || r[0] != framing.RESP_CODE_OK {
		t.Fatalf("expected RESP_CODE_OK, got %v %v", r, err)
	}

	// Send DM text
	dmCmd := make([]byte, 18)
	dmCmd[0] = framing.CMD_SEND_TXT_MSG
	dmCmd[1] = 0
	copy(dmCmd[7:13], []byte{1, 2, 3, 4, 5, 6})
	copy(dmCmd[13:], "hello")
	_ = framing.WriteClientFrame(phone, dmCmd)
	if r, err := framing.ReadRadioFrame(phone); err != nil || r[0] != framing.RESP_CODE_SENT {
		t.Fatalf("expected RESP_CODE_SENT, got %v %v", r, err)
	}

	if ring.MessageCount() != 0 {
		t.Fatalf("expected 0 WAL/ring entries when no listener opts into echo, got %d", ring.MessageCount())
	}
	var prom bytes.Buffer
	if err := reg.WritePrometheus(&prom, srv.Snapshot()); err != nil {
		t.Fatal(err)
	}
	out := prom.String()
	if !strings.Contains(out, `meshcore_outbound_echoes_total{kind="channel"} 0`) ||
		!strings.Contains(out, `meshcore_outbound_echoes_total{kind="dm"} 0`) {
		t.Fatalf("expected 0 outbound echoes in metrics:\n%s", out)
	}
}
