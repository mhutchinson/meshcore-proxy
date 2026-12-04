package upstream

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mhutchinson/meshcore-proxy/internal/framing"
	"github.com/mhutchinson/meshcore-proxy/internal/metrics"
	"github.com/mhutchinson/meshcore-proxy/internal/mockradio"
)

func TestHandshakeAndCache(t *testing.T) {
	radio, err := mockradio.New()
	if err != nil {
		t.Fatalf("failed to start mockradio: %v", err)
	}
	defer radio.Close()

	connectedCh := make(chan struct{}, 1)
	client := New(radio.Addr().String(),
		WithReconnectDelay(50*time.Millisecond),
		WithOnConnected(func() {
			select {
			case connectedCh <- struct{}{}:
			default:
			}
		}),
	)
	defer client.Close()

	select {
	case <-connectedCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for OnConnected callback")
	}

	if !client.Connected() {
		t.Fatal("expected Connected() to be true")
	}

	ctx := context.Background()
	devInfo, err := client.CachedDeviceInfo(ctx)
	if err != nil || len(devInfo) == 0 || devInfo[0] != framing.RESP_CODE_DEVICE_INFO {
		t.Fatalf("unexpected CachedDeviceInfo: %v, err: %v", devInfo, err)
	}

	selfInfo, err := client.CachedSelfInfo(ctx)
	if err != nil || len(selfInfo) == 0 || selfInfo[0] != framing.RESP_CODE_SELF_INFO {
		t.Fatalf("unexpected CachedSelfInfo: %v, err: %v", selfInfo, err)
	}

	if radio.AbortedStreams() != 0 {
		t.Fatalf("expected AbortedStreams == 0, got %d", radio.AbortedStreams())
	}
}

func TestFIFOSerialization(t *testing.T) {
	radio, err := mockradio.New()
	if err != nil {
		t.Fatalf("failed to start mockradio: %v", err)
	}
	defer radio.Close()

	client := New(radio.Addr().String(), WithReconnectDelay(50*time.Millisecond))
	defer client.Close()

	// Wait for connection
	for i := 0; i < 20; i++ {
		if client.Connected() {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	var wg sync.WaitGroup
	ctx := context.Background()

	// Concurrent synchronous commands
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			txtCmd := []byte{framing.CMD_SEND_TXT_MSG, byte(idx), 'M', 's', 'g'}
			resp, err := client.Execute(ctx, txtCmd)
			if err != nil || len(resp) == 0 || resp[0] != framing.RESP_CODE_SENT {
				t.Errorf("worker %d expected RESP_CODE_SENT, got %v, err %v", idx, resp, err)
			}
		}(i)
	}

	wg.Wait()

	if radio.AbortedStreams() != 0 {
		t.Fatalf("expected AbortedStreams == 0, got %d", radio.AbortedStreams())
	}
}

func TestDrainOnDisconnect(t *testing.T) {
	contacts := make([][]byte, 10)
	for i := range contacts {
		contacts[i] = []byte("Contact Entry")
	}

	radio, err := mockradio.New(
		mockradio.WithContactStreamDelay(15*time.Millisecond),
		mockradio.WithContacts(contacts),
	)
	if err != nil {
		t.Fatalf("failed to start mockradio: %v", err)
	}
	defer radio.Close()

	client := New(radio.Addr().String(), WithReconnectDelay(50*time.Millisecond))
	defer client.Close()

	// Wait for connection
	for i := 0; i < 20; i++ {
		if client.Connected() {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	streamStarted := make(chan struct{})
	streamDone := make(chan struct{})

	// Goroutine 1: Initiates CMD_GET_CONTACTS, receives 2 contacts, then disconnects
	go func() {
		defer close(streamDone)
		contactCount := 0
		_ = client.ExecuteStream(context.Background(), []byte{framing.CMD_GET_CONTACTS}, func(frame []byte) error {
			if frame[0] == framing.RESP_CODE_CONTACTS_START {
				close(streamStarted)
			}
			if frame[0] == framing.RESP_CODE_CONTACT {
				contactCount++
				if contactCount >= 2 {
					// Simulate client socket closure mid-stream
					return context.Canceled
				}
			}
			return nil
		})
	}()

	<-streamStarted

	// Goroutine 2: Queues CMD_GET_DEVICE_TIME while Goroutine 1 is draining residual contact frames
	respCh := make(chan []byte, 1)
	go func() {
		resp, _ := client.Execute(context.Background(), []byte{framing.CMD_GET_DEVICE_TIME})
		respCh <- resp
	}()

	select {
	case <-streamDone:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for stream draining completion")
	}

	select {
	case resp := <-respCh:
		if len(resp) == 0 || resp[0] != framing.RESP_CODE_OK {
			t.Fatalf("expected second queued command to receive RESP_CODE_OK (0), got %v", resp)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for queued command response")
	}

	if radio.AbortedStreams() != 0 {
		t.Fatalf("expected AbortedStreams == 0, got %d", radio.AbortedStreams())
	}
}

func TestCommandTimeout(t *testing.T) {
	radio, err := mockradio.New()
	if err != nil {
		t.Fatalf("failed to start mockradio: %v", err)
	}
	defer radio.Close()

	client := New(radio.Addr().String(),
		WithCommandTimeout(40*time.Millisecond),
		WithReconnectDelay(50*time.Millisecond),
	)
	defer client.Close()

	for i := 0; i < 20; i++ {
		if client.Connected() {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	// Inject 150ms delay in mockradio
	radio.SetResponseDelay(150 * time.Millisecond)

	resp, err := client.Execute(context.Background(), []byte{framing.CMD_GET_DEVICE_TIME})
	if resp[0] != framing.RESP_CODE_ERR {
		t.Fatalf("expected RESP_CODE_ERR on timeout, got %v", resp)
	}
	if err == nil {
		t.Fatalf("expected timeout error, got nil")
	}

	// Clear response delay and verify transport recovers
	radio.SetResponseDelay(0)
	time.Sleep(100 * time.Millisecond)

	resp2, err := client.Execute(context.Background(), []byte{framing.CMD_GET_DEVICE_TIME})
	if err != nil || len(resp2) == 0 || resp2[0] != framing.RESP_CODE_OK {
		t.Fatalf("expected RESP_CODE_OK on recovery, got %v, err %v", resp2, err)
	}
}

func TestInterleavedPushFrame(t *testing.T) {
	radio, err := mockradio.New()
	if err != nil {
		t.Fatalf("failed to start mockradio: %v", err)
	}
	defer radio.Close()

	pushCh := make(chan []byte, 1)
	client := New(radio.Addr().String(),
		WithReconnectDelay(50*time.Millisecond),
		WithOnPush(func(payload []byte) {
			pushCh <- payload
		}),
	)
	defer client.Close()

	for i := 0; i < 20; i++ {
		if client.Connected() {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	advertData := []byte("interleaved-mesh-advert")
	if err := radio.EmitPush(framing.PUSH_CODE_ADVERT, advertData); err != nil {
		t.Fatalf("EmitPush failed: %v", err)
	}

	select {
	case push := <-pushCh:
		if push[0] != framing.PUSH_CODE_ADVERT {
			t.Fatalf("expected PUSH_CODE_ADVERT, got %d", push[0])
		}
		if !bytes.Equal(push[1:], advertData) {
			t.Fatalf("push payload mismatch: got %q, want %q", push[1:], advertData)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for push frame")
	}

	// Synchronous command works alongside push
	resp, err := client.Execute(context.Background(), []byte{framing.CMD_GET_DEVICE_TIME})
	if err != nil || len(resp) == 0 || resp[0] != framing.RESP_CODE_OK {
		t.Fatalf("expected RESP_CODE_OK, got %v, err %v", resp, err)
	}
}

func TestDisconnectedFailFast(t *testing.T) {
	// Connect to non-existent radio port
	client := New("127.0.0.1:59999", WithReconnectDelay(500*time.Millisecond))
	defer client.Close()

	resp, err := client.Execute(context.Background(), []byte{framing.CMD_GET_DEVICE_TIME})
	if resp[0] != framing.RESP_CODE_ERR {
		t.Fatalf("expected immediate RESP_CODE_ERR, got %v", resp)
	}
	if err != nil {
		t.Logf("got error: %v", err)
	}
}

func TestSelfTelemetryQuirkAndHandshakeRefresh(t *testing.T) {
	radio, err := mockradio.New()
	if err != nil {
		t.Fatalf("failed to start mockradio: %v", err)
	}
	defer radio.Close()

	pushCh := make(chan []byte, 4)
	client := New(radio.Addr().String(),
		WithReconnectDelay(50*time.Millisecond),
		WithOnPush(func(payload []byte) {
			pushCh <- payload
		}),
	)
	defer client.Close()

	for i := 0; i < 30; i++ {
		if client.Connected() {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	// 4-byte CMD_SEND_TELEMETRY_REQ must route 0x8B synchronously and NOT invoke onPush
	ctx := context.Background()
	resp, err := client.Execute(ctx, []byte{framing.CMD_SEND_TELEMETRY_REQ, 0, 0, 0})
	if err != nil || len(resp) == 0 || resp[0] != framing.PUSH_CODE_TELEMETRY_RESPONSE {
		t.Fatalf("expected synchronous 0x8B response, got %v, err %v", resp, err)
	}
	select {
	case p := <-pushCh:
		t.Fatalf("unexpected push callback for synchronous 4-byte self-telemetry: %v", p)
	case <-time.After(60 * time.Millisecond):
	}

	// CMD_SET_ADVERT_NAME must refresh cached SELF_INFO
	okResp, err := client.Execute(ctx, append([]byte{framing.CMD_SET_ADVERT_NAME}, []byte("Node-Updated")...))
	if err != nil || len(okResp) == 0 || okResp[0] != framing.RESP_CODE_OK {
		t.Fatalf("expected RESP_CODE_OK, got %v, err %v", okResp, err)
	}
	selfInfo, err := client.CachedSelfInfo(ctx)
	if err != nil || !bytes.Contains(selfInfo, []byte("Node-Updated")) {
		t.Fatalf("expected cached SELF_INFO to contain 'Node-Updated', got %q, err %v", selfInfo, err)
	}
}

// fakeHandshakeRadio accepts a single TCP connection and runs script against it.
func fakeHandshakeRadio(t *testing.T, script func(conn net.Conn)) net.Addr {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen failed: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				script(conn)
			}()
		}
	}()
	return ln.Addr()
}

func TestHandshakeSkipsInterleavedPushFrames(t *testing.T) {
	devInfo := []byte{framing.RESP_CODE_DEVICE_INFO, 3, 'D'}
	selfInfo := []byte{framing.RESP_CODE_SELF_INFO, 1, 'S'}
	rxLog := []byte{framing.PUSH_CODE_LOG_RX_DATA, 1, 2, 3}
	waiting := []byte{framing.PUSH_CODE_MSG_WAITING}

	addr := fakeHandshakeRadio(t, func(conn net.Conn) {
		if _, err := framing.ReadClientFrame(conn); err != nil {
			return
		}
		_ = framing.WriteRadioFrame(conn, rxLog)
		_ = framing.WriteRadioFrame(conn, devInfo)
		if _, err := framing.ReadClientFrame(conn); err != nil {
			return
		}
		_ = framing.WriteRadioFrame(conn, waiting)
		_ = framing.WriteRadioFrame(conn, selfInfo)
		_, _ = framing.ReadClientFrame(conn) // hold open until client closes
	})

	var mu sync.Mutex
	var pushes [][]byte
	client := New(addr.String(),
		WithReconnectDelay(50*time.Millisecond),
		WithOnPush(func(p []byte) {
			mu.Lock()
			pushes = append(pushes, bytes.Clone(p))
			mu.Unlock()
		}),
	)
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	gotDev, err := client.CachedDeviceInfo(ctx)
	if err != nil || !bytes.Equal(gotDev, devInfo) {
		t.Fatalf("expected cached device info %v, got %v (err %v)", devInfo, gotDev, err)
	}
	gotSelf, err := client.CachedSelfInfo(ctx)
	if err != nil || !bytes.Equal(gotSelf, selfInfo) {
		t.Fatalf("expected cached self info %v, got %v (err %v)", selfInfo, gotSelf, err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		n := len(pushes)
		mu.Unlock()
		if n >= 2 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(pushes) != 2 || !bytes.Equal(pushes[0], rxLog) || !bytes.Equal(pushes[1], waiting) {
		t.Fatalf("expected handshake pushes [0x88, 0x83] delivered in order, got %v", pushes)
	}
}

func TestHandshakeRejectsUnexpectedOpcode(t *testing.T) {
	var attempts atomic.Int32
	addr := fakeHandshakeRadio(t, func(conn net.Conn) {
		attempts.Add(1)
		if _, err := framing.ReadClientFrame(conn); err != nil {
			return
		}
		_ = framing.WriteRadioFrame(conn, []byte{framing.RESP_CODE_OK})
		_, _ = framing.ReadClientFrame(conn)
	})

	client := New(addr.String(), WithReconnectDelay(30*time.Millisecond))
	defer client.Close()

	time.Sleep(300 * time.Millisecond)
	if client.Connected() {
		t.Fatal("expected client to remain disconnected after poisoned handshake")
	}
	if attempts.Load() < 2 {
		t.Fatalf("expected reconnect attempts after rejected handshake, got %d", attempts.Load())
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if info, _ := client.CachedDeviceInfo(ctx); len(info) != 1 || info[0] != framing.RESP_CODE_ERR {
		t.Fatalf("expected no cached device info, got %v", info)
	}
}

func TestExecuteContextCancelKeepsUpstreamLink(t *testing.T) {
	radio, err := mockradio.New()
	if err != nil {
		t.Fatalf("failed to start mockradio: %v", err)
	}
	defer radio.Close()

	var connects atomic.Int32
	client := New(radio.Addr().String(),
		WithReconnectDelay(50*time.Millisecond),
		WithOnConnected(func() { connects.Add(1) }),
	)
	defer client.Close()

	for i := 0; i < 100 && !client.Connected(); i++ {
		time.Sleep(20 * time.Millisecond)
	}
	if !client.Connected() {
		t.Fatal("client never connected")
	}

	radio.SetResponseDelay(200 * time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := client.Execute(ctx, []byte{framing.CMD_GET_DEVICE_TIME}); err == nil {
		t.Fatal("expected context error from cancelled Execute")
	}
	radio.SetResponseDelay(0)

	resp, err := client.Execute(context.Background(), []byte{framing.CMD_GET_DEVICE_TIME})
	if err != nil || len(resp) == 0 || resp[0] == framing.RESP_CODE_ERR {
		t.Fatalf("expected healthy follow-up response on same link, got %v err %v", resp, err)
	}
	if connects.Load() != 1 {
		t.Fatalf("expected exactly 1 upstream connection, got %d", connects.Load())
	}
}

func TestHandshakeChannelHashDiscoverySetAndReconnectReset(t *testing.T) {
	pubSecretBytes, err := hex.DecodeString("8b3387e9c5cdea6ac9e5edbaa115cd72")
	if err != nil {
		t.Fatal(err)
	}
	var pubSecret [16]byte
	copy(pubSecret[:], pubSecretBytes)
	wantPubHash := sha256.Sum256(pubSecret[:])[0]

	var zeroSecret [16]byte
	wantZeroHash := sha256.Sum256(zeroSecret[:])[0]

	radio, err := mockradio.New(
		mockradio.WithChannel(0, "Public", pubSecret),
		mockradio.WithChannel(3, "NameOnly", zeroSecret),
	)
	if err != nil {
		t.Fatalf("failed to start mockradio: %v", err)
	}
	defer radio.Close()

	reg := metrics.NewRegistry()
	var connectedCount atomic.Int32
	client := New(radio.Addr().String(),
		WithReconnectDelay(30*time.Millisecond),
		WithMetrics(reg),
		WithOnConnected(func() { connectedCount.Add(1) }),
	)
	defer client.Close()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if connectedCount.Load() >= 1 && client.Connected() {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !client.Connected() {
		t.Fatal("client failed to connect")
	}

	got := client.KnownChannelHashes()
	if len(got) != 2 || got[0] != wantPubHash || got[3] != wantZeroHash {
		t.Fatalf("unexpected initial channel hashes: got=%v want={0:0x%02x, 3:0x%02x}", got, wantPubHash, wantZeroHash)
	}

	// Verify metrics classification for Public channel hash vs unknown hash
	reg.RecordRFChannelPacket(wantPubHash)
	reg.RecordRFChannelPacket(0xFE)

	// Add channel slot 2 via CMD_SET_CHANNEL with a secret whose hash is 0xFE (or arbitrary secret)
	var opsSecret [16]byte
	for i := range opsSecret {
		opsSecret[i] = byte(0x90 + i)
	}
	wantOpsHash := sha256.Sum256(opsSecret[:])[0]
	setCmd := make([]byte, 50)
	setCmd[0] = framing.CMD_SET_CHANNEL
	setCmd[1] = 2
	copy(setCmd[2:34], "#ops")
	copy(setCmd[34:50], opsSecret[:])

	resp, err := client.Execute(context.Background(), setCmd)
	if err != nil || len(resp) == 0 || resp[0] != framing.RESP_CODE_OK {
		t.Fatalf("CMD_SET_CHANNEL failed: resp=%v err=%v", resp, err)
	}
	got = client.KnownChannelHashes()
	if got[2] != wantOpsHash {
		t.Fatalf("expected slot 2 hash 0x%02x, got %v", wantOpsHash, got)
	}

	// Clear slot 2 via CMD_SET_CHANNEL (all zero name & secret)
	clearCmd := make([]byte, 50)
	clearCmd[0] = framing.CMD_SET_CHANNEL
	clearCmd[1] = 2
	resp, err = client.Execute(context.Background(), clearCmd)
	if err != nil || len(resp) == 0 || resp[0] != framing.RESP_CODE_OK {
		t.Fatalf("clear CMD_SET_CHANNEL failed: resp=%v err=%v", resp, err)
	}
	got = client.KnownChannelHashes()
	if _, exists := got[2]; exists {
		t.Fatalf("expected cleared slot 2 removed, got %v", got)
	}

	// Remove slot 3 directly on radio and force reconnect -> slot 3 must be cleared on re-probe
	radio.SetChannel(3, "", zeroSecret)
	radio.DisconnectActiveClient()

	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if connectedCount.Load() >= 2 && client.Connected() {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if connectedCount.Load() < 2 {
		t.Fatal("timed out waiting for reconnect")
	}

	got = client.KnownChannelHashes()
	if len(got) != 1 || got[0] != wantPubHash {
		t.Fatalf("expected stale slot 3 cleared on reconnect leaving only slot 0, got %v", got)
	}

	var buf bytes.Buffer
	if err := reg.WritePrometheus(&buf, metrics.Snapshot{UpstreamConnected: true}); err != nil {
		t.Fatal(err)
	}
	out := buf.String()
	if !strings.Contains(out, `meshcore_rf_channel_packets_total{status="known"} 1`) {
		t.Fatalf("expected known packet count 1, got:\n%s", out)
	}
}

func TestHandshakeClampsMaxChannelsTo64(t *testing.T) {
	var probed []byte
	var mu sync.Mutex
	addr := fakeHandshakeRadio(t, func(conn net.Conn) {
		// 1. CMD_DEVICE_QUERY -> RESP_CODE_DEVICE_INFO with max_channels = 200
		if _, err := framing.ReadClientFrame(conn); err != nil {
			return
		}
		_ = framing.WriteRadioFrame(conn, []byte{framing.RESP_CODE_DEVICE_INFO, 3, 1, 200})
		// 2. CMD_APP_START -> RESP_CODE_SELF_INFO
		if _, err := framing.ReadClientFrame(conn); err != nil {
			return
		}
		_ = framing.WriteRadioFrame(conn, []byte{framing.RESP_CODE_SELF_INFO, 1})
		// 3. Respond to CMD_GET_CHANNEL probes
		for {
			cmd, err := framing.ReadClientFrame(conn)
			if err != nil {
				return
			}
			if cmd[0] == framing.CMD_GET_CHANNEL && len(cmd) >= 2 {
				mu.Lock()
				probed = append(probed, cmd[1])
				mu.Unlock()
				resp := make([]byte, 50)
				resp[0] = framing.RESP_CODE_CHANNEL_INFO
				resp[1] = cmd[1]
				_ = framing.WriteRadioFrame(conn, resp)
			}
		}
	})

	client := New(addr.String(), WithReconnectDelay(50*time.Millisecond))
	defer client.Close()

	for i := 0; i < 100 && !client.Connected(); i++ {
		time.Sleep(15 * time.Millisecond)
	}
	if !client.Connected() {
		t.Fatal("client failed to connect")
	}

	mu.Lock()
	defer mu.Unlock()
	if len(probed) != 64 {
		t.Fatalf("expected max_channels=200 clamped to 64 probes, got %d", len(probed))
	}
	if probed[0] != 0 || probed[63] != 63 {
		t.Fatalf("unexpected probed range: first=%d last=%d", probed[0], probed[len(probed)-1])
	}
}
