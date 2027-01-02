package mockradio

import (
	"bytes"
	"encoding/binary"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/mhutchinson/meshcore-proxy/internal/framing"
)

func TestSingleSocketEviction(t *testing.T) {
	server, err := New()
	if err != nil {
		t.Fatalf("failed to create server: %v", err)
	}
	defer server.Close()

	addr := server.Addr().String()

	// Client 1 connects
	c1, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("c1 failed to dial: %v", err)
	}
	defer c1.Close()

	// Small delay to ensure c1 is registered as active
	time.Sleep(20 * time.Millisecond)

	// Send CMD_APP_START from c1
	if err := framing.WriteClientFrame(c1, []byte{framing.CMD_APP_START}); err != nil {
		t.Fatalf("c1 WriteClientFrame failed: %v", err)
	}
	resp, err := framing.ReadRadioFrame(c1)
	if err != nil || resp[0] != framing.RESP_CODE_SELF_INFO {
		t.Fatalf("c1 expected RESP_CODE_SELF_INFO, got %v, err %v", resp, err)
	}

	// Client 2 connects -> should evict Client 1
	c2, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("c2 failed to dial: %v", err)
	}
	defer c2.Close()

	// Wait for eviction to take effect
	time.Sleep(30 * time.Millisecond)

	if server.EvictedConnections() != 1 {
		t.Fatalf("expected 1 evicted connection, got %d", server.EvictedConnections())
	}

	// Client 1 should now read EOF or closed error
	_ = c1.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
	_, err = framing.ReadRadioFrame(c1)
	if err == nil {
		t.Fatalf("expected error/EOF on evicted c1, got nil")
	}

	// Client 2 should be active and able to communicate
	if err := framing.WriteClientFrame(c2, []byte{framing.CMD_APP_START}); err != nil {
		t.Fatalf("c2 WriteClientFrame failed: %v", err)
	}
	resp, err = framing.ReadRadioFrame(c2)
	if err != nil || resp[0] != framing.RESP_CODE_SELF_INFO {
		t.Fatalf("c2 expected RESP_CODE_SELF_INFO, got %v, err %v", resp, err)
	}
}

func TestDestructiveSRAMQueuePop(t *testing.T) {
	server, err := New()
	if err != nil {
		t.Fatalf("failed to create server: %v", err)
	}
	defer server.Close()

	c, err := net.Dial("tcp", server.Addr().String())
	if err != nil {
		t.Fatalf("failed to dial: %v", err)
	}
	defer c.Close()

	// 1. Negotiate Protocol Version 3
	if err := framing.WriteClientFrame(c, []byte{framing.CMD_DEVICE_QUERY, 3}); err != nil {
		t.Fatalf("WriteClientFrame CMD_DEVICE_QUERY failed: %v", err)
	}
	resp, err := framing.ReadRadioFrame(c)
	if err != nil || resp[0] != framing.RESP_CODE_DEVICE_INFO {
		t.Fatalf("expected RESP_CODE_DEVICE_INFO, got %v, err %v", resp, err)
	}

	// 2. Queue incoming direct message with push notify
	directBody := []byte("hello direct message")
	server.QueueIncomingMessage(false, directBody, true)

	// Active client should immediately receive PUSH_CODE_MSG_WAITING (0x83)
	pushFrame, err := framing.ReadRadioFrame(c)
	if err != nil || pushFrame[0] != framing.PUSH_CODE_MSG_WAITING {
		t.Fatalf("expected PUSH_CODE_MSG_WAITING, got %v, err %v", pushFrame, err)
	}

	if server.QueueDepth() != 1 {
		t.Fatalf("expected QueueDepth 1, got %d", server.QueueDepth())
	}

	// 3. Destructively pop via CMD_SYNC_NEXT_MESSAGE
	if err := framing.WriteClientFrame(c, []byte{framing.CMD_SYNC_NEXT_MESSAGE}); err != nil {
		t.Fatalf("write CMD_SYNC_NEXT_MESSAGE failed: %v", err)
	}
	syncResp, err := framing.ReadRadioFrame(c)
	if err != nil {
		t.Fatalf("read sync response failed: %v", err)
	}
	if syncResp[0] != framing.RESP_CODE_CONTACT_MSG_RECV_V3 {
		t.Fatalf("expected RESP_CODE_CONTACT_MSG_RECV_V3 (16), got %d", syncResp[0])
	}
	if !bytes.Equal(syncResp[1:], directBody) {
		t.Fatalf("body mismatch: got %q, want %q", syncResp[1:], directBody)
	}

	// 4. Second CMD_SYNC_NEXT_MESSAGE should yield RESP_CODE_NO_MORE_MESSAGES (10)
	if err := framing.WriteClientFrame(c, []byte{framing.CMD_SYNC_NEXT_MESSAGE}); err != nil {
		t.Fatalf("write second CMD_SYNC_NEXT_MESSAGE failed: %v", err)
	}
	noMoreResp, err := framing.ReadRadioFrame(c)
	if err != nil {
		t.Fatalf("read second sync response failed: %v", err)
	}
	if noMoreResp[0] != framing.RESP_CODE_NO_MORE_MESSAGES {
		t.Fatalf("expected RESP_CODE_NO_MORE_MESSAGES (10), got %d", noMoreResp[0])
	}

	if server.QueueDepth() != 0 {
		t.Fatalf("expected QueueDepth 0, got %d", server.QueueDepth())
	}

	// 5. Test raw message frame queueing
	rawPayload := []byte{framing.RESP_CODE_CHANNEL_DATA_RECV, 0xAA, 0xBB, 0xCC}
	server.QueueRawMessageFrame(rawPayload, false)

	if err := framing.WriteClientFrame(c, []byte{framing.CMD_SYNC_NEXT_MESSAGE}); err != nil {
		t.Fatalf("write third CMD_SYNC_NEXT_MESSAGE failed: %v", err)
	}
	rawResp, err := framing.ReadRadioFrame(c)
	if err != nil {
		t.Fatalf("read raw sync response failed: %v", err)
	}
	if !bytes.Equal(rawResp, rawPayload) {
		t.Fatalf("raw payload mismatch: got %v, want %v", rawResp, rawPayload)
	}
}

func TestLegacyProtocolVersionFormatting(t *testing.T) {
	// Default protocol version is 1 (< 3)
	server, err := New()
	if err != nil {
		t.Fatalf("failed to create server: %v", err)
	}
	defer server.Close()

	c, err := net.Dial("tcp", server.Addr().String())
	if err != nil {
		t.Fatalf("failed to dial: %v", err)
	}
	defer c.Close()

	// Queue channel message without setting V3
	chanBody := []byte("broadcast text")
	server.QueueIncomingMessage(true, chanBody, false)

	if err := framing.WriteClientFrame(c, []byte{framing.CMD_SYNC_NEXT_MESSAGE}); err != nil {
		t.Fatalf("write CMD_SYNC_NEXT_MESSAGE failed: %v", err)
	}
	resp, err := framing.ReadRadioFrame(c)
	if err != nil {
		t.Fatalf("read sync response failed: %v", err)
	}
	if resp[0] != framing.RESP_CODE_CHANNEL_MSG_RECV {
		t.Fatalf("expected RESP_CODE_CHANNEL_MSG_RECV (8), got %d", resp[0])
	}
	if !bytes.Equal(resp[1:], chanBody) {
		t.Fatalf("body mismatch: got %q, want %q", resp[1:], chanBody)
	}
}

func TestMidStreamAppStartAbortHazard(t *testing.T) {
	server, err := New(
		WithContactStreamDelay(30 * time.Millisecond),
		WithContacts([][]byte{
			[]byte("Contact 1"),
			[]byte("Contact 2"),
			[]byte("Contact 3"),
			[]byte("Contact 4"),
			[]byte("Contact 5"),
		}),
	)
	if err != nil {
		t.Fatalf("failed to create server: %v", err)
	}
	defer server.Close()

	c, err := net.Dial("tcp", server.Addr().String())
	if err != nil {
		t.Fatalf("failed to dial: %v", err)
	}
	defer c.Close()

	// 1. Request contacts stream
	if err := framing.WriteClientFrame(c, []byte{framing.CMD_GET_CONTACTS}); err != nil {
		t.Fatalf("write CMD_GET_CONTACTS failed: %v", err)
	}

	// 2. Read RESP_CODE_CONTACTS_START (2)
	frame1, err := framing.ReadRadioFrame(c)
	if err != nil || frame1[0] != framing.RESP_CODE_CONTACTS_START {
		t.Fatalf("expected RESP_CODE_CONTACTS_START (2), got %v, err %v", frame1, err)
	}

	// 3. Read first intermediate contact (3)
	frame2, err := framing.ReadRadioFrame(c)
	if err != nil || frame2[0] != framing.RESP_CODE_CONTACT {
		t.Fatalf("expected RESP_CODE_CONTACT (3), got %v, err %v", frame2, err)
	}

	// 4. Interleave CMD_APP_START (1) while stream is actively running!
	if err := framing.WriteClientFrame(c, []byte{framing.CMD_APP_START}); err != nil {
		t.Fatalf("write CMD_APP_START failed: %v", err)
	}

	// 5. Next frame received MUST be RESP_CODE_SELF_INFO (5)
	selfInfo, err := framing.ReadRadioFrame(c)
	if err != nil || selfInfo[0] != framing.RESP_CODE_SELF_INFO {
		t.Fatalf("expected RESP_CODE_SELF_INFO (5), got %v, err %v", selfInfo, err)
	}

	// 6. Verify AbortedStreams counter incremented
	if server.AbortedStreams() != 1 {
		t.Fatalf("expected AbortedStreams == 1, got %d", server.AbortedStreams())
	}

	// 7. Verify NO more contact frames or RESP_CODE_END_OF_CONTACTS arrive
	_ = c.SetReadDeadline(time.Now().Add(80 * time.Millisecond))
	extraFrame, err := framing.ReadRadioFrame(c)
	if err == nil {
		t.Fatalf("expected timeout/no frames after stream abort, but got frame opcode: %d", extraFrame[0])
	}
}

func TestConcurrentPushDuringContactStreaming(t *testing.T) {
	contacts := make([][]byte, 20)
	for i := range contacts {
		contacts[i] = []byte("Contact Entry")
	}

	server, err := New(
		WithContactStreamDelay(5 * time.Millisecond),
		WithContacts(contacts),
	)
	if err != nil {
		t.Fatalf("failed to create server: %v", err)
	}
	defer server.Close()

	c, err := net.Dial("tcp", server.Addr().String())
	if err != nil {
		t.Fatalf("failed to dial: %v", err)
	}
	defer c.Close()

	if err := framing.WriteClientFrame(c, []byte{framing.CMD_GET_CONTACTS}); err != nil {
		t.Fatalf("write CMD_GET_CONTACTS failed: %v", err)
	}

	var wg sync.WaitGroup
	wg.Add(2)

	// Concurrently inject push adverts
	go func() {
		defer wg.Done()
		for i := 0; i < 5; i++ {
			time.Sleep(10 * time.Millisecond)
			_ = server.EmitPush(framing.PUSH_CODE_ADVERT, []byte("node-advert"))
		}
	}()

	// Concurrently inject queued messages with push notify
	go func() {
		defer wg.Done()
		for i := 0; i < 5; i++ {
			time.Sleep(12 * time.Millisecond)
			server.QueueIncomingMessage(false, []byte("concurrent message"), true)
		}
	}()

	// Client reader loop consumes frames until end of contacts or timeout
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
		for {
			frame, err := framing.ReadRadioFrame(c)
			if err != nil {
				return
			}
			if frame[0] == framing.RESP_CODE_END_OF_CONTACTS {
				return
			}
		}
	}()

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for contact stream completion")
	}

	wg.Wait()
}

func TestOutboundMessagesAndOpcodeRecording(t *testing.T) {
	server, err := New()
	if err != nil {
		t.Fatalf("failed to create server: %v", err)
	}
	defer server.Close()

	c, err := net.Dial("tcp", server.Addr().String())
	if err != nil {
		t.Fatalf("failed to dial: %v", err)
	}
	defer c.Close()

	// 1. Text messages
	txtCmd := []byte{framing.CMD_SEND_TXT_MSG, 0x01, 'H', 'i'}
	if err := framing.WriteClientFrame(c, txtCmd); err != nil {
		t.Fatalf("WriteClientFrame CMD_SEND_TXT_MSG failed: %v", err)
	}
	resp, err := framing.ReadRadioFrame(c)
	if err != nil || len(resp) != 10 || resp[0] != framing.RESP_CODE_SENT {
		t.Fatalf("expected 10-byte RESP_CODE_SENT, got %v, err %v", resp, err)
	}
	if resp[1] != 0 {
		t.Fatalf("expected is_flood=0, got %d", resp[1])
	}
	if tag := binary.LittleEndian.Uint32(resp[2:6]); tag == 0 {
		t.Fatalf("expected non-zero tag_or_ack")
	}
	if timeoutMS := binary.LittleEndian.Uint32(resp[6:10]); timeoutMS != 5000 {
		t.Fatalf("expected est_timeout_ms=5000, got %d", timeoutMS)
	}

	chanTxtCmd := []byte{framing.CMD_SEND_CHANNEL_TXT_MSG, 0x02, 'B', 'y', 'e'}
	if err := framing.WriteClientFrame(c, chanTxtCmd); err != nil {
		t.Fatalf("WriteClientFrame CMD_SEND_CHANNEL_TXT_MSG failed: %v", err)
	}
	resp, err = framing.ReadRadioFrame(c)
	if err != nil || len(resp) != 1 || resp[0] != framing.RESP_CODE_OK {
		t.Fatalf("expected 1-byte RESP_CODE_OK, got %v, err %v", resp, err)
	}

	sent := server.SentMessages()
	if len(sent) != 2 {
		t.Fatalf("expected 2 sent messages, got %d", len(sent))
	}
	if !bytes.Equal(sent[0], txtCmd) || !bytes.Equal(sent[1], chanTxtCmd) {
		t.Fatalf("sent messages mismatch")
	}

	// 2. Administrative opcodes
	opcodes := []byte{
		framing.CMD_SET_DEVICE_TIME,
		framing.CMD_ADD_UPDATE_CONTACT,
		framing.CMD_SET_CHANNEL,
		framing.CMD_EXPORT_PRIVATE_KEY,
		framing.CMD_FACTORY_RESET,
	}

	for _, op := range opcodes {
		if err := framing.WriteClientFrame(c, []byte{op}); err != nil {
			t.Fatalf("WriteClientFrame op %d failed: %v", op, err)
		}
		r, err := framing.ReadRadioFrame(c)
		if err != nil || r[0] != framing.RESP_CODE_OK {
			t.Fatalf("expected RESP_CODE_OK for op %d, got %v, err %v", op, r, err)
		}
	}

	received := server.ReceivedCommands()
	expectedOpcodes := append([]byte{framing.CMD_SEND_TXT_MSG, framing.CMD_SEND_CHANNEL_TXT_MSG}, opcodes...)
	if !bytes.Equal(received, expectedOpcodes) {
		t.Fatalf("received commands mismatch: got %v, want %v", received, expectedOpcodes)
	}
}

func TestFaultInjectionAndDisconnect(t *testing.T) {
	server, err := New()
	if err != nil {
		t.Fatalf("failed to create server: %v", err)
	}
	defer server.Close()

	// EmitPush without client returns ErrNoClient
	if err := server.EmitPush(framing.PUSH_CODE_ADVERT, []byte("adv")); !errors.Is(err, ErrNoClient) {
		t.Fatalf("expected ErrNoClient, got: %v", err)
	}

	c, err := net.Dial("tcp", server.Addr().String())
	if err != nil {
		t.Fatalf("failed to dial: %v", err)
	}
	defer c.Close()

	time.Sleep(20 * time.Millisecond)

	// EmitPush with connected client succeeds
	if err := server.EmitPush(framing.PUSH_CODE_ADVERT, []byte("payload")); err != nil {
		t.Fatalf("EmitPush failed: %v", err)
	}
	pushResp, err := framing.ReadRadioFrame(c)
	if err != nil || pushResp[0] != framing.PUSH_CODE_ADVERT {
		t.Fatalf("expected PUSH_CODE_ADVERT, got %v, err %v", pushResp, err)
	}

	// Test ResponseDelay
	server.SetResponseDelay(50 * time.Millisecond)
	start := time.Now()
	if err := framing.WriteClientFrame(c, []byte{framing.CMD_GET_DEVICE_TIME}); err != nil {
		t.Fatalf("write failed: %v", err)
	}
	_, err = framing.ReadRadioFrame(c)
	if err != nil {
		t.Fatalf("read failed: %v", err)
	}
	if elapsed := time.Since(start); elapsed < 40*time.Millisecond {
		t.Fatalf("expected response delay >= 40ms, got %v", elapsed)
	}

	// Test DisconnectActiveClient
	server.DisconnectActiveClient()
	_ = c.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
	_, err = framing.ReadRadioFrame(c)
	if err == nil {
		t.Fatalf("expected read error/EOF after DisconnectActiveClient, got nil")
	}
}

func TestSRAMQueueCapacityEviction(t *testing.T) {
	server, err := New()
	if err != nil {
		t.Fatalf("failed to create server: %v", err)
	}
	defer server.Close()

	// Push 260 messages into 256-capacity queue
	for i := 0; i < 260; i++ {
		server.QueueIncomingMessage(false, []byte{byte(i)}, false)
	}

	if server.QueueDepth() != MaxSRAMQueueCapacity {
		t.Fatalf("expected QueueDepth %d, got %d", MaxSRAMQueueCapacity, server.QueueDepth())
	}

	c, err := net.Dial("tcp", server.Addr().String())
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	defer c.Close()

	// First popped message should be message 4 (0..3 were evicted)
	if err := framing.WriteClientFrame(c, []byte{framing.CMD_SYNC_NEXT_MESSAGE}); err != nil {
		t.Fatalf("write failed: %v", err)
	}
	resp, err := framing.ReadRadioFrame(c)
	if err != nil {
		t.Fatalf("read failed: %v", err)
	}
	if resp[1] != 4 {
		t.Fatalf("expected oldest non-evicted payload 4, got %d", resp[1])
	}
}

func TestAdvertPath16EntryMRUEviction(t *testing.T) {
	server, err := New()
	if err != nil {
		t.Fatalf("failed to create server: %v", err)
	}
	defer server.Close()

	c, err := net.Dial("tcp", server.Addr().String())
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	defer c.Close()

	time.Sleep(20 * time.Millisecond)

	// Inject 18 adverts; oldest 2 should be evicted from 16-entry SRAM ring
	var keys [18][32]byte
	for i := 0; i < 18; i++ {
		keys[i][0] = byte(i + 1)
		server.InjectAdvertWithPath(keys[i], 0x01, []byte{byte(0xAA + i)}, 10, -70)
		// Drain 0x88 and 0x80 frames
		_, _ = framing.ReadRadioFrame(c)
		_, _ = framing.ReadRadioFrame(c)
	}

	// Query key 0 (evicted) -> RESP_CODE_ERR (ERR_CODE_NOT_FOUND)
	cmd0 := append([]byte{framing.CMD_GET_ADVERT_PATH, 0}, keys[0][:]...)
	_ = framing.WriteClientFrame(c, cmd0)
	r0, err := framing.ReadRadioFrame(c)
	if err != nil || r0[0] != framing.RESP_CODE_ERR || len(r0) < 2 || r0[1] != framing.ERR_CODE_NOT_FOUND {
		t.Fatalf("expected ERR_CODE_NOT_FOUND for evicted advert, got %v, err %v", r0, err)
	}

	// Query key 17 (retained) -> RESP_CODE_ADVERT_PATH
	cmd17 := append([]byte{framing.CMD_GET_ADVERT_PATH, 0}, keys[17][:]...)
	_ = framing.WriteClientFrame(c, cmd17)
	r17, err := framing.ReadRadioFrame(c)
	if err != nil || r17[0] != framing.RESP_CODE_ADVERT_PATH || r17[5] != 0x01 || r17[6] != byte(0xAA+17) {
		t.Fatalf("expected RESP_CODE_ADVERT_PATH for retained advert, got %v, err %v", r17, err)
	}
}

func TestChannelGetAndSet(t *testing.T) {
	var secret [16]byte
	for i := range secret {
		secret[i] = byte(i + 1)
	}
	server, err := New(WithChannel(0, "Public", secret))
	if err != nil {
		t.Fatalf("failed to create server: %v", err)
	}
	defer server.Close()

	c, err := net.Dial("tcp", server.Addr().String())
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	defer c.Close()

	// Get slot 0
	_ = framing.WriteClientFrame(c, []byte{framing.CMD_GET_CHANNEL, 0})
	r0, err := framing.ReadRadioFrame(c)
	if err != nil || len(r0) != 50 || r0[0] != framing.RESP_CODE_CHANNEL_INFO || r0[1] != 0 {
		t.Fatalf("expected 50-byte RESP_CODE_CHANNEL_INFO for slot 0, got %v, err %v", r0, err)
	}
	if !bytes.HasPrefix(r0[2:34], []byte("Public\x00")) || !bytes.Equal(r0[34:50], secret[:]) {
		t.Fatalf("slot 0 mismatch: name=%q secret=%x", r0[2:34], r0[34:50])
	}

	// Set slot 2 via CMD_SET_CHANNEL
	setCmd := make([]byte, 50)
	setCmd[0] = framing.CMD_SET_CHANNEL
	setCmd[1] = 2
	copy(setCmd[2:34], "#ops")
	for i := 34; i < 50; i++ {
		setCmd[i] = 0xAA
	}
	_ = framing.WriteClientFrame(c, setCmd)
	okResp, err := framing.ReadRadioFrame(c)
	if err != nil || okResp[0] != framing.RESP_CODE_OK {
		t.Fatalf("expected RESP_CODE_OK for CMD_SET_CHANNEL, got %v, err %v", okResp, err)
	}

	// Read back slot 2
	_ = framing.WriteClientFrame(c, []byte{framing.CMD_GET_CHANNEL, 2})
	r2, err := framing.ReadRadioFrame(c)
	if err != nil || len(r2) != 50 || r2[0] != framing.RESP_CODE_CHANNEL_INFO || r2[1] != 2 {
		t.Fatalf("expected 50-byte RESP_CODE_CHANNEL_INFO for slot 2, got %v, err %v", r2, err)
	}
	if !bytes.HasPrefix(r2[2:34], []byte("#ops\x00")) || !bytes.Equal(r2[34:50], setCmd[34:50]) {
		t.Fatalf("slot 2 mismatch")
	}

	// Out-of-range slot 8 -> ERR_CODE_NOT_FOUND
	_ = framing.WriteClientFrame(c, []byte{framing.CMD_GET_CHANNEL, 8})
	errResp, err := framing.ReadRadioFrame(c)
	if err != nil || errResp[0] != framing.RESP_CODE_ERR || len(errResp) < 2 || errResp[1] != framing.ERR_CODE_NOT_FOUND {
		t.Fatalf("expected ERR_CODE_NOT_FOUND for slot 8, got %v, err %v", errResp, err)
	}
}

func TestSelfInfoNodeNameAtOffset58(t *testing.T) {
	server, err := New()
	if err != nil {
		t.Fatalf("failed to create server: %v", err)
	}
	defer server.Close()

	c, err := net.Dial("tcp", server.Addr().String())
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	defer c.Close()

	if err := framing.WriteClientFrame(c, []byte{framing.CMD_APP_START}); err != nil {
		t.Fatalf("write CMD_APP_START failed: %v", err)
	}
	selfInfo, err := framing.ReadRadioFrame(c)
	if err != nil || len(selfInfo) < 59 || selfInfo[0] != framing.RESP_CODE_SELF_INFO {
		t.Fatalf("expected >=59 byte RESP_CODE_SELF_INFO, got %v, err %v", selfInfo, err)
	}
	if string(selfInfo[58:]) != "MOCK-RADIO" {
		t.Fatalf("expected node_name 'MOCK-RADIO' at offset 58, got %q", selfInfo[58:])
	}

	if err := framing.WriteClientFrame(c, append([]byte{framing.CMD_SET_ADVERT_NAME}, []byte("MyNode")...)); err != nil {
		t.Fatalf("write CMD_SET_ADVERT_NAME failed: %v", err)
	}
	okResp, err := framing.ReadRadioFrame(c)
	if err != nil || okResp[0] != framing.RESP_CODE_OK {
		t.Fatalf("expected RESP_CODE_OK, got %v, err %v", okResp, err)
	}

	if err := framing.WriteClientFrame(c, []byte{framing.CMD_APP_START}); err != nil {
		t.Fatalf("write CMD_APP_START failed: %v", err)
	}
	updated, err := framing.ReadRadioFrame(c)
	if err != nil || len(updated) != 58+len("MyNode") {
		t.Fatalf("expected %d byte RESP_CODE_SELF_INFO, got len=%d err=%v", 58+len("MyNode"), len(updated), err)
	}
	if string(updated[58:]) != "MyNode" {
		t.Fatalf("expected updated node_name 'MyNode' at offset 58, got %q", updated[58:])
	}
}
