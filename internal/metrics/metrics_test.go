package metrics

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestRegistryPrometheusExposition(t *testing.T) {
	reg := NewRegistry()

	reg.IncUpstreamReconnects()
	reg.IncUpstreamReconnects()
	reg.RecordUpstreamCommand(4, "ok", 5*time.Millisecond)
	reg.RecordUpstreamCommand(4, "err", 250*time.Millisecond)
	reg.RecordUpstreamCommand(20, "timeout", 5*time.Second)

	reg.IncDownstreamCommand("phone-chat", "chat", "permit")
	reg.IncDownstreamCommand("phone-chat", "chat", "virtualize")
	reg.IncDownstreamCommand("metrics-observer", "observer", "deny")
	reg.IncDownstreamDisconnect("phone-chat", "eof")
	reg.IncDownstreamDisconnect("phone-chat", "push_queue_overflow")

	reg.IncPushFrame(0x80)
	reg.IncPushFrame(0x83)
	reg.IncPushFrame(0x88)
	reg.IncPushFrame(0x88)

	reg.IncRFPacket(RouteTypeName(0x01), PayloadTypeName(0x04))
	reg.IncRFPacket(RouteTypeName(0x02), PayloadTypeName(0x02))

	reg.IncAdvertPathQuery(true)
	reg.IncAdvertPathQuery(true)
	reg.IncAdvertPathQuery(false)

	snap := Snapshot{
		UpstreamConnected: true,
		RingBufferHead:    42,
		RingBufferOldest:  10,
		RingBufferSize:    33,
		CachedPaths:       18,
		ListenerSessions: []ListenerSessionCount{
			{Listener: "phone-chat", Role: "chat", Count: 2},
			{Listener: "home-assistant", Role: "operator", Count: 1},
		},
		Cursors: []CursorSnapshot{
			{Group: "phone", SeqID: 40, Unread: 2},
			{Group: "ha", SeqID: 42, Unread: 0},
		},
	}

	var buf bytes.Buffer
	if err := reg.WritePrometheus(&buf, snap); err != nil {
		t.Fatalf("WritePrometheus failed: %v", err)
	}
	out := buf.String()

	expectedSubstrings := []string{
		"# HELP meshcore_upstream_connected",
		"# TYPE meshcore_upstream_connected gauge",
		"meshcore_upstream_connected 1\n",
		"meshcore_upstream_reconnects_total 2\n",
		`meshcore_upstream_commands_total{opcode="4",status="ok"} 1`,
		`meshcore_upstream_commands_total{opcode="4",status="err"} 1`,
		`meshcore_upstream_commands_total{opcode="20",status="timeout"} 1`,
		`meshcore_upstream_command_duration_seconds_bucket{le="0.005"} 1`,
		`meshcore_upstream_command_duration_seconds_bucket{le="0.25"} 2`,
		`meshcore_upstream_command_duration_seconds_bucket{le="5"} 3`,
		`meshcore_upstream_command_duration_seconds_bucket{le="+Inf"} 3`,
		`meshcore_upstream_command_duration_seconds_count 3`,
		`meshcore_downstream_active_sessions{listener="home-assistant",role="operator"} 1`,
		`meshcore_downstream_active_sessions{listener="phone-chat",role="chat"} 2`,
		`meshcore_downstream_commands_total{listener="metrics-observer",role="observer",action="deny"} 1`,
		`meshcore_downstream_commands_total{listener="phone-chat",role="chat",action="permit"} 1`,
		`meshcore_downstream_commands_total{listener="phone-chat",role="chat",action="virtualize"} 1`,
		`meshcore_downstream_disconnects_total{listener="phone-chat",reason="eof"} 1`,
		`meshcore_downstream_disconnects_total{listener="phone-chat",reason="push_queue_overflow"} 1`,
		`meshcore_push_frames_total{opcode="0x80"} 1`,
		`meshcore_push_frames_total{opcode="0x83"} 1`,
		`meshcore_push_frames_total{opcode="0x88"} 2`,
		`meshcore_rf_packets_total{route_type="direct",payload_type="txt_msg"} 1`,
		`meshcore_rf_packets_total{route_type="flood",payload_type="advert"} 1`,
		"meshcore_ring_buffer_head_seq_id 42\n",
		"meshcore_ring_buffer_oldest_seq_id 10\n",
		"meshcore_ring_buffer_size 33\n",
		`meshcore_cursor_seq_id{cursor_group="ha"} 42`,
		`meshcore_cursor_seq_id{cursor_group="phone"} 40`,
		`meshcore_cursor_unread_messages{cursor_group="ha"} 0`,
		`meshcore_cursor_unread_messages{cursor_group="phone"} 2`,
		"meshcore_path_store_contacts 18\n",
		`meshcore_advert_path_queries_total{result="hit"} 2`,
		`meshcore_advert_path_queries_total{result="miss"} 1`,
	}

	for _, sub := range expectedSubstrings {
		if !strings.Contains(out, sub) {
			t.Errorf("expected Prometheus output to contain %q\nOutput:\n%s", sub, out)
		}
	}
}

func TestServerEndpointsAndCheckHealth(t *testing.T) {
	reg := NewRegistry()
	var connected atomic.Bool
	connected.Store(false)

	srv, err := NewServer("127.0.0.1:0", reg, func() Snapshot {
		return Snapshot{
			UpstreamConnected: connected.Load(),
			RingBufferHead:    7,
			CachedPaths:       3,
		}
	})
	if err != nil {
		t.Fatalf("NewServer failed: %v", err)
	}
	defer srv.Close()

	baseURL := "http://" + srv.Addr().String()

	// 1. /healthz returns 200 OK even when upstream is disconnected
	resp, err := http.Get(baseURL + "/healthz")
	if err != nil {
		t.Fatalf("GET /healthz failed: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on /healthz, got %d", resp.StatusCode)
	}
	var hr HealthResponse
	if err := json.Unmarshal(body, &hr); err != nil {
		t.Fatalf("invalid healthz JSON: %v", err)
	}
	if hr.Status != "ok" || hr.UpstreamConnected || hr.RingBufferHead != 7 || hr.CachedPaths != 3 {
		t.Fatalf("unexpected healthz payload: %+v", hr)
	}

	// CheckHealth succeeds against /healthz
	if err := CheckHealth(context.Background(), baseURL+"/healthz"); err != nil {
		t.Fatalf("CheckHealth against /healthz failed: %v", err)
	}

	// 2. /readyz returns 503 when upstream disconnected
	resp, err = http.Get(baseURL + "/readyz")
	if err != nil {
		t.Fatalf("GET /readyz failed: %v", err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 on /readyz when disconnected, got %d", resp.StatusCode)
	}
	if err := CheckHealth(context.Background(), baseURL+"/readyz"); err == nil {
		t.Fatal("expected CheckHealth to fail on 503 /readyz")
	}

	// 3. Connect upstream -> /readyz returns 200 OK
	connected.Store(true)
	resp, err = http.Get(baseURL + "/readyz")
	if err != nil {
		t.Fatalf("GET /readyz failed: %v", err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on /readyz when connected, got %d", resp.StatusCode)
	}

	// 4. /metrics content-type and body
	resp, err = http.Get(baseURL + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics failed: %v", err)
	}
	metricsBody, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on /metrics, got %d", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); ct != "text/plain; version=0.0.4; charset=utf-8" {
		t.Fatalf("unexpected /metrics Content-Type: %q", ct)
	}
	if !strings.Contains(string(metricsBody), "meshcore_upstream_connected 1\n") {
		t.Fatalf("expected meshcore_upstream_connected 1 in /metrics:\n%s", string(metricsBody))
	}

	// 5. Method not allowed on POST /metrics
	req := httptest.NewRequest(http.MethodPost, "/metrics", nil)
	rec := httptest.NewRecorder()
	srv.handleMetrics(rec, req)
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405 on POST /metrics, got %d", rec.Code)
	}
}

func TestNewLoggerLowercaseLevels(t *testing.T) {
	var buf bytes.Buffer
	logger := NewLogger("debug", "json", &buf)

	logger.Debug("dbg msg")
	logger.Info("info msg")
	logger.Warn("warn msg")
	logger.Error("err msg")

	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != 4 {
		t.Fatalf("expected 4 JSON log lines, got %d: %s", len(lines), buf.String())
	}

	expectedLevels := []string{"debug", "info", "warn", "error"}
	for i, line := range lines {
		var record map[string]any
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatalf("line %d invalid JSON: %v", i, err)
		}
		if got, _ := record["level"].(string); got != expectedLevels[i] {
			t.Fatalf("line %d expected lowercase level %q, got %q", i, expectedLevels[i], got)
		}
	}

	// Text handler respects level filtering and lowercase levels
	buf.Reset()
	textLogger := NewLogger("warn", "text", &buf)
	textLogger.Info("should be filtered")
	textLogger.Warn("visible warning")
	out := buf.String()
	if strings.Contains(out, "should be filtered") {
		t.Fatalf("expected info log to be filtered at warn level: %s", out)
	}
	if !strings.Contains(out, "level=warn") {
		t.Fatalf("expected level=warn in text log: %s", out)
	}
}

func TestRegistryConcurrency(t *testing.T) {
	reg := NewRegistry()
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				reg.IncUpstreamReconnects()
				reg.RecordUpstreamCommand(byte(id+1), "ok", time.Millisecond)
				reg.IncDownstreamCommand("phone", "chat", "permit")
				reg.IncDownstreamDisconnect("phone", "eof")
				reg.IncPushFrame(0x88)
				reg.IncRFPacket("flood", "advert")
				reg.SetKnownChannelHashes([]uint8{0x11, uint8(i)})
				reg.RecordRFChannelPacket(byte(i))
				reg.IncHarvestedMessage("direct")
				reg.IncHarvestedMessage("channel")
				reg.IncAdvertPathQuery(i%2 == 0)
				reg.IncOutboundEcho("channel")
				reg.IncOutboundEcho("dm")
				reg.IncSendAck("routed")
				reg.IncSendAck("orphaned")
				reg.IncChannelCacheHit()
				reg.IncMessageDeduplicated()
				var b bytes.Buffer
				_ = reg.WritePrometheus(&b, Snapshot{UpstreamConnected: true})
			}
		}(g)
	}
	wg.Wait()
}

func TestPreRegisteredZeroSeriesAndLabelSanitization(t *testing.T) {
	reg := NewRegistry()
	reg.RegisterListener(`bad"listener\name`+"\nline2", "chat")
	reg.RegisterCursor(`group"with\slash` + "\nnewline")

	var buf bytes.Buffer
	if err := reg.WritePrometheus(&buf, Snapshot{}); err != nil {
		t.Fatalf("WritePrometheus failed: %v", err)
	}
	out := buf.String()

	expected := []string{
		`meshcore_downstream_active_sessions{listener="bad\"listener\\name\nline2",role="chat"} 0`,
		`meshcore_cursor_seq_id{cursor_group="group\"with\\slash\nnewline"} 0`,
		`meshcore_cursor_unread_messages{cursor_group="group\"with\\slash\nnewline"} 0`,
		`meshcore_advert_path_queries_total{result="hit"} 0`,
		`meshcore_advert_path_queries_total{result="miss"} 0`,
	}
	for _, want := range expected {
		if !strings.Contains(out, want) {
			t.Errorf("expected sanitized/pre-seeded output to contain %q\nOutput:\n%s", want, out)
		}
	}
}

func TestStorageErrorsCounterExposed(t *testing.T) {
	reg := NewRegistry()
	reg.IncStorageErrors()
	reg.IncStorageErrors()
	var buf bytes.Buffer
	if err := reg.WritePrometheus(&buf, Snapshot{}); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(buf.String(), "meshcore_storage_errors_total 2\n") {
		t.Fatalf("expected storage error counter in exposition, got:\n%s", buf.String())
	}
}

func TestChannelHashMetricsAndReclassification(t *testing.T) {
	reg := NewRegistry()

	// Seed known channel hash 0x11
	reg.SetKnownChannelHashes([]uint8{0x11})

	// Observe known hash 0x11 twice, and unknown hashes 0x22 (twice) and 0x33 (once)
	reg.RecordRFChannelPacket(0x11)
	reg.RecordRFChannelPacket(0x11)
	reg.RecordRFChannelPacket(0x22)
	reg.RecordRFChannelPacket(0x22)
	reg.RecordRFChannelPacket(0x33)

	reg.IncHarvestedMessage("direct")
	reg.IncHarvestedMessage("direct")
	reg.IncHarvestedMessage("channel")
	reg.IncHarvestedMessage("ignored")

	var buf bytes.Buffer
	if err := reg.WritePrometheus(&buf, Snapshot{}); err != nil {
		t.Fatalf("WritePrometheus failed: %v", err)
	}
	out := buf.String()

	expected := []string{
		`meshcore_rf_channel_packets_total{status="known"} 2`,
		`meshcore_rf_channel_packets_total{status="unknown"} 3`,
		`meshcore_rf_distinct_channel_hashes{status="known"} 1`,
		`meshcore_rf_distinct_channel_hashes{status="unknown"} 2`,
		`meshcore_harvested_messages_total{type="channel"} 1`,
		`meshcore_harvested_messages_total{type="direct"} 2`,
		"256-bucket birthday collisions",
	}
	for _, want := range expected {
		if !strings.Contains(out, want) {
			t.Errorf("expected output to contain %q\nOutput:\n%s", want, out)
		}
	}

	// Reclassify 0x22 as known via SetKnownChannelHashes (e.g. CMD_SET_CHANNEL)
	reg.SetKnownChannelHashes([]uint8{0x11, 0x22})
	reg.RecordRFChannelPacket(0x22)

	buf.Reset()
	if err := reg.WritePrometheus(&buf, Snapshot{}); err != nil {
		t.Fatalf("WritePrometheus after reclassify failed: %v", err)
	}
	out2 := buf.String()
	expected2 := []string{
		`meshcore_rf_channel_packets_total{status="known"} 3`,
		`meshcore_rf_channel_packets_total{status="unknown"} 3`,
		`meshcore_rf_distinct_channel_hashes{status="known"} 2`,
		`meshcore_rf_distinct_channel_hashes{status="unknown"} 1`,
	}
	for _, want := range expected2 {
		if !strings.Contains(out2, want) {
			t.Errorf("expected reclassified output to contain %q\nOutput:\n%s", want, out2)
		}
	}

	// Deterministic ordering check: "known" before "unknown", "channel" before "direct"
	if strings.Index(out2, `meshcore_rf_channel_packets_total{status="known"}`) > strings.Index(out2, `meshcore_rf_channel_packets_total{status="unknown"}`) {
		t.Errorf("expected status=known before status=unknown")
	}
	if strings.Index(out2, `meshcore_harvested_messages_total{type="channel"}`) > strings.Index(out2, `meshcore_harvested_messages_total{type="direct"}`) {
		t.Errorf("expected type=channel before type=direct")
	}
}

func TestMilestone5MetricsExposition(t *testing.T) {
	reg := NewRegistry()
	reg.IncOutboundEcho("channel")
	reg.IncOutboundEcho("channel")
	reg.IncOutboundEcho("dm")
	reg.IncOutboundEcho("unknown")
	reg.IncSendAck("routed")
	reg.IncSendAck("orphaned")
	reg.IncSendAck("orphaned")
	reg.IncChannelCacheHit()
	reg.IncChannelCacheHit()
	reg.IncChannelCacheHit()
	reg.IncMessageDeduplicated()

	var buf bytes.Buffer
	if err := reg.WritePrometheus(&buf, Snapshot{}); err != nil {
		t.Fatalf("WritePrometheus failed: %v", err)
	}
	out := buf.String()
	expected := []string{
		`meshcore_outbound_echoes_total{kind="channel"} 2`,
		`meshcore_outbound_echoes_total{kind="dm"} 1`,
		`meshcore_send_acks_total{outcome="routed"} 1`,
		`meshcore_send_acks_total{outcome="orphaned"} 2`,
		"meshcore_channel_cache_hits_total 3\n",
		"meshcore_messages_deduplicated_total 1\n",
	}
	for _, want := range expected {
		if !strings.Contains(out, want) {
			t.Errorf("expected output to contain %q\nOutput:\n%s", want, out)
		}
	}
}
