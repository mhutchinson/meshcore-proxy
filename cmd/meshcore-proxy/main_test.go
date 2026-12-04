package main

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mhutchinson/meshcore-proxy/internal/framing"
	"github.com/mhutchinson/meshcore-proxy/internal/mockradio"
)

func TestMainSmoke(t *testing.T) {
	if Version == "" {
		t.Fatal("expected non-empty version")
	}
}

func TestVersionFlag(t *testing.T) {
	for _, flagArg := range []string{"--version", "-version"} {
		if err := run(context.Background(), []string{flagArg}); err != nil {
			t.Fatalf("run(%q) failed: %v", flagArg, err)
		}
	}
}

func TestProxyServerE2EStartupAndShutdown(t *testing.T) {
	radio, err := mockradio.New()
	if err != nil {
		t.Fatalf("failed to start mockradio: %v", err)
	}
	defer radio.Close()

	// Find free local port for listener
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to find free port: %v", err)
	}
	listenerAddr := ln.Addr().String()
	_ = ln.Close()

	dir := t.TempDir()
	configContent := fmt.Sprintf(`
upstream:
  address: %q
  reconnect_delay: 50ms
  command_timeout: 1s

storage:
  dir: %q
  ring_buffer_capacity: 100

listeners:
  - name: "test-chat"
    role: "chat"
    bind: %q
    cursor_group: "phone"
`, radio.Addr().String(), dir, listenerAddr)

	configPath := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(configPath, []byte(configContent), 0644); err != nil {
		t.Fatalf("failed to write config: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	errCh := make(chan error, 1)
	go func() {
		errCh <- run(ctx, []string{"--config", configPath})
	}()

	// Connect to listener
	var conn net.Conn
	for i := 0; i < 20; i++ {
		time.Sleep(25 * time.Millisecond)
		conn, err = net.Dial("tcp", listenerAddr)
		if err == nil {
			break
		}
	}
	if err != nil {
		t.Fatalf("failed to connect to proxy listener at %s: %v", listenerAddr, err)
	}
	defer conn.Close()

	// Virtualized CMD_APP_START
	if err := framing.WriteClientFrame(conn, []byte{framing.CMD_APP_START}); err != nil {
		t.Fatalf("write CMD_APP_START failed: %v", err)
	}
	resp, err := framing.ReadRadioFrame(conn)
	if err != nil || resp[0] != framing.RESP_CODE_SELF_INFO {
		t.Fatalf("expected RESP_CODE_SELF_INFO, got %v, err %v", resp, err)
	}

	// Trigger shutdown
	cancel()

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("run returned error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for graceful shutdown")
	}
}

func TestProxyMetricsAndHealthcheckCLI(t *testing.T) {
	radio, err := mockradio.New()
	if err != nil {
		t.Fatalf("failed to start mockradio: %v", err)
	}
	defer radio.Close()

	ln1, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to find free listener port: %v", err)
	}
	listenerAddr := ln1.Addr().String()
	_ = ln1.Close()

	ln2, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to find free metrics port: %v", err)
	}
	metricsAddr := ln2.Addr().String()
	_ = ln2.Close()

	dir := t.TempDir()
	configContent := fmt.Sprintf(`
upstream:
  address: %q
  reconnect_delay: 50ms
  command_timeout: 1s

storage:
  dir: %q
  ring_buffer_capacity: 100

logging:
  level: "info"
  format: "json"

metrics:
  bind: %q

listeners:
  - name: "test-chat"
    role: "chat"
    bind: %q
    cursor_group: "phone"
`, radio.Addr().String(), dir, metricsAddr, listenerAddr)

	configPath := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(configPath, []byte(configContent), 0644); err != nil {
		t.Fatalf("failed to write config: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	errCh := make(chan error, 1)
	go func() {
		errCh <- run(ctx, []string{"--config", configPath})
	}()

	healthURL := fmt.Sprintf("http://%s/healthz", metricsAddr)
	var hcErr error
	for i := 0; i < 30; i++ {
		time.Sleep(25 * time.Millisecond)
		hcErr = run(context.Background(), []string{"--healthcheck", healthURL})
		if hcErr == nil {
			break
		}
	}
	if hcErr != nil {
		t.Fatalf("expected --healthcheck to succeed, got: %v", hcErr)
	}

	resp, err := http.Get(fmt.Sprintf("http://%s/metrics", metricsAddr))
	if err != nil {
		t.Fatalf("GET /metrics failed: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if !strings.Contains(string(body), "meshcore_upstream_connected") {
		t.Fatalf("expected meshcore_upstream_connected in /metrics output:\n%s", string(body))
	}

	cancel()
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("run returned error: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for graceful shutdown")
	}

	// After shutdown, --healthcheck must return an error (exit 1)
	if err := run(context.Background(), []string{"--healthcheck", healthURL}); err == nil {
		t.Fatal("expected --healthcheck to fail after server shutdown")
	}
}
