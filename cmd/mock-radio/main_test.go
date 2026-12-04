package main

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/mhutchinson/meshcore-proxy/internal/framing"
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

func TestRunGracefulShutdown(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	errCh := make(chan error, 1)
	go func() {
		args := []string{
			"--listen", "127.0.0.1:0",
			"--contacts", "3",
			"--contact-delay", "5ms",
			"--advert-interval", "20ms",
			"--msg-interval", "25ms",
		}
		errCh <- run(ctx, args)
	}()

	// Allow server to bind and start
	time.Sleep(50 * time.Millisecond)

	// Cancel context to simulate SIGINT/SIGTERM
	cancel()

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("run returned error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("run did not stop within timeout after cancellation")
	}
}

func TestRunConnectAndHandshake(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Find free local port
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to find free port: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()

	errCh := make(chan error, 1)
	go func() {
		args := []string{
			"--listen", addr,
			"--contacts", "2",
		}
		errCh <- run(ctx, args)
	}()

	// Connect to server
	var conn net.Conn
	for i := 0; i < 20; i++ {
		time.Sleep(20 * time.Millisecond)
		conn, err = net.Dial("tcp", addr)
		if err == nil {
			break
		}
	}
	if err != nil {
		t.Fatalf("failed to connect to mock radio at %s: %v", addr, err)
	}
	defer conn.Close()

	// Send CMD_APP_START
	if err := framing.WriteClientFrame(conn, []byte{framing.CMD_APP_START}); err != nil {
		t.Fatalf("WriteClientFrame failed: %v", err)
	}
	resp, err := framing.ReadRadioFrame(conn)
	if err != nil || resp[0] != framing.RESP_CODE_SELF_INFO {
		t.Fatalf("expected RESP_CODE_SELF_INFO, got %v, err %v", resp, err)
	}

	cancel()
	if err := <-errCh; err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("run returned unexpected error: %v", err)
	}
}
