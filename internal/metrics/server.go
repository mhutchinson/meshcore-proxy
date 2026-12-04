package metrics

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"sync"
	"time"
)

// HealthResponse represents the JSON payload returned by GET /healthz and GET /readyz.
type HealthResponse struct {
	Status            string `json:"status"`
	UpstreamConnected bool   `json:"upstream_connected"`
	RingBufferHead    uint64 `json:"ring_buffer_head"`
	CachedPaths       int    `json:"cached_paths"`
}

// Server serves Prometheus metrics (/metrics), liveness (/healthz), and readiness (/readyz) over HTTP.
type Server struct {
	ln      net.Listener
	httpSrv *http.Server
	reg     *Registry
	snapFn  func() Snapshot

	wg     sync.WaitGroup
	mu     sync.Mutex
	closed bool
}

// NewServer binds an HTTP observability server on bindAddress using reg and snapshot provider snapFn.
func NewServer(bindAddress string, reg *Registry, snapFn func() Snapshot) (*Server, error) {
	if reg == nil {
		reg = NewRegistry()
	}
	if snapFn == nil {
		snapFn = func() Snapshot { return Snapshot{} }
	}

	ln, err := net.Listen("tcp", bindAddress)
	if err != nil {
		return nil, fmt.Errorf("binding metrics HTTP listener on %s: %w", bindAddress, err)
	}

	s := &Server{
		ln:     ln,
		reg:    reg,
		snapFn: snapFn,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/metrics", s.handleMetrics)
	mux.HandleFunc("/healthz", s.handleHealthz)
	mux.HandleFunc("/readyz", s.handleReadyz)

	s.httpSrv = &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		if err := s.httpSrv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			// Serve exits on Close/Shutdown; unexpected listener errors exit cleanly.
			return
		}
	}()

	return s, nil
}

// Addr returns the bound listener network address.
func (s *Server) Addr() net.Addr {
	return s.ln.Addr()
}

func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	snap := s.snapFn()
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	if r.Method == http.MethodHead {
		return
	}
	_ = s.reg.WritePrometheus(w, snap)
}

func (s *Server) handleHealthz(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	snap := s.snapFn()
	resp := HealthResponse{
		Status:            "ok",
		UpstreamConnected: snap.UpstreamConnected,
		RingBufferHead:    snap.RingBufferHead,
		CachedPaths:       snap.CachedPaths,
	}
	writeJSON(w, http.StatusOK, resp, r.Method == http.MethodHead)
}

func (s *Server) handleReadyz(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	snap := s.snapFn()
	code := http.StatusOK
	status := "ready"
	if !snap.UpstreamConnected {
		code = http.StatusServiceUnavailable
		status = "not_ready"
	}

	resp := HealthResponse{
		Status:            status,
		UpstreamConnected: snap.UpstreamConnected,
		RingBufferHead:    snap.RingBufferHead,
		CachedPaths:       snap.CachedPaths,
	}
	writeJSON(w, code, resp, r.Method == http.MethodHead)
}

func writeJSON(w http.ResponseWriter, statusCode int, v any, headOnly bool) {
	data, err := json.Marshal(v)
	if err != nil {
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(statusCode)
	if headOnly {
		return
	}
	_, _ = w.Write(data)
	_, _ = w.Write([]byte{'\n'})
}

// Close gracefully shuts down the metrics HTTP server.
func (s *Server) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	s.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	err := s.httpSrv.Shutdown(ctx)
	if err != nil {
		_ = s.httpSrv.Close()
	}
	s.wg.Wait()
	return err
}

// CheckHealth performs an HTTP GET against url with a 2-second timeout, returning nil only on HTTP 200 OK.
func CheckHealth(ctx context.Context, url string) error {
	reqCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, url, nil)
	if err != nil {
		return fmt.Errorf("building healthcheck request: %w", err)
	}

	client := &http.Client{Timeout: 2 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("healthcheck request failed: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("healthcheck returned non-200 status: %d", resp.StatusCode)
	}
	return nil
}
