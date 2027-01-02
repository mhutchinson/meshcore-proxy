package proxy

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// Config represents the root configuration for meshcore-proxy.
type Config struct {
	Upstream  UpstreamConfig   `yaml:"upstream"`
	Storage   StorageConfig    `yaml:"storage"`
	Listeners []ListenerConfig `yaml:"listeners"`
	Logging   LoggingConfig    `yaml:"logging"`
	Metrics   MetricsConfig    `yaml:"metrics"`
}

// LoggingConfig configures structured log/slog output for Grafana Alloy and Loki.
type LoggingConfig struct {
	Level  string `yaml:"level"`  // "debug", "info", "warn", "error"
	Format string `yaml:"format"` // "json" or "text"
}

// MetricsConfig configures the HTTP observability server (/metrics, /healthz, /readyz).
type MetricsConfig struct {
	Bind     string `yaml:"bind"`     // optional; if empty, metrics HTTP server is disabled
	Disabled bool   `yaml:"disabled"` // explicitly disable metrics server even if bind is configured
}

// DefaultConfig returns a Config initialized with default upstream, storage, and logging settings.
func DefaultConfig() Config {
	return Config{
		Upstream: UpstreamConfig{
			Type:           "tcp",
			Address:        "127.0.0.1:5000",
			ReconnectDelay: 2 * time.Second,
			CommandTimeout: 5 * time.Second,
		},
		Storage: StorageConfig{
			RingBufferCapacity: 5000,
		},
		Logging: LoggingConfig{
			Level:  "info",
			Format: "json",
		},
	}
}

// UpstreamConfig defines parameters for connecting to the physical companion radio.
type UpstreamConfig struct {
	Type           string        `yaml:"type"` // "tcp" or "serial"
	Address        string        `yaml:"address"`
	ReconnectDelay time.Duration `yaml:"reconnect_delay"`
	CommandTimeout time.Duration `yaml:"command_timeout"`
}

// StorageConfig specifies where message history and cursors are persisted.
type StorageConfig struct {
	Dir                string `yaml:"dir"`
	Path               string `yaml:"path"`
	RingBufferCapacity int    `yaml:"ring_buffer_capacity"`
	DedupWindow        string `yaml:"dedup_window"`
}

// ParsedDedupWindow parses DedupWindow as a time.Duration, returning 0 if unset or invalid.
func (s StorageConfig) ParsedDedupWindow() time.Duration {
	if strings.TrimSpace(s.DedupWindow) == "" {
		return 0
	}
	d, err := time.ParseDuration(s.DedupWindow)
	if err != nil || d < 0 {
		return 0
	}
	return d
}

// StorageDir returns the directory to use for disk storage, checking both dir and path.
func (s *StorageConfig) StorageDir() string {
	if s.Dir != "" {
		return s.Dir
	}
	if s.Path != "" {
		// If path points to a file, use its parent directory
		ext := filepath.Ext(s.Path)
		if ext != "" {
			return filepath.Dir(s.Path)
		}
		return s.Path
	}
	return "./data"
}

// Outbound echo policy constants for ListenerConfig.EchoOutbound.
const (
	EchoOutboundNone     = "none"
	EchoOutboundChannels = "channels"
	EchoOutboundAll      = "all"
)

// ListenerConfig configures a dedicated TCP listener port with role and cursor settings.
type ListenerConfig struct {
	Name                  string `yaml:"name"`
	Role                  string `yaml:"role"`
	Bind                  string `yaml:"bind"`
	CursorGroup           string `yaml:"cursor_group"`
	AllowPrivateKeyExport bool   `yaml:"allow_private_key_export"`
	AllowFactoryReset     bool   `yaml:"allow_factory_reset"`
	ReplayRXLogOnSync     *bool  `yaml:"replay_rx_log_on_sync"`
	EchoOutbound          string `yaml:"echo_outbound"`
	DeferredCursorAck     *bool  `yaml:"deferred_cursor_ack"`
}

// ShouldReplayRXLogOnSync reports whether correlated 0x88 RX log frames are replayed
// ahead of offline messages during CMD_SYNC_NEXT_MESSAGE (defaults to true).
func (l ListenerConfig) ShouldReplayRXLogOnSync() bool {
	return l.ReplayRXLogOnSync == nil || *l.ReplayRXLogOnSync
}

// ShouldDeferCursorAck reports whether cursor commits are deferred until the client's
// next valid frame arrives (defaults to true).
func (l ListenerConfig) ShouldDeferCursorAck() bool {
	return l.DeferredCursorAck == nil || *l.DeferredCursorAck
}

// EffectiveEchoOutbound returns the normalized outbound echo mode ("none", "channels", or "all").
func (l ListenerConfig) EffectiveEchoOutbound() string {
	switch l.EchoOutbound {
	case EchoOutboundChannels, EchoOutboundAll:
		return l.EchoOutbound
	default:
		return EchoOutboundNone
	}
}

// LoadConfig reads and strictly parses a YAML configuration file from path, applying defaults
// and validating the result. Unknown keys and invalid values fail fast.
func LoadConfig(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("reading config file: %w", err)
	}

	cfg := DefaultConfig()
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(&cfg); err != nil && !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("parsing yaml config: %w", err)
	}

	cfg.ApplyDefaults()
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("invalid config: %w", err)
	}
	return &cfg, nil
}

// Validate checks the configuration (after ApplyDefaults) for values the proxy cannot honor.
func (c *Config) Validate() error {
	if c.Upstream.Type != "tcp" {
		return fmt.Errorf("upstream.type %q is not supported (only \"tcp\")", c.Upstream.Type)
	}
	if strings.TrimSpace(c.Upstream.Address) == "" {
		return errors.New("upstream.address must not be empty")
	}

	if strings.TrimSpace(c.Storage.DedupWindow) != "" {
		d, err := time.ParseDuration(c.Storage.DedupWindow)
		if err != nil {
			return fmt.Errorf("storage.dedup_window %q: %w", c.Storage.DedupWindow, err)
		}
		if d < 0 {
			return fmt.Errorf("storage.dedup_window %q must not be negative", c.Storage.DedupWindow)
		}
	}

	switch strings.ToLower(c.Logging.Level) {
	case "debug", "info", "warn", "error":
	default:
		return fmt.Errorf("logging.level %q must be one of debug, info, warn, error", c.Logging.Level)
	}
	switch strings.ToLower(c.Logging.Format) {
	case "json", "text":
	default:
		return fmt.Errorf("logging.format %q must be json or text", c.Logging.Format)
	}

	if len(c.Listeners) == 0 {
		return errors.New("at least one listener must be configured")
	}
	names := make(map[string]struct{}, len(c.Listeners))
	binds := make(map[string]struct{}, len(c.Listeners))
	for i, l := range c.Listeners {
		if strings.TrimSpace(l.Name) == "" {
			return fmt.Errorf("listeners[%d]: name must not be empty", i)
		}
		if strings.TrimSpace(l.Bind) == "" {
			return fmt.Errorf("listener %q: bind must not be empty", l.Name)
		}
		switch l.Role {
		case RoleObserver, RoleChat, RoleOperator, RoleAdmin:
		default:
			return fmt.Errorf("listener %q: unknown role %q (want observer, chat, operator, or admin)", l.Name, l.Role)
		}
		switch l.EchoOutbound {
		case "", EchoOutboundNone, EchoOutboundChannels, EchoOutboundAll:
		default:
			return fmt.Errorf("listener %q: invalid echo_outbound %q (want none, channels, or all)", l.Name, l.EchoOutbound)
		}
		if _, dup := names[l.Name]; dup {
			return fmt.Errorf("duplicate listener name %q", l.Name)
		}
		names[l.Name] = struct{}{}
		if _, port, err := net.SplitHostPort(l.Bind); err == nil && port != "0" {
			if _, dup := binds[l.Bind]; dup {
				return fmt.Errorf("duplicate listener bind address %q", l.Bind)
			}
			binds[l.Bind] = struct{}{}
		}
	}
	return nil
}

// ApplyDefaults fills in sensible default values for unconfigured settings.
func (c *Config) ApplyDefaults() {
	if c.Upstream.Type == "" {
		c.Upstream.Type = "tcp"
	}
	if c.Upstream.Address == "" {
		c.Upstream.Address = "127.0.0.1:5000"
	}
	if c.Upstream.ReconnectDelay <= 0 {
		c.Upstream.ReconnectDelay = 2 * time.Second
	}
	if c.Upstream.CommandTimeout <= 0 {
		c.Upstream.CommandTimeout = 5 * time.Second
	}

	if c.Storage.RingBufferCapacity <= 0 {
		c.Storage.RingBufferCapacity = 5000
	}
	if c.Storage.Dir == "" {
		c.Storage.Dir = c.Storage.StorageDir()
	}

	if c.Logging.Level == "" {
		c.Logging.Level = "info"
	}
	if c.Logging.Format == "" {
		c.Logging.Format = "json"
	}

	for i := range c.Listeners {
		if c.Listeners[i].CursorGroup == "" {
			c.Listeners[i].CursorGroup = c.Listeners[i].Name
		}
		if c.Listeners[i].Role == "" {
			c.Listeners[i].Role = RoleChat
		}
		if c.Listeners[i].ReplayRXLogOnSync == nil {
			defaultReplay := true
			c.Listeners[i].ReplayRXLogOnSync = &defaultReplay
		}
		if c.Listeners[i].EchoOutbound == "" {
			c.Listeners[i].EchoOutbound = EchoOutboundNone
		}
		if c.Listeners[i].DeferredCursorAck == nil {
			defaultDefer := true
			c.Listeners[i].DeferredCursorAck = &defaultDefer
		}
	}
}
