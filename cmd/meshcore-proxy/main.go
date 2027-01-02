package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"

	"github.com/mhutchinson/meshcore-proxy/internal/buffer"
	"github.com/mhutchinson/meshcore-proxy/internal/metrics"
	"github.com/mhutchinson/meshcore-proxy/internal/pathspool"
	"github.com/mhutchinson/meshcore-proxy/internal/proxy"
	"github.com/mhutchinson/meshcore-proxy/internal/upstream"
)

var Version = "0.1.0-dev"

func closeWarn(name string, fn func() error) {
	if err := fn(); err != nil {
		slog.Warn("cleanup close error", "component", name, "error", err)
	}
}

func run(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("meshcore-proxy", flag.ContinueOnError)
	configPath := fs.String("config", "config.yaml", "Path to YAML configuration file")
	healthcheckURL := fs.String("healthcheck", "", "Perform HTTP healthcheck GET against URL and exit")
	showVersion := fs.Bool("version", false, "Print version and exit")

	if err := fs.Parse(args); err != nil {
		return err
	}

	if *showVersion {
		fmt.Printf("meshcore-proxy %s\n", Version)
		return nil
	}

	if *healthcheckURL != "" {
		return metrics.CheckHealth(ctx, *healthcheckURL)
	}

	cfg, err := proxy.LoadConfig(*configPath)
	if err != nil {
		return fmt.Errorf("loading configuration: %w", err)
	}

	logger := metrics.NewLogger(cfg.Logging.Level, cfg.Logging.Format, os.Stdout)
	slog.SetDefault(logger)

	reg := metrics.NewRegistry()

	slog.Info("meshcore-proxy starting",
		"version", Version,
		"config", *configPath,
		"upstream", cfg.Upstream.Address,
		"storage_dir", cfg.Storage.StorageDir(),
		"metrics_bind", cfg.Metrics.Bind,
		"log_level", cfg.Logging.Level,
		"log_format", cfg.Logging.Format,
	)

	ring, err := buffer.NewRingBuffer(cfg.Storage.StorageDir(), cfg.Storage.RingBufferCapacity)
	if err != nil {
		return fmt.Errorf("initializing storage ring buffer: %w", err)
	}
	defer closeWarn("ring_buffer", ring.Close)

	pathStore, err := pathspool.NewPathStore(cfg.Storage.StorageDir(), pathspool.DefaultMaxPaths)
	if err != nil {
		return fmt.Errorf("initializing path store: %w", err)
	}
	defer closeWarn("path_store", pathStore.Close)

	correlator := pathspool.NewRXCorrelator(pathspool.DefaultCorrelatorCapacity, pathspool.DefaultCorrelatorTTL)

	var proxyRef atomic.Pointer[proxy.Server]
	var harvRef atomic.Pointer[buffer.Harvester]

	up := upstream.New(cfg.Upstream.Address,
		upstream.WithReconnectDelay(cfg.Upstream.ReconnectDelay),
		upstream.WithCommandTimeout(cfg.Upstream.CommandTimeout),
		upstream.WithMetrics(reg),
		upstream.WithOnPush(func(payload []byte) {
			if srv := proxyRef.Load(); srv != nil {
				srv.HandleUpstreamPush(payload)
			}
		}),
		upstream.WithOnConnected(func() {
			if harv := harvRef.Load(); harv != nil {
				harv.Trigger()
			}
		}),
	)
	defer closeWarn("upstream", up.Close)

	harv := buffer.NewHarvester(up, ring,
		buffer.WithRXCorrelator(correlator),
		buffer.WithMetrics(reg),
		buffer.WithDedupWindow(cfg.Storage.ParsedDedupWindow()),
		buffer.WithOnStorageError(func(error) { reg.IncStorageErrors() }),
		buffer.WithOnMessagesAvailable(func() {
			if srv := proxyRef.Load(); srv != nil {
				srv.NotifyClientsWithUnread()
			}
		}),
	)
	harvRef.Store(harv)
	defer closeWarn("harvester", harv.Close)

	srv, err := proxy.NewServer(cfg, up, ring, harv,
		proxy.WithPathStore(pathStore),
		proxy.WithRXCorrelator(correlator),
		proxy.WithMetrics(reg),
	)
	if err != nil {
		return fmt.Errorf("initializing proxy server: %w", err)
	}
	proxyRef.Store(srv)
	defer closeWarn("proxy_server", srv.Close)

	if cfg.Metrics.Bind != "" && !cfg.Metrics.Disabled {
		metricsSrv, err := metrics.NewServer(cfg.Metrics.Bind, reg, srv.Snapshot)
		if err != nil {
			return fmt.Errorf("initializing metrics server: %w", err)
		}
		defer closeWarn("metrics_server", metricsSrv.Close)
		slog.Info("metrics server active", "addr", metricsSrv.Addr().String())
	}

	// Ensure initial harvest runs even if upstream connected before harvRef/proxyRef were stored.
	if up.Connected() {
		harv.Trigger()
	}

	for _, l := range cfg.Listeners {
		addr := srv.ListenerAddr(l.Name)
		slog.Info("listener active", "name", l.Name, "role", l.Role, "addr", addr.String(), "cursorGroup", l.CursorGroup)
	}

	<-ctx.Done()
	slog.Info("shutting down meshcore-proxy...")
	return nil
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, os.Args[1:]); err != nil && !errors.Is(err, flag.ErrHelp) {
		slog.Error("meshcore-proxy error", "error", err)
		os.Exit(1)
	}
}
