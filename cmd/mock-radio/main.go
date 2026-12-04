package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/mhutchinson/meshcore-proxy/internal/framing"
	"github.com/mhutchinson/meshcore-proxy/internal/mockradio"
)

var Version = "0.1.0-dev"

func run(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("mock-radio", flag.ContinueOnError)
	listenAddr := fs.String("listen", "127.0.0.1:5000", "TCP address to bind virtual companion radio")
	contactCount := fs.Int("contacts", 5, "Number of mock contacts to generate")
	contactDelay := fs.Duration("contact-delay", 10*time.Millisecond, "Pacing delay between contact frames")
	advertInterval := fs.Duration("advert-interval", 0, "Interval for periodic mesh adverts (0 to disable)")
	msgInterval := fs.Duration("msg-interval", 0, "Interval for injecting test messages into SRAM (0 to disable)")
	showVersion := fs.Bool("version", false, "Print version and exit")

	if err := fs.Parse(args); err != nil {
		return err
	}

	if *showVersion {
		fmt.Printf("mock-radio %s\n", Version)
		return nil
	}

	contacts := make([][]byte, *contactCount)
	for i := 0; i < *contactCount; i++ {
		contacts[i] = []byte(fmt.Sprintf("MockContact-%d (MC%02d)", i+1, i+1))
	}

	opts := []mockradio.Option{
		mockradio.WithContactStreamDelay(*contactDelay),
		mockradio.WithContacts(contacts),
	}

	server, err := mockradio.NewWithAddr(*listenAddr, opts...)
	if err != nil {
		return fmt.Errorf("failed to listen on %s: %w", *listenAddr, err)
	}
	defer func() { _ = server.Close() }()

	slog.Info("meshcore virtual companion radio started",
		"version", Version,
		"addr", server.Addr().String(),
		"contacts", *contactCount,
		"contactDelay", *contactDelay,
		"advertInterval", *advertInterval,
		"msgInterval", *msgInterval,
	)

	if *advertInterval > 0 {
		go func() {
			ticker := time.NewTicker(*advertInterval)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					advertPayload := []byte(fmt.Sprintf("MockRadio-Advert-%d", time.Now().Unix()))
					if err := server.EmitPush(framing.PUSH_CODE_ADVERT, advertPayload); err != nil && !errors.Is(err, mockradio.ErrNoClient) {
						slog.Debug("advert broadcast error", "error", err)
					}
				}
			}
		}()
	}

	if *msgInterval > 0 {
		go func() {
			ticker := time.NewTicker(*msgInterval)
			defer ticker.Stop()
			var count int
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					count++
					body := []byte(fmt.Sprintf("Periodic test message #%d at %s", count, time.Now().Format(time.RFC3339)))
					server.QueueIncomingMessage(false, body, true)
					slog.Debug("staged incoming message", "count", count)
				}
			}
		}()
	}

	<-ctx.Done()
	slog.Info("shutting down mock radio...")
	return server.Close()
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, os.Args[1:]); err != nil && !errors.Is(err, flag.ErrHelp) {
		slog.Error("mock-radio error", "error", err)
		os.Exit(1)
	}
}
