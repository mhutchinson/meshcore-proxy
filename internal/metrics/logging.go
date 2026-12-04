package metrics

import (
	"io"
	"log/slog"
	"os"
	"strings"
)

// ParseLevel maps string level names ("debug", "info", "warn", "error") to slog.Level.
func ParseLevel(level string) slog.Level {
	switch strings.ToLower(strings.TrimSpace(level)) {
	case "debug":
		return slog.LevelDebug
	case "warn", "warning":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}

// NewLogger constructs a structured slog.Logger writing to w (defaults to os.Stdout)
// with lowercase level strings ("debug", "info", "warn", "error") for Grafana Alloy and Loki.
func NewLogger(level, format string, w io.Writer) *slog.Logger {
	if w == nil {
		w = os.Stdout
	}

	opts := &slog.HandlerOptions{
		Level: ParseLevel(level),
		ReplaceAttr: func(_ []string, a slog.Attr) slog.Attr {
			if a.Key == slog.LevelKey {
				if lvl, ok := a.Value.Any().(slog.Level); ok {
					switch {
					case lvl < slog.LevelInfo:
						a.Value = slog.StringValue("debug")
					case lvl < slog.LevelWarn:
						a.Value = slog.StringValue("info")
					case lvl < slog.LevelError:
						a.Value = slog.StringValue("warn")
					default:
						a.Value = slog.StringValue("error")
					}
				} else {
					a.Value = slog.StringValue(strings.ToLower(a.Value.String()))
				}
			}
			return a
		},
	}

	if strings.EqualFold(strings.TrimSpace(format), "text") {
		return slog.New(slog.NewTextHandler(w, opts))
	}
	return slog.New(slog.NewJSONHandler(w, opts))
}
