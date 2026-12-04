package mockradio

import "errors"

var (
	// ErrNoClient is returned when an injection method requires an active client connection but none is connected.
	ErrNoClient = errors.New("mockradio: no active client connected")

	// ErrServerClosed is returned when operations are attempted on a closed server.
	ErrServerClosed = errors.New("mockradio: server closed")
)
