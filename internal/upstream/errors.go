package upstream

import "errors"

var (
	// ErrDisconnected is returned when attempting an upstream operation while disconnected.
	ErrDisconnected = errors.New("upstream: radio transport disconnected")

	// ErrTimeout is returned when an upstream transaction exceeds the command timeout.
	ErrTimeout = errors.New("upstream: command timeout exceeded")

	// ErrStreamAborted is returned when a streaming response is terminated prematurely.
	ErrStreamAborted = errors.New("upstream: stream aborted")

	// ErrUnexpectedHandshake is returned when a handshake command receives an unexpected synchronous reply opcode.
	ErrUnexpectedHandshake = errors.New("upstream: unexpected handshake response opcode")
)
