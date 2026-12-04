package framing

import "errors"

var (
	// ErrEmptyPayload is returned when a frame payload length is less than MinPayloadSize (1 byte).
	ErrEmptyPayload = errors.New("framing: payload must be at least 1 byte")

	// ErrFrameTooLarge is returned when a frame payload length exceeds MaxPayloadSize (512 bytes).
	ErrFrameTooLarge = errors.New("framing: payload exceeds maximum size of 512 bytes")

	// ErrInvalidPrefix is returned when a frame direction prefix is neither '<' nor '>'.
	ErrInvalidPrefix = errors.New("framing: invalid frame prefix")
)
