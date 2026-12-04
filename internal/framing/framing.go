package framing

import (
	"encoding/binary"
	"fmt"
	"io"
)

// EncodeFrame serializes a direction prefix and payload into a binary wire frame.
// Returns ErrInvalidPrefix if prefix is not '<' or '>'.
// Returns ErrEmptyPayload if len(payload) < MinPayloadSize (1 byte).
// Returns ErrFrameTooLarge if len(payload) > MaxPayloadSize (512 bytes).
func EncodeFrame(prefix byte, payload []byte) ([]byte, error) {
	if prefix != PrefixClientToRadio && prefix != PrefixRadioToClient {
		return nil, fmt.Errorf("%w: 0x%02x", ErrInvalidPrefix, prefix)
	}
	if len(payload) < MinPayloadSize {
		return nil, ErrEmptyPayload
	}
	if len(payload) > MaxPayloadSize {
		return nil, fmt.Errorf("%w: length %d", ErrFrameTooLarge, len(payload))
	}

	buf := make([]byte, HeaderSize+len(payload))
	buf[0] = prefix
	binary.LittleEndian.PutUint16(buf[1:3], uint16(len(payload)))
	copy(buf[3:], payload)
	return buf, nil
}

// WriteFrame encodes and writes a complete wire frame to w in a single write operation.
func WriteFrame(w io.Writer, prefix byte, payload []byte) error {
	frame, err := EncodeFrame(prefix, payload)
	if err != nil {
		return err
	}
	n, err := w.Write(frame)
	if err != nil {
		return err
	}
	if n < len(frame) {
		return io.ErrShortWrite
	}
	return nil
}

// ReadFrame reads a single framed payload from r.
// If expectedPrefix is non-zero, it verifies that the frame prefix matches expectedPrefix.
// If expectedPrefix is 0, it accepts either PrefixClientToRadio or PrefixRadioToClient.
// Uses io.ReadFull so chunked reads and split TCP segments are assembled deterministically.
func ReadFrame(r io.Reader, expectedPrefix byte) ([]byte, error) {
	_, payload, err := readFrameInternal(r, expectedPrefix)
	return payload, err
}

// ReadFrameAny reads a single frame from r, accepting either valid prefix ('<' or '>'),
// and returning both the detected prefix byte and the payload.
func ReadFrameAny(r io.Reader) (byte, []byte, error) {
	return readFrameInternal(r, 0)
}

func readFrameInternal(r io.Reader, expectedPrefix byte) (byte, []byte, error) {
	var prefixBuf [1]byte
	if _, err := io.ReadFull(r, prefixBuf[:]); err != nil {
		return 0, nil, err
	}

	prefix := prefixBuf[0]
	if expectedPrefix != 0 {
		if prefix != expectedPrefix {
			return 0, nil, fmt.Errorf("%w: got 0x%02x, expected 0x%02x", ErrInvalidPrefix, prefix, expectedPrefix)
		}
	} else {
		if prefix != PrefixClientToRadio && prefix != PrefixRadioToClient {
			return 0, nil, fmt.Errorf("%w: got 0x%02x", ErrInvalidPrefix, prefix)
		}
	}

	var lenBuf [2]byte
	if _, err := io.ReadFull(r, lenBuf[:]); err != nil {
		if err == io.EOF {
			return 0, nil, io.ErrUnexpectedEOF
		}
		return 0, nil, err
	}

	length := int(binary.LittleEndian.Uint16(lenBuf[:]))
	if length < MinPayloadSize {
		return 0, nil, ErrEmptyPayload
	}
	if length > MaxPayloadSize {
		return 0, nil, fmt.Errorf("%w: length %d", ErrFrameTooLarge, length)
	}

	payload := make([]byte, length)
	if _, err := io.ReadFull(r, payload); err != nil {
		if err == io.EOF {
			return 0, nil, io.ErrUnexpectedEOF
		}
		return 0, nil, err
	}

	return prefix, payload, nil
}

// ReadClientFrame is a convenience function to read a frame with PrefixClientToRadio ('<').
func ReadClientFrame(r io.Reader) ([]byte, error) {
	return ReadFrame(r, PrefixClientToRadio)
}

// ReadRadioFrame is a convenience function to read a frame with PrefixRadioToClient ('>').
func ReadRadioFrame(r io.Reader) ([]byte, error) {
	return ReadFrame(r, PrefixRadioToClient)
}

// WriteClientFrame is a convenience function to write a frame with PrefixClientToRadio ('<').
func WriteClientFrame(w io.Writer, payload []byte) error {
	return WriteFrame(w, PrefixClientToRadio, payload)
}

// WriteRadioFrame is a convenience function to write a frame with PrefixRadioToClient ('>').
func WriteRadioFrame(w io.Writer, payload []byte) error {
	return WriteFrame(w, PrefixRadioToClient, payload)
}
