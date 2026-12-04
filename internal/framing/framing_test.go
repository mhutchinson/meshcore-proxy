package framing

import (
	"bytes"
	"errors"
	"io"
	"testing"
)

// oneByteReader reads exactly 1 byte at a time to emulate extreme TCP segment fragmentation.
type oneByteReader struct {
	r io.Reader
}

func (o *oneByteReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	b := make([]byte, 1)
	n, err := o.r.Read(b)
	if n > 0 {
		p[0] = b[0]
	}
	return n, err
}

func TestRoundTrip(t *testing.T) {
	lengths := []int{MinPayloadSize, FirmwareMaxFrameSize, MaxPayloadSize}
	prefixes := []byte{PrefixClientToRadio, PrefixRadioToClient}

	for _, prefix := range prefixes {
		for _, length := range lengths {
			t.Run(string(prefix)+"_len_"+string(rune('0'+length%10)), func(t *testing.T) {
				payload := make([]byte, length)
				for i := range payload {
					payload[i] = byte((i + int(prefix)) % 256)
				}

				encoded, err := EncodeFrame(prefix, payload)
				if err != nil {
					t.Fatalf("EncodeFrame failed: %v", err)
				}

				if len(encoded) != HeaderSize+length {
					t.Fatalf("unexpected encoded length: got %d, want %d", len(encoded), HeaderSize+length)
				}

				var buf bytes.Buffer
				if err := WriteFrame(&buf, prefix, payload); err != nil {
					t.Fatalf("WriteFrame failed: %v", err)
				}

				if !bytes.Equal(buf.Bytes(), encoded) {
					t.Fatalf("WriteFrame output does not match EncodeFrame output")
				}

				// Test standard ReadFrame
				gotPayload, err := ReadFrame(bytes.NewReader(encoded), prefix)
				if err != nil {
					t.Fatalf("ReadFrame failed: %v", err)
				}
				if !bytes.Equal(gotPayload, payload) {
					t.Fatalf("payload mismatch")
				}

				// Test ReadFrame with expectedPrefix = 0
				gotPrefix, gotPayloadAny, err := ReadFrameAny(bytes.NewReader(encoded))
				if err != nil {
					t.Fatalf("ReadFrameAny failed: %v", err)
				}
				if gotPrefix != prefix {
					t.Fatalf("ReadFrameAny prefix mismatch: got 0x%02x, want 0x%02x", gotPrefix, prefix)
				}
				if !bytes.Equal(gotPayloadAny, payload) {
					t.Fatalf("ReadFrameAny payload mismatch")
				}
			})
		}
	}
}

func TestSplitTCPReads(t *testing.T) {
	lengths := []int{1, 10, FirmwareMaxFrameSize, MaxPayloadSize}
	for _, length := range lengths {
		payload := bytes.Repeat([]byte{0x5A}, length)
		encoded, err := EncodeFrame(PrefixClientToRadio, payload)
		if err != nil {
			t.Fatalf("EncodeFrame failed: %v", err)
		}

		// Read 1 byte at a time
		r := &oneByteReader{r: bytes.NewReader(encoded)}
		gotPayload, err := ReadFrame(r, PrefixClientToRadio)
		if err != nil {
			t.Fatalf("ReadFrame with 1-byte reader failed at length %d: %v", length, err)
		}
		if !bytes.Equal(gotPayload, payload) {
			t.Fatalf("payload mismatch with chunked reader at length %d", length)
		}
	}
}

func TestErrorCases(t *testing.T) {
	t.Run("invalid_prefix_on_encode", func(t *testing.T) {
		_, err := EncodeFrame('?', []byte{1})
		if !errors.Is(err, ErrInvalidPrefix) {
			t.Fatalf("expected ErrInvalidPrefix, got: %v", err)
		}
	})

	t.Run("empty_payload_on_encode", func(t *testing.T) {
		_, err := EncodeFrame(PrefixClientToRadio, nil)
		if !errors.Is(err, ErrEmptyPayload) {
			t.Fatalf("expected ErrEmptyPayload, got: %v", err)
		}
		_, err = EncodeFrame(PrefixClientToRadio, []byte{})
		if !errors.Is(err, ErrEmptyPayload) {
			t.Fatalf("expected ErrEmptyPayload for empty slice, got: %v", err)
		}
	})

	t.Run("oversized_payload_on_encode", func(t *testing.T) {
		large := make([]byte, MaxPayloadSize+1)
		_, err := EncodeFrame(PrefixClientToRadio, large)
		if !errors.Is(err, ErrFrameTooLarge) {
			t.Fatalf("expected ErrFrameTooLarge, got: %v", err)
		}
	})

	t.Run("invalid_prefix_on_read", func(t *testing.T) {
		raw := []byte{'?', 0x01, 0x00, 0x55}
		_, err := ReadFrame(bytes.NewReader(raw), PrefixClientToRadio)
		if !errors.Is(err, ErrInvalidPrefix) {
			t.Fatalf("expected ErrInvalidPrefix, got: %v", err)
		}

		_, _, err = ReadFrameAny(bytes.NewReader(raw))
		if !errors.Is(err, ErrInvalidPrefix) {
			t.Fatalf("expected ErrInvalidPrefix from ReadFrameAny, got: %v", err)
		}
	})

	t.Run("prefix_mismatch_on_read", func(t *testing.T) {
		raw := []byte{PrefixRadioToClient, 0x01, 0x00, 0x55}
		_, err := ReadFrame(bytes.NewReader(raw), PrefixClientToRadio)
		if !errors.Is(err, ErrInvalidPrefix) {
			t.Fatalf("expected ErrInvalidPrefix on mismatch, got: %v", err)
		}
	})

	t.Run("zero_length_payload_on_read", func(t *testing.T) {
		raw := []byte{PrefixClientToRadio, 0x00, 0x00}
		_, err := ReadFrame(bytes.NewReader(raw), PrefixClientToRadio)
		if !errors.Is(err, ErrEmptyPayload) {
			t.Fatalf("expected ErrEmptyPayload, got: %v", err)
		}
	})

	t.Run("oversized_payload_on_read", func(t *testing.T) {
		// 513 = 0x0201 in little-endian: [0x01, 0x02]
		raw513 := []byte{PrefixClientToRadio, 0x01, 0x02}
		_, err := ReadFrame(bytes.NewReader(raw513), PrefixClientToRadio)
		if !errors.Is(err, ErrFrameTooLarge) {
			t.Fatalf("expected ErrFrameTooLarge for 513 bytes, got: %v", err)
		}

		// 65535 = 0xFFFF: [0xFF, 0xFF]
		raw65535 := []byte{PrefixClientToRadio, 0xFF, 0xFF}
		_, err = ReadFrame(bytes.NewReader(raw65535), PrefixClientToRadio)
		if !errors.Is(err, ErrFrameTooLarge) {
			t.Fatalf("expected ErrFrameTooLarge for 65535 bytes, got: %v", err)
		}
	})

	t.Run("clean_eof_at_start", func(t *testing.T) {
		_, err := ReadFrame(bytes.NewReader(nil), PrefixClientToRadio)
		if !errors.Is(err, io.EOF) {
			t.Fatalf("expected io.EOF on empty reader, got: %v", err)
		}
	})

	t.Run("unexpected_eof_mid_header", func(t *testing.T) {
		// Only prefix
		_, err := ReadFrame(bytes.NewReader([]byte{PrefixClientToRadio}), PrefixClientToRadio)
		if !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("expected io.ErrUnexpectedEOF, got: %v", err)
		}

		// Prefix + 1 byte of length
		_, err = ReadFrame(bytes.NewReader([]byte{PrefixClientToRadio, 0x05}), PrefixClientToRadio)
		if !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("expected io.ErrUnexpectedEOF, got: %v", err)
		}
	})

	t.Run("unexpected_eof_mid_payload", func(t *testing.T) {
		// Header claims 10 bytes, only 3 provided
		raw := []byte{PrefixClientToRadio, 0x0A, 0x00, 0x01, 0x02, 0x03}
		_, err := ReadFrame(bytes.NewReader(raw), PrefixClientToRadio)
		if !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("expected io.ErrUnexpectedEOF, got: %v", err)
		}
	})
}

func TestConvenienceWrappers(t *testing.T) {
	cmd := []byte{CMD_APP_START, 0x03}
	var buf bytes.Buffer
	if err := WriteClientFrame(&buf, cmd); err != nil {
		t.Fatalf("WriteClientFrame failed: %v", err)
	}

	gotCmd, err := ReadClientFrame(&buf)
	if err != nil {
		t.Fatalf("ReadClientFrame failed: %v", err)
	}
	if !bytes.Equal(gotCmd, cmd) {
		t.Fatalf("cmd mismatch")
	}

	resp := []byte{RESP_CODE_OK}
	buf.Reset()
	if err := WriteRadioFrame(&buf, resp); err != nil {
		t.Fatalf("WriteRadioFrame failed: %v", err)
	}

	gotResp, err := ReadRadioFrame(&buf)
	if err != nil {
		t.Fatalf("ReadRadioFrame failed: %v", err)
	}
	if !bytes.Equal(gotResp, resp) {
		t.Fatalf("resp mismatch")
	}
}

func BenchmarkReadWriteFrame(b *testing.B) {
	payload := bytes.Repeat([]byte{0x42}, FirmwareMaxFrameSize)
	encoded, err := EncodeFrame(PrefixRadioToClient, payload)
	if err != nil {
		b.Fatalf("EncodeFrame failed: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()

	for b.Loop() {
		r := bytes.NewReader(encoded)
		got, err := ReadFrame(r, PrefixRadioToClient)
		if err != nil || len(got) != len(payload) {
			b.Fatalf("unexpected read: %v", err)
		}
	}
}
