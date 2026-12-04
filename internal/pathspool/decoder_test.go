package pathspool

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"

	"github.com/mhutchinson/meshcore-proxy/internal/framing"
)

func buildTestRxLogFrame(snr, rssi int8, routeType, payloadType, payloadVer byte, transportCodes *[2]uint16, pathLen byte, path []byte, inner []byte) []byte {
	header := (payloadVer << 6) | ((payloadType & 0x0F) << 2) | (routeType & 0x03)
	out := []byte{framing.PUSH_CODE_LOG_RX_DATA, byte(snr), byte(rssi), header}
	if transportCodes != nil {
		var tc [4]byte
		binary.LittleEndian.PutUint16(tc[0:2], transportCodes[0])
		binary.LittleEndian.PutUint16(tc[2:4], transportCodes[1])
		out = append(out, tc[:]...)
	}
	out = append(out, pathLen)
	out = append(out, path...)
	out = append(out, inner...)
	return out
}

func TestParseLogRxDataTable(t *testing.T) {
	tests := []struct {
		name           string
		frame          []byte
		wantErr        error
		wantSNR        int8
		wantRSSI       int8
		wantRoute      byte
		wantPayType    byte
		wantTransport  bool
		wantTC         [2]uint16
		wantHashSize   int
		wantHashCount  int
		wantPath       []byte
		wantInner      []byte
	}{
		{
			name:          "1-byte hop flood packet",
			frame:         buildTestRxLogFrame(24, -85, framing.ROUTE_TYPE_FLOOD, framing.PAYLOAD_TYPE_TXT_MSG, 0, nil, 0x03, []byte{0xAA, 0xBB, 0xCC}, []byte("hello")),
			wantSNR:       24,
			wantRSSI:      -85,
			wantRoute:     framing.ROUTE_TYPE_FLOOD,
			wantPayType:   framing.PAYLOAD_TYPE_TXT_MSG,
			wantHashSize:  1,
			wantHashCount: 3,
			wantPath:      []byte{0xAA, 0xBB, 0xCC},
			wantInner:     []byte("hello"),
		},
		{
			name:          "2-byte hop flood packet",
			frame:         buildTestRxLogFrame(-8, -102, framing.ROUTE_TYPE_FLOOD, framing.PAYLOAD_TYPE_GRP_TXT, 1, nil, (1<<6)|2, []byte{0x11, 0x22, 0x33, 0x44}, []byte("chan")),
			wantSNR:       -8,
			wantRSSI:      -102,
			wantRoute:     framing.ROUTE_TYPE_FLOOD,
			wantPayType:   framing.PAYLOAD_TYPE_GRP_TXT,
			wantHashSize:  2,
			wantHashCount: 2,
			wantPath:      []byte{0x11, 0x22, 0x33, 0x44},
			wantInner:     []byte("chan"),
		},
		{
			name:          "3-byte hop direct packet with transport codes",
			frame:         buildTestRxLogFrame(12, -70, framing.ROUTE_TYPE_TRANSPORT_DIRECT, framing.PAYLOAD_TYPE_GRP_DATA, 0, &[2]uint16{0x1234, 0x5678}, (2<<6)|2, []byte{1, 2, 3, 4, 5, 6}, []byte{0xDE, 0xAD}),
			wantSNR:       12,
			wantRSSI:      -70,
			wantRoute:     framing.ROUTE_TYPE_TRANSPORT_DIRECT,
			wantPayType:   framing.PAYLOAD_TYPE_GRP_DATA,
			wantTransport: true,
			wantTC:        [2]uint16{0x1234, 0x5678},
			wantHashSize:  3,
			wantHashCount: 2,
			wantPath:      []byte{1, 2, 3, 4, 5, 6},
			wantInner:     []byte{0xDE, 0xAD},
		},
		{
			name:          "zero-hop direct packet",
			frame:         buildTestRxLogFrame(40, -55, framing.ROUTE_TYPE_DIRECT, framing.PAYLOAD_TYPE_TXT_MSG, 0, nil, 0x00, nil, []byte("direct")),
			wantSNR:       40,
			wantRSSI:      -55,
			wantRoute:     framing.ROUTE_TYPE_DIRECT,
			wantPayType:   framing.PAYLOAD_TYPE_TXT_MSG,
			wantHashSize:  1,
			wantHashCount: 0,
			wantPath:      nil,
			wantInner:     []byte("direct"),
		},
		{
			name:          "transport flood zero hops",
			frame:         buildTestRxLogFrame(0, -90, framing.ROUTE_TYPE_TRANSPORT_FLOOD, framing.PAYLOAD_TYPE_ANON_REQ, 0, &[2]uint16{10, 20}, 0x00, nil, []byte("anon")),
			wantSNR:       0,
			wantRSSI:      -90,
			wantRoute:     framing.ROUTE_TYPE_TRANSPORT_FLOOD,
			wantPayType:   framing.PAYLOAD_TYPE_ANON_REQ,
			wantTransport: true,
			wantTC:        [2]uint16{10, 20},
			wantHashSize:  1,
			wantHashCount: 0,
			wantPath:      nil,
			wantInner:     []byte("anon"),
		},
		{
			name:    "invalid opcode",
			frame:   []byte{framing.PUSH_CODE_ADVERT, 1, 2, 3, 4},
			wantErr: ErrInvalidOpcode,
		},
		{
			name:    "truncated header",
			frame:   []byte{framing.PUSH_CODE_LOG_RX_DATA, 1, 2, 3},
			wantErr: ErrTruncatedFrame,
		},
		{
			name:    "truncated transport codes",
			frame:   []byte{framing.PUSH_CODE_LOG_RX_DATA, 1, 2, (framing.PAYLOAD_TYPE_TXT_MSG << 2) | framing.ROUTE_TYPE_TRANSPORT_FLOOD, 0x01, 0x02, 0x03},
			wantErr: ErrTruncatedFrame,
		},
		{
			name:    "reserved hash_size == 4",
			frame:   buildTestRxLogFrame(10, -80, framing.ROUTE_TYPE_FLOOD, framing.PAYLOAD_TYPE_TXT_MSG, 0, nil, (3<<6)|1, []byte{1, 2, 3, 4}, []byte("x")),
			wantErr: ErrInvalidHashSize,
		},
		{
			name:    "path exceeds MAX_PATH_SIZE (3 * 22 = 66 > 64)",
			frame:   buildTestRxLogFrame(10, -80, framing.ROUTE_TYPE_FLOOD, framing.PAYLOAD_TYPE_TXT_MSG, 0, nil, (2<<6)|22, make([]byte, 66), []byte("x")),
			wantErr: ErrPathTooLarge,
		},
		{
			name:    "truncated path bytes",
			frame:   buildTestRxLogFrame(10, -80, framing.ROUTE_TYPE_FLOOD, framing.PAYLOAD_TYPE_TXT_MSG, 0, nil, 0x05, []byte{1, 2}, nil),
			wantErr: ErrTruncatedFrame,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			pkt, err := ParseLogRxData(tc.frame)
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("expected error %v, got %v", tc.wantErr, err)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if pkt.SNR != tc.wantSNR || pkt.RSSI != tc.wantRSSI {
				t.Fatalf("SNR/RSSI mismatch: got (%d, %d), want (%d, %d)", pkt.SNR, pkt.RSSI, tc.wantSNR, tc.wantRSSI)
			}
			if pkt.RouteType != tc.wantRoute || pkt.PayloadType != tc.wantPayType {
				t.Fatalf("header mismatch: got route=%d type=%d, want route=%d type=%d", pkt.RouteType, pkt.PayloadType, tc.wantRoute, tc.wantPayType)
			}
			if pkt.HasTransportCodes != tc.wantTransport || pkt.TransportCodes != tc.wantTC {
				t.Fatalf("transport codes mismatch: got %v (%v), want %v (%v)", pkt.HasTransportCodes, pkt.TransportCodes, tc.wantTransport, tc.wantTC)
			}
			if pkt.HashSize != tc.wantHashSize || pkt.HashCount != tc.wantHashCount {
				t.Fatalf("path_len decode mismatch: got size=%d count=%d, want size=%d count=%d", pkt.HashSize, pkt.HashCount, tc.wantHashSize, tc.wantHashCount)
			}
			if !bytes.Equal(pkt.Path, tc.wantPath) {
				t.Fatalf("path mismatch: got %x, want %x", pkt.Path, tc.wantPath)
			}
			if !bytes.Equal(pkt.InnerPayload, tc.wantInner) {
				t.Fatalf("inner payload mismatch: got %x, want %x", pkt.InnerPayload, tc.wantInner)
			}
		})
	}
}

func TestParseAdvertMetadata(t *testing.T) {
	pubKey := make([]byte, 32)
	for i := range pubKey {
		pubKey[i] = byte(i + 1)
	}

	// Minimal 32-byte advert payload (used in lightweight tests)
	minFrame := buildTestRxLogFrame(16, -75, framing.ROUTE_TYPE_FLOOD, framing.PAYLOAD_TYPE_ADVERT, 0, nil, 0x02, []byte{0xAA, 0xBB}, pubKey)
	pktMin, err := ParseLogRxData(minFrame)
	if err != nil {
		t.Fatalf("minimal advert parse failed: %v", err)
	}
	if !bytes.Equal(pktMin.AdvertPubKey, pubKey) {
		t.Fatalf("minimal advert pubKey mismatch")
	}

	// Full 100-byte + app_data advert payload
	inner := make([]byte, 100)
	copy(inner[0:32], pubKey)
	binary.LittleEndian.PutUint32(inner[32:36], 1700000123)
	// signature at 36:100
	flags := advLatLonMask | advNameMask | 0x01
	inner = append(inner, flags)
	var latLon [8]byte
	lat := int32(55953252)
	lon := int32(-3188267)
	binary.LittleEndian.PutUint32(latLon[0:4], uint32(lat)) // 55.953252
	binary.LittleEndian.PutUint32(latLon[4:8], uint32(lon)) // -3.188267
	inner = append(inner, latLon[:]...)
	inner = append(inner, []byte("Edinburgh-Node")...)

	fullFrame := buildTestRxLogFrame(20, -68, framing.ROUTE_TYPE_FLOOD, framing.PAYLOAD_TYPE_ADVERT, 0, nil, 0x01, []byte{0xCC}, inner)
	pktFull, err := ParseLogRxData(fullFrame)
	if err != nil {
		t.Fatalf("full advert parse failed: %v", err)
	}
	if !bytes.Equal(pktFull.AdvertPubKey, pubKey) {
		t.Fatalf("full advert pubKey mismatch")
	}
	if pktFull.AdvertTimestamp != 1700000123 {
		t.Fatalf("advert timestamp mismatch: got %d", pktFull.AdvertTimestamp)
	}
	if !pktFull.AdvertHasLatLon || pktFull.AdvertLatE6 != 55953252 || pktFull.AdvertLonE6 != -3188267 {
		t.Fatalf("advert lat/lon mismatch: has=%v lat=%d lon=%d", pktFull.AdvertHasLatLon, pktFull.AdvertLatE6, pktFull.AdvertLonE6)
	}
	if pktFull.AdvertName != "Edinburgh-Node" {
		t.Fatalf("advert name mismatch: got %q", pktFull.AdvertName)
	}
}

func TestParseChannelHashExtraction(t *testing.T) {
	tests := []struct {
		name        string
		payloadType byte
		inner       []byte
		wantHasHash bool
		wantHash    uint8
	}{
		{
			name:        "GRP_TXT extracts channel hash",
			payloadType: framing.PAYLOAD_TYPE_GRP_TXT,
			inner:       []byte{0x11, 0xAA, 0xBB, 0xCC},
			wantHasHash: true,
			wantHash:    0x11,
		},
		{
			name:        "GRP_DATA extracts channel hash",
			payloadType: framing.PAYLOAD_TYPE_GRP_DATA,
			inner:       []byte{0xFE, 0x01, 0x02},
			wantHasHash: true,
			wantHash:    0xFE,
		},
		{
			name:        "GRP_TXT empty payload leaves HasChannelHash false",
			payloadType: framing.PAYLOAD_TYPE_GRP_TXT,
			inner:       nil,
			wantHasHash: false,
		},
		{
			name:        "GRP_DATA empty payload leaves HasChannelHash false",
			payloadType: framing.PAYLOAD_TYPE_GRP_DATA,
			inner:       []byte{},
			wantHasHash: false,
		},
		{
			name:        "TXT_MSG leaves HasChannelHash false",
			payloadType: framing.PAYLOAD_TYPE_TXT_MSG,
			inner:       []byte{0x11, 0x22, 0x33},
			wantHasHash: false,
		},
		{
			name:        "ADVERT leaves HasChannelHash false",
			payloadType: framing.PAYLOAD_TYPE_ADVERT,
			inner:       make([]byte, 32),
			wantHasHash: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			frame := buildTestRxLogFrame(12, -80, framing.ROUTE_TYPE_FLOOD, tc.payloadType, 0, nil, 0x01, []byte{0xAA}, tc.inner)
			pkt, err := ParseLogRxData(frame)
			if err != nil {
				t.Fatalf("ParseLogRxData failed: %v", err)
			}
			if pkt.HasChannelHash != tc.wantHasHash {
				t.Fatalf("HasChannelHash = %v, want %v", pkt.HasChannelHash, tc.wantHasHash)
			}
			if pkt.ChannelHash != tc.wantHash {
				t.Fatalf("ChannelHash = 0x%02x, want 0x%02x", pkt.ChannelHash, tc.wantHash)
			}
		})
	}
}
