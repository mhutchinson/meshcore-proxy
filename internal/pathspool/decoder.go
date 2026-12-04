package pathspool

import (
	"bytes"
	"encoding/binary"
	"errors"
	"strings"

	"github.com/mhutchinson/meshcore-proxy/internal/framing"
)

var (
	// ErrInvalidOpcode indicates a frame does not start with PUSH_CODE_LOG_RX_DATA (0x88).
	ErrInvalidOpcode = errors.New("pathspool: frame is not PUSH_CODE_LOG_RX_DATA (0x88)")
	// ErrTruncatedFrame indicates an RX log frame ended before expected header or path bytes.
	ErrTruncatedFrame = errors.New("pathspool: truncated RX log frame")
	// ErrInvalidHashSize indicates the encoded path_len specifies reserved hop hash size 4.
	ErrInvalidHashSize = errors.New("pathspool: reserved path hash size 4 is invalid")
	// ErrPathTooLarge indicates the decoded path byte length exceeds MAX_PATH_SIZE (64).
	ErrPathTooLarge = errors.New("pathspool: decoded path exceeds MAX_PATH_SIZE (64)")
)

const (
	advLatLonMask byte = 0x10
	advFeat1Mask  byte = 0x20
	advFeat2Mask  byte = 0x40
	advNameMask   byte = 0x80
)

// RxLogPacket represents a decoded PUSH_CODE_LOG_RX_DATA (0x88) over-the-air LoRa frame.
type RxLogPacket struct {
	Raw               []byte
	SNR               int8
	RSSI              int8
	Header            byte
	RouteType         byte
	PayloadType       byte
	PayloadVer        byte
	HasTransportCodes bool
	TransportCodes    [2]uint16
	PathLen           byte
	HashSize          int
	HashCount         int
	Path              []byte
	InnerPayload      []byte

	HasChannelHash bool
	ChannelHash    uint8

	AdvertPubKey    []byte
	AdvertTimestamp uint32
	AdvertHasLatLon bool
	AdvertLatE6     int32
	AdvertLonE6     int32
	AdvertName      string
}

// ParseLogRxData parses a PUSH_CODE_LOG_RX_DATA (0x88) wire payload into an RxLogPacket.
func ParseLogRxData(frame []byte) (*RxLogPacket, error) {
	if len(frame) < 1 || frame[0] != framing.PUSH_CODE_LOG_RX_DATA {
		return nil, ErrInvalidOpcode
	}
	if len(frame) < 5 {
		return nil, ErrTruncatedFrame
	}

	raw := frame[3:]
	header := raw[0]
	routeType := header & 0x03
	payloadType := (header >> 2) & 0x0F
	payloadVer := (header >> 6) & 0x03

	offset := 1
	var hasTransportCodes bool
	var transportCodes [2]uint16

	if routeType == framing.ROUTE_TYPE_TRANSPORT_FLOOD || routeType == framing.ROUTE_TYPE_TRANSPORT_DIRECT {
		if offset+4 >= len(raw) {
			return nil, ErrTruncatedFrame
		}
		transportCodes[0] = binary.LittleEndian.Uint16(raw[offset : offset+2])
		transportCodes[1] = binary.LittleEndian.Uint16(raw[offset+2 : offset+4])
		hasTransportCodes = true
		offset += 4
	}

	if offset >= len(raw) {
		return nil, ErrTruncatedFrame
	}
	pathLen := raw[offset]
	offset++

	hashSize := int((pathLen >> 6) + 1)
	if hashSize == 4 {
		return nil, ErrInvalidHashSize
	}
	hashCount := int(pathLen & 63)
	pathByteLen := hashSize * hashCount
	if pathByteLen > framing.MaxPathSize {
		return nil, ErrPathTooLarge
	}
	if offset+pathByteLen > len(raw) {
		return nil, ErrTruncatedFrame
	}

	pkt := &RxLogPacket{
		Raw:               bytes.Clone(frame),
		SNR:               int8(frame[1]),
		RSSI:              int8(frame[2]),
		Header:            header,
		RouteType:         routeType,
		PayloadType:       payloadType,
		PayloadVer:        payloadVer,
		HasTransportCodes: hasTransportCodes,
		TransportCodes:    transportCodes,
		PathLen:           pathLen,
		HashSize:          hashSize,
		HashCount:         hashCount,
		Path:              bytes.Clone(raw[offset : offset+pathByteLen]),
		InnerPayload:      bytes.Clone(raw[offset+pathByteLen:]),
	}

	if (payloadType == framing.PAYLOAD_TYPE_GRP_TXT || payloadType == framing.PAYLOAD_TYPE_GRP_DATA) && len(pkt.InnerPayload) >= 1 {
		pkt.ChannelHash = pkt.InnerPayload[0]
		pkt.HasChannelHash = true
	}

	if payloadType == framing.PAYLOAD_TYPE_ADVERT && len(pkt.InnerPayload) >= 32 {
		pkt.AdvertPubKey = bytes.Clone(pkt.InnerPayload[0:32])
		if len(pkt.InnerPayload) >= 36 {
			pkt.AdvertTimestamp = binary.LittleEndian.Uint32(pkt.InnerPayload[32:36])
		}
		if len(pkt.InnerPayload) > 100 {
			parseAdvertAppData(pkt, pkt.InnerPayload[100:])
		}
	}

	return pkt, nil
}

func parseAdvertAppData(pkt *RxLogPacket, appData []byte) {
	if len(appData) == 0 {
		return
	}
	flags := appData[0]
	off := 1

	if flags&advLatLonMask != 0 {
		if off+8 > len(appData) {
			return
		}
		pkt.AdvertLatE6 = int32(binary.LittleEndian.Uint32(appData[off : off+4]))
		pkt.AdvertLonE6 = int32(binary.LittleEndian.Uint32(appData[off+4 : off+8]))
		pkt.AdvertHasLatLon = true
		off += 8
	}
	if flags&advFeat1Mask != 0 {
		if off+2 > len(appData) {
			return
		}
		off += 2
	}
	if flags&advFeat2Mask != 0 {
		if off+2 > len(appData) {
			return
		}
		off += 2
	}
	if flags&advNameMask != 0 && off < len(appData) {
		pkt.AdvertName = strings.TrimRight(string(appData[off:]), "\x00")
	}
}
