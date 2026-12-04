package framing

// Direction prefixes for MeshCore wire frames.
const (
	PrefixClientToRadio byte = '<' // 0x3c: Client to companion radio (command)
	PrefixRadioToClient byte = '>' // 0x3e: Companion radio to client (response or push)
)

// Frame dimension bounds and sizes.
const (
	HeaderSize           = 3   // 1 prefix byte + 2 length bytes
	MinPayloadSize       = 1   // Minimum payload length (at least 1 opcode byte)
	MaxPayloadSize       = 512 // Maximum payload length supported by proxy
	FirmwareMaxFrameSize = 172 // Physical radio firmware buffer limit
	MaxPathSize               = 64 // Maximum repeater hop path byte length (MAX_PATH_SIZE)
	PathLenDirect        byte = 0xFF
)

// Command Opcodes (Client -> Radio, Prefix '<')
const (
	CMD_APP_START               byte = 1
	CMD_SEND_TXT_MSG            byte = 2
	CMD_SEND_CHANNEL_TXT_MSG    byte = 3
	CMD_GET_CONTACTS            byte = 4
	CMD_GET_DEVICE_TIME         byte = 5
	CMD_SET_DEVICE_TIME         byte = 6
	CMD_SEND_SELF_ADVERT        byte = 7
	CMD_SET_ADVERT_NAME         byte = 8
	CMD_ADD_UPDATE_CONTACT      byte = 9
	CMD_SYNC_NEXT_MESSAGE       byte = 10
	CMD_SET_RADIO_PARAMS        byte = 11
	CMD_SET_RADIO_TX_POWER      byte = 12
	CMD_RESET_PATH              byte = 13
	CMD_SET_ADVERT_LATLON       byte = 14
	CMD_REMOVE_CONTACT          byte = 15
	CMD_SHARE_CONTACT           byte = 16
	CMD_EXPORT_CONTACT          byte = 17
	CMD_IMPORT_CONTACT          byte = 18
	CMD_REBOOT                  byte = 19
	CMD_GET_BATT_AND_STORAGE    byte = 20
	CMD_SET_TUNING_PARAMS       byte = 21
	CMD_DEVICE_QUERY            byte = 22
	CMD_EXPORT_PRIVATE_KEY      byte = 23
	CMD_IMPORT_PRIVATE_KEY      byte = 24
	CMD_SEND_RAW_DATA           byte = 25
	CMD_SEND_LOGIN              byte = 26
	CMD_SEND_STATUS_REQ         byte = 27
	CMD_HAS_CONNECTION          byte = 28
	CMD_LOGOUT                  byte = 29
	CMD_GET_CONTACT_BY_KEY      byte = 30
	CMD_GET_CHANNEL             byte = 31
	CMD_SET_CHANNEL             byte = 32
	CMD_SIGN_START              byte = 33
	CMD_SIGN_DATA               byte = 34
	CMD_SIGN_FINISH             byte = 35
	CMD_SEND_TRACE_PATH         byte = 36
	CMD_SET_DEVICE_PIN          byte = 37
	CMD_SET_OTHER_PARAMS        byte = 38
	CMD_SEND_TELEMETRY_REQ      byte = 39
	CMD_GET_CUSTOM_VARS         byte = 40
	CMD_SET_CUSTOM_VAR          byte = 41
	CMD_GET_ADVERT_PATH         byte = 42
	CMD_GET_TUNING_PARAMS       byte = 43
	// Opcodes 44..49 are parked in firmware for future Wi-Fi operations.
	CMD_SEND_BINARY_REQ         byte = 50
	CMD_FACTORY_RESET           byte = 51
	CMD_SEND_PATH_DISCOVERY_REQ byte = 52
	// Opcode 53 is unassigned in firmware.
	CMD_SET_FLOOD_SCOPE_KEY     byte = 54
	CMD_SEND_CONTROL_DATA       byte = 55
	CMD_GET_STATS               byte = 56
	CMD_SEND_ANON_REQ           byte = 57
	CMD_SET_AUTOADD_CONFIG      byte = 58
	CMD_GET_AUTOADD_CONFIG      byte = 59
	CMD_GET_ALLOWED_REPEAT_FREQ byte = 60
	CMD_SET_PATH_HASH_MODE      byte = 61
	CMD_SEND_CHANNEL_DATA       byte = 62
	CMD_SET_DEFAULT_FLOOD_SCOPE byte = 63
	CMD_GET_DEFAULT_FLOOD_SCOPE byte = 64
	CMD_SEND_RAW_PACKET         byte = 65
	CMD_RUN_CLI_COMMAND         byte = 66
)

// Stats sub-types for CMD_GET_STATS (56).
const (
	STATS_TYPE_CORE    byte = 0
	STATS_TYPE_RADIO   byte = 1
	STATS_TYPE_PACKETS byte = 2
)

// Synchronous Response Codes (Radio -> Client, Prefix '>', payload[0] < 0x80)
const (
	RESP_CODE_OK                  byte = 0
	RESP_CODE_ERR                 byte = 1
	RESP_CODE_CONTACTS_START      byte = 2
	RESP_CODE_CONTACT             byte = 3
	RESP_CODE_END_OF_CONTACTS     byte = 4
	RESP_CODE_SELF_INFO           byte = 5
	RESP_CODE_SENT                byte = 6
	RESP_CODE_CONTACT_MSG_RECV    byte = 7
	RESP_CODE_CHANNEL_MSG_RECV    byte = 8
	RESP_CODE_CURR_TIME           byte = 9
	RESP_CODE_NO_MORE_MESSAGES    byte = 10
	RESP_CODE_EXPORT_CONTACT      byte = 11
	RESP_CODE_BATT_AND_STORAGE    byte = 12
	RESP_CODE_DEVICE_INFO         byte = 13
	RESP_CODE_PRIVATE_KEY         byte = 14
	RESP_CODE_DISABLED            byte = 15
	RESP_CODE_CONTACT_MSG_RECV_V3 byte = 16
	RESP_CODE_CHANNEL_MSG_RECV_V3 byte = 17
	RESP_CODE_CHANNEL_INFO        byte = 18
	RESP_CODE_SIGN_START          byte = 19
	RESP_CODE_SIGNATURE           byte = 20
	RESP_CODE_CUSTOM_VARS         byte = 21
	RESP_CODE_ADVERT_PATH         byte = 22
	RESP_CODE_TUNING_PARAMS       byte = 23
	RESP_CODE_STATS               byte = 24
	RESP_CODE_AUTOADD_CONFIG      byte = 25
	RESP_CODE_ALLOWED_REPEAT_FREQ byte = 26
	RESP_ALLOWED_REPEAT_FREQ      byte = 26 // Firmware macro alias in MyMesh.cpp
	RESP_CODE_CHANNEL_DATA_RECV   byte = 27
	RESP_CODE_DEFAULT_FLOOD_SCOPE byte = 28
	RESP_CODE_CLI_REPLY           byte = 29
)

// Error sub-codes returned in byte 1 of RESP_CODE_ERR frames.
const (
	ERR_CODE_UNSUPPORTED_CMD byte = 1
	ERR_CODE_NOT_FOUND       byte = 2
	ERR_CODE_TABLE_FULL      byte = 3
	ERR_CODE_BAD_STATE       byte = 4
	ERR_CODE_FILE_IO_ERROR   byte = 5
	ERR_CODE_ILLEGAL_ARG     byte = 6
)

// Asynchronous Push Codes (Radio -> Client, Prefix '>', payload[0] >= 0x80)
const (
	PUSH_CODE_ADVERT                  byte = 0x80
	PUSH_CODE_PATH_UPDATED            byte = 0x81
	PUSH_CODE_SEND_CONFIRMED          byte = 0x82
	PUSH_CODE_MSG_WAITING             byte = 0x83
	PUSH_CODE_RAW_DATA                byte = 0x84
	PUSH_CODE_LOGIN_SUCCESS           byte = 0x85
	PUSH_CODE_LOGIN_FAIL              byte = 0x86
	PUSH_CODE_STATUS_RESPONSE         byte = 0x87
	PUSH_CODE_LOG_RX_DATA             byte = 0x88
	PUSH_CODE_TRACE_DATA              byte = 0x89
	PUSH_CODE_NEW_ADVERT              byte = 0x8A
	PUSH_CODE_TELEMETRY_RESPONSE      byte = 0x8B
	PUSH_CODE_BINARY_RESPONSE         byte = 0x8C
	PUSH_CODE_PATH_DISCOVERY_RESPONSE byte = 0x8D
	PUSH_CODE_CONTROL_DATA            byte = 0x8E
	PUSH_CODE_CONTACT_DELETED         byte = 0x8F
	PUSH_CODE_CONTACTS_FULL           byte = 0x90
)

// Over-the-air LoRa Packet header route types (header & 0x03).
const (
	ROUTE_TYPE_TRANSPORT_FLOOD  byte = 0x00
	ROUTE_TYPE_FLOOD            byte = 0x01
	ROUTE_TYPE_DIRECT           byte = 0x02
	ROUTE_TYPE_TRANSPORT_DIRECT byte = 0x03
)

// Over-the-air LoRa Packet header payload types ((header >> 2) & 0x0F).
const (
	PAYLOAD_TYPE_REQ        byte = 0x00
	PAYLOAD_TYPE_RESPONSE   byte = 0x01
	PAYLOAD_TYPE_TXT_MSG    byte = 0x02
	PAYLOAD_TYPE_ACK        byte = 0x03
	PAYLOAD_TYPE_ADVERT     byte = 0x04
	PAYLOAD_TYPE_GRP_TXT    byte = 0x05
	PAYLOAD_TYPE_GRP_DATA   byte = 0x06
	PAYLOAD_TYPE_ANON_REQ   byte = 0x07
	PAYLOAD_TYPE_PATH       byte = 0x08
	PAYLOAD_TYPE_TRACE      byte = 0x09
	PAYLOAD_TYPE_MULTIPART  byte = 0x0A
	PAYLOAD_TYPE_CONTROL    byte = 0x0B
	PAYLOAD_TYPE_RAW_CUSTOM byte = 0x0F
)

// IsResponse returns true if the opcode falls in the synchronous response range (0x00..0x7F).
func IsResponse(opcode byte) bool {
	return opcode < 0x80
}

// IsPush returns true if the opcode falls in the asynchronous push range (0x80..0xFF).
func IsPush(opcode byte) bool {
	return opcode >= 0x80
}
