# pathspool

`internal/pathspool` provides over-the-air LoRa mesh packet decoding for `PUSH_CODE_LOG_RX_DATA` (`0x88`), a persistent contact advert path cache (`paths.json`), and a bounded FIFO correlation window linking raw RF frames to harvested offline messages.

The package overcomes two volatile SRAM limits on ESP32 MeshCore companion firmware (`MyMesh.cpp`): the 16-entry circular `advert_paths[]` array that evicts older contacts or wipes on reboot, and the V3 offline message queue that discards repeater hop hashes (`path[]`) and RSSI to conserve microcontroller RAM.

### Non-Goals
- **No Socket Management or Framing**: Length-prefixed TCP framing belongs to [`internal/framing/`](../framing/README.md), and upstream/downstream transport belongs to [`internal/upstream/`](../upstream/README.md) and [`internal/proxy/`](../proxy/README.md).
- **No Message Ring Persistence**: Durable message storage and per-consumer cursors belong to [`internal/buffer/`](../buffer/README.md).

---

## 1. Design

### 1.1 Over-the-Air LoRa Packet & Path Decoder
`ParseLogRxData(frame []byte)` decodes `PUSH_CODE_LOG_RX_DATA` (`0x88`) frames structured as `[0x88, snr_x4(int8), rssi(int8), raw_lora_packet...]`:
1. **Header Bitfields**: Extracts `route_type = header & 0x03`, `payload_type = (header >> 2) & 0x0F`, and `payload_ver = (header >> 6) & 0x03`.
2. **Optional Transport Codes**: When `route_type` is `ROUTE_TYPE_TRANSPORT_FLOOD` (`0x00`) or `ROUTE_TYPE_TRANSPORT_DIRECT` (`0x03`), reads and skips the 4-byte `transport_codes` (`2 x uint16` little-endian) before `path_len`.
3. **Hop Width & Path Bounds**: Decodes `hash_size = (path_len >> 6) + 1` and `hash_count = path_len & 63`, enforcing `hash_size != 4` (reserved/invalid), `hash_size * hash_count <= 64` (`MAX_PATH_SIZE`), and strict slice bounds with typed sentinel errors (`ErrInvalidOpcode`, `ErrTruncatedFrame`, `ErrInvalidHashSize`, `ErrPathTooLarge`).
4. **Advert Metadata Extraction**: For `PAYLOAD_TYPE_ADVERT` (`0x04`), extracts `pub_key` (`[0:32]`), optional `timestamp` (`[32:36]`), and optional `app_data` flags (`ADV_LATLON_MASK`, `ADV_NAME_MASK` after the 64-byte signature at `[36:100]`).
5. **Channel Hash Extraction**: For `PAYLOAD_TYPE_GRP_TXT` (`0x05`) and `PAYLOAD_TYPE_GRP_DATA` (`0x06`), when `len(InnerPayload) >= 1`, sets `HasChannelHash = true` and `ChannelHash = InnerPayload[0]` (the 1-byte SHA-256 prefix of the channel PSK) for low-cardinality channel observability without touching decryption keys.

### 1.2 Persistent Advert Path Store (`paths.json`)
`PathStore` maintains a mutex-synchronized bounded map (default capacity 4,096 contacts) persisted atomically to `<storage_dir>/paths.json` via temp-file write, `Sync()`, `Close()`, and `os.Rename`:
- **Lookup Keys**: Supports lookup by full 32-byte public key or by 7-byte `pubkey_prefix` (matching firmware `CMD_GET_ADVERT_PATH` semantics), upgrading 7-byte prefix entries when a full 32-byte key is observed.
- **Authoritative Inbound Paths Only**: Rejects `OUT_PATH_UNKNOWN` (`0xFF`) and invalid hop sizes so unrouted contact stubs never overwrite valid inbound RF paths.
- **Debounced Asynchronous Disk Persistence & Graceful Flush**: To prevent RF advert bursts from executing synchronous full-file JSON rewrites and `fsync` calls on the upstream `pushLoop` thread (which would stall `pushCh` and block `readerLoop`), `Upsert` updates the in-memory `records` map immediately and marks the store dirty for a background flush worker (or flushes synchronously on `Flush()` / `Close()`).
- **Wire Serialization**: `EncodeAdvertPathResponse` formats cached `PathRecord` entries directly into `RESP_CODE_ADVERT_PATH` (`22`) wire payloads (`[22, recv_timestamp_le[4], path_len, path...]`).

### 1.3 Ephemeral RX Log Correlation Window (`RXCorrelator`)
`RXCorrelator` maintains a bounded 32-entry FIFO staging ring with a 10-second TTL for message-bearing `0x88` frames (`PAYLOAD_TYPE_RESPONSE` `0x01`, `PAYLOAD_TYPE_TXT_MSG` `0x02`, `PAYLOAD_TYPE_GRP_TXT` `0x05`, `PAYLOAD_TYPE_GRP_DATA` `0x06`, `PAYLOAD_TYPE_ANON_REQ` `0x07`):
- **Direct-Hop Normalization**: Direct-routed RF frames (`ROUTE_TYPE_DIRECT` `0x02`, `ROUTE_TYPE_TRANSPORT_DIRECT` `0x03`) normalize `effectivePathLen` to `0xFF`, matching V3 firmware frames where `path_len == 0xFF` or `hash_count == 0`.
- **Category & SNR Matching**: Matches `7`/`16` against `0x01`/`0x02`/`0x07`, `8`/`17` against `0x05`, and `27` against `0x06`, additionally verifying `int8(msgFrame[1]) == pkt.SNR` for V3 frames (`16`, `17`, `27`).
- **FIFO Consumption**: Pops the oldest matching unconsumed `0x88` frame so `internal/buffer` can persist it alongside the harvested message (`rx_log_hex,omitempty` in `messages.jsonl`) for offline client replay.

---

## 2. Alternatives Considered

### 2.1 Parsing Full Decrypted Payloads vs RF Header + SNR Correlation
- **Proposed**: Attempt to decrypt RF payloads inside the proxy using channel PSKs and peer shared secrets to match messages by cryptographic MAC.
- **Rejection**: Requires holding all user private keys and channel secrets in the proxy, violating minimal trust boundaries. Because `upstream` delivers `0x88` and `0x83` in strict FIFO order within milliseconds, matching by RF payload category, normalized `path_len`, and `snr_x4` achieves exact correlation without touching encryption keys.
- **Chosen Design**: Zero-key RF header, normalized `path_len`, and V3 `snr_x4` FIFO correlation.

---

## 3. Verification Gate

Run `go test -race ./internal/pathspool/...` and verify exit code `0` with zero race warnings.
