# Milestone 2: Always-On Path Spooling, RX Log Correlation & Advert Path Virtualization

**Status**: ✅ **Complete**  
**Target Completion**: 2026-W47  
**Base Commit**: `1fd63af`  
**Epic**: Eliminate repeater path and RF diagnostic loss for offline downstream clients by continuously decoding `PUSH_CODE_LOG_RX_DATA` (`0x88`) frames, persisting contact advert paths to virtualize `CMD_GET_ADVERT_PATH` (`42`), correlating RF reception logs with harvested offline messages for replay on reconnect, and closing M1 protocol completeness gaps.

---

## 1. Objectives & Success Criteria

1. **Over-the-Air LoRa Packet & Path Decoding**: Accurately parse `PUSH_CODE_LOG_RX_DATA` (`0x88`) frames (SNR, RSSI, RF `header` bitfields, optional `transport_codes`, encoded `path_len` with 1/2/3-byte hop widths, repeater `path[]` bytes, and `PAYLOAD_TYPE_ADVERT` metadata) with strict bounds checks and zero panics on malformed RF payloads.
2. **Offloaded Persistent Advert Path Cache (`CMD_GET_ADVERT_PATH` `42`)**: Overcome the ESP32 firmware's volatile 16-entry SRAM `advert_paths[]` circular buffer by harvesting paths from `PUSH_CODE_LOG_RX_DATA` (`0x88` with `PAYLOAD_TYPE_ADVERT`) and background `CMD_GET_ADVERT_PATH` (`42`) queries triggered on `PUSH_CODE_ADVERT` (`0x80`), `PUSH_CODE_PATH_UPDATED` (`0x81`), and `PUSH_CODE_NEW_ADVERT` (`0x8A`) into `<storage_dir>/paths.json` (excluding `0xFF` unknown paths). Virtualize `CMD_GET_ADVERT_PATH` (`42`) from proxy storage with upstream fallback on cache miss.
3. **Offline Message-to-Path Correlation & Replay**: Because `RESP_CODE_CONTACT_MSG_RECV_V3` (`16`), `RESP_CODE_CHANNEL_MSG_RECV_V3` (`17`), and `RESP_CODE_CHANNEL_DATA_RECV` (`27`) discard repeater hop hashes (`path[]`) and RSSI in radio SRAM, correlate each harvested message against a bounded 32-entry / 10-second FIFO staging ring (`RXCorrelator`), persist `rx_log_hex,omitempty` in `messages.jsonl`, and atomically emit the correlated `0x88` frame immediately before the message frame when offline clients (`entry.SeqID <= session.connectedAtSeqID`) sync via `CMD_SYNC_NEXT_MESSAGE` (`10`) without duplicating `0x88` on already-connected live clients.
4. **Protocol Completeness & Concurrency Hardening**: Refresh cached handshake frames (`RESP_CODE_SELF_INFO` / `RESP_CODE_DEVICE_INFO`) on mutating admin commands (`8`, `11`, `12`, `14`, `19`, `24`, `37`, `38`, `61`), resolve the `CMD_SEND_TELEMETRY_REQ` (`39`, `len == 4`) self-telemetry `0x8B` routing quirk, enforce ordered FIFO push delivery in `upstream`, and remediate all M1 critic concurrency/durability findings (per-group `SyncNext` lock outside `b.mu`, disk `Write`/`Sync`/`Close` checks before `os.Rename`, per-client write deadlines and non-blocking push queues, and context-watcher goroutine cleanup).
5. **Deterministic Verification Gate**: Extend `internal/mockradio` with `0x88` RF emission and 16-entry `advert_paths[]` eviction emulation, and pass `just test`, `just test-race`, `just build`, and `just check` with exit code 0.

---

## 2. Actionable Task Breakdown

### Phase 2.1: Over-the-Air Packet Header & Path Decoder (`internal/pathspool`)
- [x] **2.1.1 Raw LoRa Packet Parser**: Implemented `ParseLogRxData(frame []byte) (*RxLogPacket, error)` decoding `snr_x4` (`int8`), `rssi` (`int8`), `header` (`route_type`, `payload_type`, `payload_ver`), optional 4-byte `transport_codes` (`route_type == 0x00` or `0x03`), `path_len` (`hash_size = (path_len >> 6) + 1`, `hash_count = path_len & 63`), `path[]` byte slice, and inner `payload[]`.
- [x] **2.1.2 Bounds & Corruption Guardrails**: Rejected truncated frames, reserved `hash_size == 4`, and `hash_count * hash_size > 64` (`MAX_PATH_SIZE`) cleanly with typed sentinel errors (`ErrInvalidOpcode`, `ErrTruncatedFrame`, `ErrInvalidHashSize`, `ErrPathTooLarge`).
- [x] **2.1.3 Advert Payload Extractor**: For `PAYLOAD_TYPE_ADVERT` (`0x04`), extracted sender `pub_key` (`[0:32]`), optional `timestamp` (`uint32` LE `[32:36]`), and optional node name and GPS coordinates from `app_data` flags (`ADV_NAME_MASK`, `ADV_LATLON_MASK`) after the 64-byte signature (`[36:100]`).
- [x] **2.1.4 Table-Driven Codec Tests**: Verified parsing across 1-, 2-, and 3-byte hop hash widths, scoped transport codes, zero-hop direct packets, advert metadata, and truncated/oversized edge cases in `internal/pathspool/decoder_test.go`.

### Phase 2.2: Persistent Advert & Contact Path Cache (`CMD_GET_ADVERT_PATH` `42` Virtualization)
- [x] **2.2.1 Persistent Path Store (`<storage_dir>/paths.json`)**: Implemented `PathStore` in `internal/pathspool/store.go` managing a thread-safe bounded map (capacity 4,096 contacts keyed by 32-byte `pub_key` or 7-byte prefix, upgrading prefix entries to 32-byte keys, rejecting `0xFF` unknown paths), persisted atomically via temp file (`Write`/`Sync`/`Close` verified) + `os.Rename`.
- [x] **2.2.2 Multi-Source Path Ingestion**:
  - Updated `PathStore` directly on `PUSH_CODE_LOG_RX_DATA` (`0x88` with `PAYLOAD_TYPE_ADVERT` `0x04`).
  - Spawned asynchronous background `CMD_GET_ADVERT_PATH` (`42`) harvest queries on `PUSH_CODE_ADVERT` (`0x80`), `PUSH_CODE_PATH_UPDATED` (`0x81`), and `PUSH_CODE_NEW_ADVERT` (`0x8A`), preserving existing SNR/RSSI when path bytes match.
- [x] **2.2.3 Virtualized `CMD_GET_ADVERT_PATH` (`42`) Interceptor**: Marked `CMD_GET_ADVERT_PATH` (`42`) as `ActionVirtualized` in `internal/proxy/rbac.go`; validated `len(payload) >= 9`, served synthesized `RESP_CODE_ADVERT_PATH` (`22`: `[22][recv_timestamp:u32][path_len:1][path:path_bytes]`) from `PathStore` on hit, and fell back to `upstream.Execute` on miss (caching valid `22` responses).
- [x] **2.2.4 Handshake Cache Refresh & Self-Telemetry Quirk Fix**: Refreshed `RESP_CODE_DEVICE_INFO` / `RESP_CODE_SELF_INFO` under `txMu` in `internal/upstream/upstream.go` after successful mutating commands (`8`, `11`, `12`, `14`, `19`, `24`, `37`, `38`, `61`), routed `PUSH_CODE_TELEMETRY_RESPONSE` (`0x8B`) synchronously when `activeTx.cmd` is 4-byte `CMD_SEND_TELEMETRY_REQ` (`39`), and serialized `onPush` delivery on a single ordered FIFO worker.

### Phase 2.3: Message-to-Path Correlation & Replay (`internal/pathspool`, `internal/buffer`, `internal/proxy`)
- [x] **2.3.1 Ephemeral RX Log Correlation Window**: Implemented `RXCorrelator` in `internal/pathspool/correlator.go` with a bounded 32-entry FIFO staging ring and 10-second TTL for message RF payload types (`0x01`, `0x02`, `0x05`, `0x06`, `0x07`).
- [x] **2.3.2 Correlation Rules & JSONL Schema Extension**:
  - Matched `7`/`16` against RF types `0x02`/`0x01`/`0x07`, `8`/`17` against `0x05`, and `27` against `0x06`.
  - Normalized direct-hop `0xFF` (`PATH_LEN_DIRECT`) against `ROUTE_TYPE_DIRECT`/`ROUTE_TYPE_TRANSPORT_DIRECT` or `HashCount == 0`, and matched `int8(msgFrame[1]) == pkt.SNR` for V3 frames (`16`, `17`, `27`).
  - Extended `MessageEntry` with `RXLogPayload []byte` (`rx_log_hex,omitempty` in `messages.jsonl`) and `RingBuffer.AppendWithRXLog` while preserving full backward compatibility with M1 `messages.jsonl`.
- [x] **2.3.3 Atomic Offline-Only `0x88` Replay on `CMD_SYNC_NEXT_MESSAGE` (`10`)**: Recorded `connectedAtSeqID` (`ringBuffer.HeadSeqID()`) on `Session` creation, added `replay_rx_log_on_sync` listener config (default `true`), and transmitted `[rxLog0x88, msgFrame]` atomically under a single `writeMu` lock (`Session.WriteFrames`) when `entry.SeqID <= session.connectedAtSeqID` before advancing the cursor.

### Phase 2.4: MockRadio Path Emulation & Multi-Client E2E Tests
- [x] **2.4.1 MockRadio `0x88` & `advert_paths[]` Emulation**: Extended `internal/mockradio` with a 16-entry `advert_paths` MRU ring, `CMD_GET_ADVERT_PATH` (`42`), `CMD_SET_ADVERT_NAME` (`8`), `CMD_SEND_TELEMETRY_REQ` (`39`), `QueueIncomingMessageWithPath`, `InjectAdvertWithPath`, and `ClearAdvertPaths`.
- [x] **2.4.2 End-to-End Offline Path & Advert Retention Tests**:
  - Verified 20-contact advert path persistence beyond `mockradio`'s 16-entry SRAM eviction and across a full proxy restart (`TestAdvertPathPersistenceBeyond16EntryEvictionAndRestart`).
  - Verified offline 3-hop and 0-hop direct message `0x88` replay ahead of `RESP_CODE_CONTACT_MSG_RECV_V3` (`16`) for reconnecting `phone`, with zero duplicate `0x88` on already-connected `ha` (`TestOfflineMessagePathReplayAndLiveNoDuplicate`).
  - Verified 4-byte `CMD_SEND_TELEMETRY_REQ` (`39`) synchronous `0x8B` routing and `CMD_SET_ADVERT_NAME` (`8`) handshake cache refresh (`TestSelfTelemetryQuirkAndHandshakeCacheRefresh`).
  - Verified slow/stalled client eviction and non-blocking behavior across concurrent sessions and cursor groups (`TestStalledClientEvictionDoesNotBlockHealthyClients`, `TestStalledSyncDoesNotBlockOtherGroupsOrAppend`).
- [x] **2.4.3 Verification Gate Execution**: Validated `just test`, `just test-race`, `just build`, and `just check` pass with exit code `0`.

---

## 3. Verification Gate

```bash
just test
just test-race
just build
just check
```

Exit code must be `0` across all four checks with zero data races or warnings.
