# Milestone 5 (v0.2.0): Protocol UX & Delivery Hardening

**Status**: Complete  
**Target Completion**: 2026-W52  
**Epic**: Deliver protocol fidelity, multi-client UX polish, at-least-once sync durability, and radio offload for `meshcore-proxy` (`v0.2.0`): fix `RESP_CODE_SELF_INFO` `node_name` offset (`58`) and outbound send responses in `mockradio` and `protocol-packets.md`, add opt-in cross-client outbound message echoes (`echo_outbound`), enable at-least-once deferred cursor acknowledgment (`deferred_cursor_ack`) by default, unicast-route late LoRa delivery ACKs (`PUSH_CODE_SEND_CONFIRMED` `0x82`) to the originating session, cache `CMD_GET_CHANNEL` (`31`) responses in memory, add opt-in Harvester message deduplication (`dedup_window`), and expose Prometheus metrics for all five features.

---

## 1. Objectives & Success Criteria

1. **Wire-Fidelity Prerequisites (`docs/protocol-packets.md`, `internal/mockradio`)**:
   - Fix `RESP_CODE_SELF_INFO` (`5`) layout so `node_name` starts at byte offset `58` (not `57`) and runs to the end of the frame without NUL termination; update `RESP_CODE_CONTACT` (`3`) and `PUSH_CODE_NEW_ADVERT` (`0x8A`) frame lengths from `147` to `148` bytes.
   - Update `mockradio` default `selfInfo` to a real `>= 58`-byte `RESP_CODE_SELF_INFO` payload with `node_name` at offset `58` and update `CMD_SET_ADVERT_NAME` (`8`) to write at offset `58`.
   - Update `mockradio` so `CMD_SEND_CHANNEL_TXT_MSG` (`3`) replies `[RESP_CODE_OK (0)]` and `CMD_SEND_TXT_MSG` (`2`) replies a 10-byte `[RESP_CODE_SENT (6), is_flood(0), tag_or_ack(u32 LE), est_timeout_ms(u32 LE)]` with a deterministic non-zero `tag_or_ack` and `est_timeout_ms = 5000`.
2. **Cross-Client Outbound Message Echo (`internal/proxy`, `internal/upstream`, `internal/buffer`)**:
   - Add `echo_outbound` (`"none"` default, `"channels"`, `"all"`) to `ListenerConfig` and validate it in `Config.Validate()`.
   - Add `SelfName() string` to `upstream.Client` extracting `strings.TrimRight(string(cachedSelfInfo[58:]), "\x00")` (returning `""` if `len < 59`).
   - Add `OriginCursorGroup` (`json:"origin_cursor_group,omitempty"`) and `AppendEcho` to `RingBuffer` plus `EntryFilter` support in `HasUnreadFiltered` and `SyncNextEntryFiltered` so self-echoes are skipped, phantom `0x83` wakeups never fire, and trailing skipped echoes advance the cursor past them on `RESP_CODE_NO_MORE_MESSAGES`.
   - Synthesize `RESP_CODE_CHANNEL_MSG_RECV_V3` (`17`) on `CMD_SEND_CHANNEL_TXT_MSG` (`3`) `RESP_CODE_OK` (`txt_type == 0`) using `<selfName>: <text>` (falling back to `"Self"`), and synthesize `RESP_CODE_CONTACT_MSG_RECV_V3` (`16`) on `CMD_SEND_TXT_MSG` (`2`) `RESP_CODE_SENT` strictly for plain text (`txt_type == 0`) using `[Sent] <text>`, truncating cleanly on UTF-8 rune boundaries to `<= 172` bytes.
3. **Deferred Cursor Acknowledgment (`internal/proxy`, `internal/buffer`)**:
   - Add `deferred_cursor_ack *bool` to `ListenerConfig` defaulting to `true`.
   - Add monotonic `AdvanceCursor(cursorGroup, seqID)` on `RingBuffer` and deferred delivery mode on `SyncNextEntryFiltered`.
   - Track `pendingAckSeqID` per `Session`, committing via `AdvanceCursor` only upon receipt of the client's next valid `<` frame in `readLoop`; leave cursor uncommitted on disconnect or error for at-least-once delivery. Preserve immediate advance-on-write when `deferred_cursor_ack: false`.
4. **Late LoRa-Delivery ACK (`0x82`) Routing (`internal/upstream`, `internal/proxy`)**:
   - Add `ExecuteWithHook(ctx, cmd, onResp)` on `upstream.Client` invoking `onResp` synchronously inside `readerLoop` when the reply arrives, before reading any subsequent `0x82` frame from the socket.
   - Maintain a bounded (max 512 entries) TTL map (`TTL = max(3*est_timeout_ms, 2m)`) in `proxy.Server` mapping `ack_crc` from `RESP_CODE_SENT` (`6`) to the originating `sessionID`.
   - Intercept `PUSH_CODE_SEND_CONFIRMED` (`0x82`) in `HandleUpstreamPush`, unicast to the originating live session, or drop orphaned confirmations without broadcasting to `observer` or unrelated sessions.
5. **`CMD_GET_CHANNEL` (`31`) Read Caching (`internal/upstream`, `internal/proxy`)**:
   - Cache full cloned `RESP_CODE_CHANNEL_INFO` (`18`) payloads during upstream handshake probing alongside 1-byte secret hashes; update on `CMD_SET_CHANNEL` (`32`), clear and re-probe on `CMD_FACTORY_RESET` (`51`) and reconnect.
   - Serve `CMD_GET_CHANNEL` (`31`) from cache strictly after RBAC allows it (`observer` continues to receive `RESP_CODE_DISABLED` `15`), falling back upstream on miss and caching valid replies.
6. **Opt-In Received Message Deduplication (`internal/buffer`, `internal/proxy`, `cmd/meshcore-proxy`)**:
   - Add `storage.dedup_window` (`time.Duration` string, default `"0s"` disabled, rejecting negative durations).
   - In `Harvester.drainLoop()`, run `correlator.MatchMessage(resp)` before the dedup check so `0x88` correlation never drifts, normalize V1 and V3 contact (`7`/`16`) and channel (`8`/`17`) frames into canonical keys excluding `snr_x4` and `path_len`, and suppress duplicates within `dedup_window` using a bounded 512-entry TTL cache.
7. **Prometheus Observability (`internal/metrics`)**:
   - Expose `meshcore_outbound_echoes_total{kind="channel|dm"}`, `meshcore_send_acks_total{outcome="routed|orphaned"}`, `meshcore_channel_cache_hits_total`, and `meshcore_messages_deduplicated_total`.

---

## 2. Actionable Task Breakdown

### Phase 5.1: Wire-Fidelity Fixes & Specifications
- [x] **5.1.1 Protocol Reference Corrections**: Fix `RESP_CODE_SELF_INFO` (`5`) `node_name` offset (`58`), `RESP_CODE_CONTACT` (`3`) (`148` bytes), and `PUSH_CODE_NEW_ADVERT` (`0x8A`) (`148` bytes) in `docs/protocol-packets.md`.
- [x] **5.1.2 `mockradio` Wire Fidelity**: Update `defaultSelfInfo` and `setAdvertName` to offset `58`, return `RESP_CODE_OK` (`0`) for `CMD_SEND_CHANNEL_TXT_MSG` (`3`), and return 10-byte `RESP_CODE_SENT` (`6`) with deterministic non-zero `tag_or_ack` and `est_timeout_ms = 5000` for `CMD_SEND_TXT_MSG` (`2`).
- [x] **5.1.3 Architecture & Milestone Docs**: Author `docs/milestones/milestone-05.md` and update `docs/design.md`, `config.example.yaml`, and affected `internal/*/README.md` specs.

### Phase 5.2: Cross-Client Outbound Echo & Deferred Cursor Ack
- [x] **5.2.1 Config & Upstream `SelfName()`**: Add `echo_outbound` and `deferred_cursor_ack` to `ListenerConfig`, `dedup_window` to `StorageConfig`, and `SelfName()` to `upstream.Client`.
- [x] **5.2.2 Ring Buffer Filtering, Echo Storage & Monotonic Advance**: Add `OriginCursorGroup`, `AppendEcho`, `HasUnreadFiltered`, `SyncNextEntryFiltered`, and monotonic `AdvanceCursor` to `internal/buffer`.
- [x] **5.2.3 Session Echo Synthesis & Deferred Ack**: Implement UTF-8-safe echo synthesis for channel (`txt_type == 0`) and plain DM (`txt_type == 0`) sends, filtered `0x83` wakeups, and `pendingAckSeqID` commit on next valid frame.

### Phase 5.3: Late `0x82` ACK Routing, `CMD_GET_CHANNEL` Cache & Dedup
- [x] **5.3.1 Race-Free `ExecuteWithHook` & ACK Router**: Add `ExecuteWithHook` in `internal/upstream` and bounded TTL ACK routing (`0x82`) in `internal/proxy`.
- [x] **5.3.2 `CMD_GET_CHANNEL` Read Cache**: Extend upstream channel probing to cache `RESP_CODE_CHANNEL_INFO` (`18`), update on `CMD_SET_CHANNEL`, clear/re-probe on `CMD_FACTORY_RESET` and reconnect, and serve post-RBAC hits in `Session`.
- [x] **5.3.3 Harvester Message Deduplication**: Implement `WithDedupWindow` and bounded 512-entry TTL dedup in `internal/buffer/harvester.go` after `correlator.MatchMessage` and wire `cfg.Storage.ParsedDedupWindow()` in `cmd/meshcore-proxy/main.go`.

### Phase 5.4: Metrics & Verification Gate
- [x] **5.4.1 M5 Prometheus Metrics**: Add and instrument the four new counters in `internal/metrics` and add unit tests.
- [x] **5.4.2 Unit & E2E Integration Tests**: Add tests across `mockradio`, `upstream`, `buffer`, `metrics`, and `proxy` covering all 5 features and edge cases under `-race`.
- [x] **5.4.3 Full Verification Gate**: Run `just ci` (`go mod tidy -diff`, `just lint`, `just test-race`, `just build`, `just check`) and confirm exit code `0`.

---

## 3. Verification Gate

```bash
just ci
```

Exit code must be `0` across `go mod tidy -diff`, `golangci-lint`, `go test -race -v ./...`, binary builds, and `nix flake check`.
