# Milestone 4: Production Reliability, Storage Durability & Security Hardening

**Status**: ✅ **Complete**  
**Target Completion**: 2026-W47  
**Base Commit**: `6f32549`  
**Epic**: Harden `meshcore-proxy` for unattended production reliance against physical ESP32 companion radios by eliminating handshake cache poisoning from interleaved RF push frames, preventing single-client context cancellations from tearing down the shared upstream link, enforcing strict fail-fast YAML configuration validation, guaranteeing disk durability and corruption recovery for harvested messages, debouncing path store I/O, isolating channel PSK secrets from read-only observer ports, and validating against physical hardware.

---

## 1. Objectives & Success Criteria

1. **Handshake Push Filtering, Opcode Validation & Drain-on-Cancel (`internal/upstream`)**:
   - During upstream initialization and post-mutation handshake refreshes (`CMD_DEVICE_QUERY` `22` and `CMD_APP_START` `1`), loop past any interleaved asynchronous push frames (`frame[0] >= 0x80`), enqueuing them onto `pushCh` so `0x83` (`PUSH_CODE_MSG_WAITING`) and `0x88` (`PUSH_CODE_LOG_RX_DATA`) are never lost or cached as device/self info.
   - Validate that `CMD_DEVICE_QUERY` receives `RESP_CODE_DEVICE_INFO` (`13`) and `CMD_APP_START` receives `RESP_CODE_SELF_INFO` (`5`), returning an error and reconnecting if an unexpected synchronous opcode arrives.
   - In `executeLocked`, if the caller's `ctx.Done()` fires after the command frame has been written to the radio socket, hold `txMu` and drain the in-flight response frame up to `commandTimeout` (matching `ExecuteStream` drain-on-disconnect semantics) instead of calling `forceDisconnect(conn)`.
2. **Strict Fail-Fast Configuration Validation (`internal/proxy`)**:
   - Decode YAML strictly with `yaml.NewDecoder` and `KnownFields(true)` so unknown or misspelled keys fail immediately; remove the permissive `parseSimpleYAML` fallback.
   - Implement `Config.Validate()` and invoke it from `LoadConfig` to reject: unsupported `upstream.type` values (only `"tcp"` is supported prior to Milestone 5), empty `upstream.address`, empty `listeners`, listeners with empty `name` or `bind`, duplicate listener `name` or `bind` addresses, unknown listener `role` values outside `{observer, chat, operator, admin}`, and invalid `logging.level` or `logging.format` values.
3. **WAL Durability, Mid-File Corruption Recovery, Amortized Compaction & Cursor Clamping (`internal/buffer`)**:
   - Call `b.logFile.Sync()` after writing each entry in `appendDiskLocked` so harvested frames survive host power loss.
   - Always retain harvested entries in memory even if disk append/sync fails, and surface any disk persistence error via `slog.Error`, a `Harvester` `WithOnStorageError` callback, and a Prometheus counter (`meshcore_storage_errors_total`) rather than silently discarding it.
   - In `NewRingBuffer`, continue scanning across malformed/corrupted lines in `messages.jsonl` (setting `corruptTail = true` to trigger compaction) rather than halting recovery at the first bad line and losing all subsequent valid messages.
   - Amortize on-disk compaction (`compactLocked`) using a high-water threshold (`capacity + max(capacity/10, 1)`) while keeping the in-memory `entries` slice strictly capped at `capacity`.
   - Clamp cursors that are ahead of `lastSeqID` (`cursor > lastSeqID`, e.g. if `messages.jsonl` was wiped while `cursors.json` survived) down to `lastSeqID` at startup and persist the correction.
4. **Harvester Safety Sweep & Unknown Opcode Bailout (`internal/buffer`)**:
   - Add a periodic safety sweep ticker (default 60 seconds, configurable via `WithSweepInterval(d time.Duration)`) to `Harvester` so queued messages on the radio are harvested even if an initial `0x83` push was missed or a prior harvest cycle encountered a transient error.
   - In `Harvester.drainLoop()`, if `CMD_SYNC_NEXT_MESSAGE` returns a non-storeable opcode other than `RESP_CODE_NO_MORE_MESSAGES` (`10`) or `RESP_CODE_ERR` (`1`), log a warning and break out of the drain loop to prevent an infinite spin.
5. **Debounced PathStore Persistence & Bounded Advert Harvest Concurrency (`internal/pathspool`, `internal/proxy`)**:
   - Decouple `PathStore.Upsert` from synchronous full-file `paths.json` rewrites and `fsync` on the hot `pushLoop` thread by using a debounced background flush worker (default 500ms coalescing interval) plus explicit `Flush()` / `Close()` on server shutdown.
   - Bound `Server.spawnAdvertPathHarvest` with a non-blocking 4-slot concurrency semaphore (`advertSem chan struct{}`) so RF advert storms never spawn unbounded goroutines or flood the upstream command queue.
6. **RBAC Channel Secret Isolation & Operational Defaults (`internal/proxy`, `Dockerfile`, `docker-compose.yml`, `README.md`)**:
   - Move `CMD_GET_CHANNEL` (`31`) from `isObserverPermitted` to `isChatPermitted` so unauthenticated read-only `observer` ports cannot extract 16-byte group channel PSK secrets (`RESP_CODE_CHANNEL_INFO` `18`).
   - Update `config.example.yaml`, `docker-compose.yml`, and `README.md` so container port forwarding, non-root `./data` volume ownership (`10001:10001`), cursor-group sharing semantics, and LAN trust boundaries are unambiguous and work out of the box.
7. **Deterministic Verification Gate & Physical Radio Soak Checklist**:
   - All unit and E2E tests pass `just test`, `just test-race`, `just build`, and `just check` with exit code 0.
   - Document an executable physical ESP32 hardware soak verification checklist in `README.md` / `docs/milestones/milestone-04.md`.

---

## 2. Actionable Task Breakdown

### Phase 4.1: Specifications & Roadmap Alignment
- [x] **4.1.1 Type A & Type B Spec Updates**: Update `docs/design.md`, `internal/upstream/README.md`, `internal/buffer/README.md`, `internal/proxy/README.md`, `internal/pathspool/README.md`, and `AGENTS.md` to reflect Milestone 4 hardening contracts.
- [x] **4.1.2 Milestone 4 Specification**: Author `docs/milestones/milestone-04.md` and update living project memory.

### Phase 4.2: Upstream Handshake Hardening & Drain-on-Cancel (`internal/upstream`)
- [x] **4.2.1 Handshake Push Skipping & Opcode Verification**: Add a helper `readHandshakeFrame(conn net.Conn, expectedOpcode byte) ([]byte, error)` used by `runSession` and `refreshHandshakeLocked` that routes any received push frames (`frame[0] >= 0x80`) to `pushCh` and verifies `frame[0] == expectedOpcode` (`RESP_CODE_DEVICE_INFO` `13` and `RESP_CODE_SELF_INFO` `5`).
- [x] **4.2.2 Single-Frame Drain-on-Cancel**: In `executeLocked`, if `ctx.Done()` fires after `WriteClientFrame` succeeds, wait for `frameCh` up to `timer.C` (or `c.ctx.Done()`) before releasing `txMu`, calling `forceDisconnect(conn)` only if the radio actually times out or the upstream client is closing.
- [x] **4.2.3 Upstream Unit Tests**: Add unit tests in `internal/upstream/upstream_test.go` covering interleaved `0x88`/`0x83` push frames during handshake, invalid handshake response opcodes, and caller `ctx` cancellation mid-command verifying the upstream TCP connection remains unbroken for subsequent commands.

### Phase 4.3: Strict Configuration Validation & RBAC Hardening (`internal/proxy`)
- [x] **4.3.1 Strict YAML Decoding & `Config.Validate()`**: Replace `yaml.Unmarshal` + `parseSimpleYAML` in `internal/proxy/config.go` with `yaml.NewDecoder` (`KnownFields(true)`), remove dead `parseSimpleYAML` helpers, and enforce `Config.Validate()` on `upstream.type` (`"tcp"` only), `upstream.address`, non-empty `listeners`, unique listener `name` and `bind`, valid `role` (`observer`, `chat`, `operator`, `admin`), and valid `logging.level` / `logging.format`.
- [x] **4.3.2 RBAC Channel Secret Isolation**: Move `framing.CMD_GET_CHANNEL` (`31`) from `isObserverPermitted` to `isChatPermitted` in `internal/proxy/rbac.go`.
- [x] **4.3.3 Config & RBAC Unit Tests**: Add table-driven tests in `internal/proxy/proxy_test.go` verifying rejection of unknown YAML fields, `upstream.type: serial`, duplicate listener names/binds, unknown roles, zero listeners, and `CMD_GET_CHANNEL` rejection on `observer` ports (`RESP_CODE_DISABLED` `15`) while succeeding on `chat`, `operator`, and `admin` ports.

### Phase 4.4: WAL Durability, High-Water Compaction, Cursor Clamping & Harvester Sweep (`internal/buffer`, `internal/metrics`)
- [x] **4.4.1 Append `fsync`, Mid-File Recovery & High-Water Compaction**: Call `b.logFile.Sync()` in `appendDiskLocked`; continue scanning past malformed JSONL lines in `NewRingBuffer` (marking `corruptTail = true`); and trigger `compactLocked()` during `AppendWithRXLogSeq` only when `uncompactedAppends >= max(b.capacity/10, 1)` (while slicing `b.entries` to `b.capacity` on every append).
- [x] **4.4.2 Ahead-Cursor Clamping**: Clamp persisted cursors where `cursor > b.lastSeqID` down to `b.lastSeqID` during `NewRingBuffer` initialization (persisting the clamped value to `cursors.json`).
- [x] **4.4.3 Harvester Safety Sweep, Error Surfacing & Opcode Guard**: Add `WithSweepInterval(d time.Duration)` (default `60 * time.Second`) to `Harvester`, log disk append errors with `slog.Error` (and record `IncStorageErrors()` on `metrics.Registry` if configured), and break out of `drainLoop` with `slog.Warn` if `CMD_SYNC_NEXT_MESSAGE` returns any unexpected non-storeable opcode.
- [x] **4.4.4 Buffer & Harvester Unit Tests**: Add unit tests in `internal/buffer/buffer_test.go` covering mid-file corruption recovery, ahead-cursor clamping after WAL reset, high-water compaction frequency, periodic harvester sweep recovery, and unexpected opcode bailout.

### Phase 4.5: Debounced PathStore Persistence, Bounded Advert Harvest & Operational Packaging (`internal/pathspool`, `internal/proxy`, Docker/Docs)
- [x] **4.5.1 Debounced `PathStore` Disk Writer & `Close()`**: Add asynchronous dirty coalescing (default 500ms debounce timer, configurable via `WithFlushInterval`) plus `Flush()` and `Close()` to `pathspool.PathStore`, and ensure `Server.Close()` flushes/closes `pathStore`.
- [x] **4.5.2 Bounded Advert Path Harvest Semaphore**: Add a 4-slot `advertSem chan struct{}` to `proxy.Server` so `spawnAdvertPathHarvest` drops excess background harvest triggers when 4 queries are already in flight.
- [x] **4.5.3 Docker, Example Config & README Hardening**: Update `config.example.yaml`, `docker-compose.yml`, and `README.md` to document non-root `10001:10001` `./data` permissions, container bind addresses, cursor group sharing rules, LAN security boundaries, and the physical ESP32 soak verification checklist.

### Phase 4.6: Verification Gate
- [x] **4.6.1 Full Verification Suite**: Run `just test`, `just test-race`, `just build`, and `just check` and confirm exit code 0 with zero race warnings.

---

## 3. Physical ESP32 Hardware Soak Verification Checklist

Verified over a 39h+ continuous soak against a physical ESP32 MeshCore companion radio (`companion_radio_wifi` v1.18.0+) with concurrent `meshcore-ha` (`v3.0.5`) and mobile client connections:

1. [x] **Cold Boot & Handshake Under RF Load**: Started `meshcore-proxy` connected to the physical ESP32 under live mesh RF traffic; confirmed `GET /readyz` returned `200 OK` and connecting clients received valid `RESP_CODE_DEVICE_INFO` (`13`) and `RESP_CODE_SELF_INFO` (`5`).
2. [x] **Concurrent Phone + Home Assistant Coexistence**: Connected `meshcore-ha` (`v3.0.5`) to port `5001` (`operator`, cursor `ha`) and the MeshCore mobile app to port `5000` (`chat`, cursor `phone`). Harvested `800` messages with `0` storage errors and `250` cached advert paths in `paths.json`. Verified a 354-message offline phone catch-up replay completed cleanly in ~30 seconds without interfering with Home Assistant.
3. [x] **Mid-Stream Client Kill & Uninterrupted HA Session**: Maintained a 34-hour uninterrupted Home Assistant session surviving nightly ESP32 Wi-Fi reconnects while mobile clients connected, synced, and disconnected concurrently, with flat memory usage (~5.7 MiB RAM).
4. [x] **Radio Power-Cycle & Reconnect Recovery**: Survived upstream ESP32 Wi-Fi drops and reconnects; `/readyz` transitioned to `503` during dropout and recovered to `200 OK` upon reconnect, automatically harvesting messages queued during the dropout.

---

## 4. Verification Gate

```bash
just test
just test-race
just build
just check
```

Exit code must be `0` across all four checks with zero data races or warnings.

---

## 5. Retrospective & Deliverables
* **Shipped Commit**: see git log (`feat(reliability): milestone 4 production hardening`)
* **Completed Date**: 2026-11-21
* **Key Wins & Deviations**: All code-level objectives and the 39h+ physical ESP32 hardware soak passed cleanly (`just test`, `just test-race`, `just build`, and `just check` exit 0). Soak telemetry confirmed `800` harvested messages with `0` storage errors, `250` cached advert paths, a 34-hour uninterrupted `meshcore-ha` (`v3.0.5`) session surviving nightly ESP32 Wi-Fi reconnects, a 354-message offline phone replay in ~30s, and flat ~5.7 MiB RAM usage. Deviations from the original plan: `Config.Validate()` runs from `LoadConfig` only (not `NewServer`, so programmatic test configs with ephemeral ports remain valid; duplicate-bind detection ignores port `0`); ahead-cursor clamping runs at startup only; `PathStore` gained `SetFlushInterval` (`<= 0` means synchronous writes).
