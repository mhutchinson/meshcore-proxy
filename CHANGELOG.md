# Changelog

All notable changes to `meshcore-proxy` are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.2.0] - 2026-12-31

### Added
- **Cross-client outbound message echoes (`echo_outbound`)**: Added per-listener `echo_outbound` configuration (`"none"` default, `"channels"`, or `"all"`) to mirror outbound channel messages (`CMD_SEND_CHANNEL_TXT_MSG` `3`, synthesized as `RESP_CODE_CHANNEL_MSG_RECV_V3` `17` with `<selfName>: <text>`) and plain-text DMs (`CMD_SEND_TXT_MSG` `2` with `txt_type == 0`, synthesized as `RESP_CODE_CONTACT_MSG_RECV_V3` `16` with `[Sent] <text>`, UTF-8 truncated to `<= 172` bytes) to other cursor groups while suppressing self-echoes (`origin_cursor_group`) and avoiding phantom `0x83` wakeups.
- **Deferred cursor acknowledgment (`deferred_cursor_ack`)**: Added per-listener `deferred_cursor_ack` configuration (default `true`) using monotonic `AdvanceCursor` commits on the client's next valid `<` frame for at-least-once delivery across mid-sync disconnects; setting `deferred_cursor_ack: false` preserves immediate advance-on-write.
- **Unicast `0x82` delivery ACK routing**: Added `ExecuteWithHook` in `internal/upstream` and a bounded 512-entry TTL table (`max(3*est_timeout_ms, 2m)`) in `internal/proxy` to route `PUSH_CODE_SEND_CONFIRMED` (`0x82`) frames by `ack_crc` strictly to the originating live `CMD_SEND_TXT_MSG` (`2`) session, dropping orphaned confirmations instead of broadcasting them to `observer` or unrelated sessions.
- **`CMD_GET_CHANNEL` (`31`) read caching**: Cached `RESP_CODE_CHANNEL_INFO` (`18`) payloads during upstream handshake probing and reconnects, serving post-RBAC hits from memory (`chat`, `operator`, and `admin`; `observer` continues to receive `RESP_CODE_DISABLED` `15`), updating on `CMD_SET_CHANNEL` (`32`), and clearing/re-probing on `CMD_FACTORY_RESET` (`51`).
- **Opt-in Harvester deduplication (`storage.dedup_window`)**: Added `storage.dedup_window` configuration (default `"0s"`, disabled; negative durations rejected) using a bounded 512-entry TTL cache in `Harvester` after `0x88` RX correlation, normalizing V1 and V3 contact (`7`/`16`) and channel (`8`/`17`) frames while excluding `snr_x4` and `path_len`.
- **Milestone 5 Prometheus counters**: Exposed `meshcore_outbound_echoes_total{kind="channel|dm"}`, `meshcore_send_acks_total{outcome="routed|orphaned"}`, `meshcore_channel_cache_hits_total`, and `meshcore_messages_deduplicated_total` in `/metrics`.
- **Live physical ESP32 soak verification (`v0.2.0-rc1`)**: Verified over a 37h+ continuous soak with concurrent `meshcore-ha` and mobile clients (`0` restarts, `0` storage errors, `12` upstream Wi-Fi reconnects recovered in ~2.5s, `912` cached advert paths, `200` channel cache hits, ~10.6 MiB RAM).

### Fixed
- **`RESP_CODE_SELF_INFO` (`5`) offset 58 and contact frame lengths**: Corrected `node_name` layout in `docs/protocol-packets.md` and `internal/mockradio` so `node_name` starts at byte offset `58` (not `57`) without NUL termination, and updated `RESP_CODE_CONTACT` (`3`) and `PUSH_CODE_NEW_ADVERT` (`0x8A`) frame lengths from `147` to `148` bytes.
- **`mockradio` outbound send replies**: Updated `internal/mockradio` so `CMD_SEND_CHANNEL_TXT_MSG` (`3`) returns `RESP_CODE_OK` (`0`) and `CMD_SEND_TXT_MSG` (`2`) returns a 10-byte `RESP_CODE_SENT` (`6`) payload with a deterministic non-zero `tag_or_ack` and `est_timeout_ms = 5000`.

## [0.1.0] - 2026-12-04

### Added
- **Core wire framing and stateful mock radio (Milestone 1)**: Length-prefixed MeshCore binary frame codec (`<` and `>`), FIFO upstream transaction serializer with protocol V3 handshake caching (`CMD_DEVICE_QUERY` `22`, `CMD_APP_START` `1`), stream lock with drain-on-disconnect (`CMD_GET_CONTACTS` `4`), `fsync`-backed disk ring buffer (`messages.jsonl`) with atomic compaction and per-`cursor_group` persistent cursors (`cursors.json`), multi-port RBAC (`observer`, `chat`, `operator`, `admin`), and `internal/mockradio` + `cmd/mock-radio`.
- **Always-on path spooling and offline RX correlation (Milestone 2)**: Over-the-air `PUSH_CODE_LOG_RX_DATA` (`0x88`) LoRa RF decoder, persistent `paths.json` advert path cache virtualizing `CMD_GET_ADVERT_PATH` (`42`), 32-entry FIFO `RXCorrelator` replaying correlated `0x88` frames before offline messages on `CMD_SYNC_NEXT_MESSAGE` (`10`), handshake cache refresh on radio mutations, and `0x8B` self-telemetry routing.
- **Observability and packaging (Milestone 3)**: Zero-dependency Prometheus `/metrics` endpoint, `/healthz` and `/readyz` HTTP probes, `--healthcheck` and `--version` CLI flags, lowercase `log/slog` JSON/text logging, Grafana dashboard (`deploy/grafana/meshcore-proxy-dashboard.json`), multi-stage non-root Alpine Docker + Compose packaging, Nix flake, and GoReleaser/GitHub Actions release workflows.
- **Production reliability and security hardening (Milestone 4)**: Interleaved push filtering during upstream handshake, single-frame drain-on-cancel in `executeLocked`, strict fail-fast YAML config validation (`KnownFields`), WAL corruption recovery, high-water compaction, ahead-cursor clamping, 60s Harvester safety sweep, debounced `PathStore` persistence with bounded advert harvest concurrency, `CMD_GET_CHANNEL` (`31`) secret isolation from `observer` ports, and 39h+ physical ESP32 hardware soak verification.
