# metrics

`internal/metrics` provides zero-dependency Prometheus metrics exposition (`/metrics`), Kubernetes/Docker liveness and readiness endpoints (`/healthz`, `/readyz`), a CLI healthcheck probe helper, and structured JSON/text `log/slog` configuration aligned with Grafana Alloy and Loki ingestion.

By implementing Prometheus text exposition format (`v0.0.4`) and JSON health responses strictly with the Go standard library (`net/http`, `sync/atomic`, `sync`, `log/slog`), `meshcore-proxy` retains zero external observability dependencies and keeps Nix `vendorHash = null` hermetic builds intact.

### Non-Goals
- **No Upstream Radio Transport or Protocol Parsing**: Wire framing belongs to [`internal/framing/`](../framing/README.md), upstream radio management belongs to [`internal/upstream/`](../upstream/README.md), and LoRa RF packet decoding belongs to [`internal/pathspool/`](../pathspool/README.md).
- **No Unbounded Label Cardinality**: Metrics never use raw message payloads, public keys, or remote IP addresses as Prometheus labels.

---

## 1. Design

### 1.1 Zero-Dependency Prometheus Registry (`GET /metrics`)
`Registry` maintains thread-safe counters (`sync/atomic` and `sync.RWMutex`), histograms, and deterministic snapshot rendering in Prometheus text exposition format (`Content-Type: text/plain; version=0.0.4; charset=utf-8`):
- **Upstream Transport & Transactions**:
  - `meshcore_upstream_connected` (gauge): `1` when connected to the physical radio, `0` otherwise.
  - `meshcore_upstream_reconnects_total` (counter): total upstream reconnection attempts following an initial dial failure or dropped session.
  - `meshcore_storage_errors_total` (counter): failed disk persistence of harvested messages (the message stays readable from memory until restart); alert on any increase.
  - `meshcore_upstream_commands_total{opcode,status}` (counter): synchronous and streaming upstream commands indexed by decimal opcode and outcome (`ok`, `err`, `timeout`).
  - `meshcore_upstream_command_duration_seconds` (histogram): latency distribution across `_bucket`, `_sum`, and `_count`.
- **Downstream Sessions & RBAC**:
  - `meshcore_downstream_active_sessions{listener,role}` (gauge): active downstream TCP connections per configured listener.
  - `meshcore_downstream_commands_total{listener,role,action}` (counter): downstream commands classified by RBAC evaluation (`permit`, `virtualize`, `deny`).
  - `meshcore_downstream_disconnects_total{listener,reason}` (counter): downstream client disconnections by listener and root-cause reason (`eof`, `read_error`, `write_timeout`, `write_error`, `push_queue_overflow`, `shutdown`).
- **Push Frames & Over-the-Air LoRa RF Telemetry**:
  - `meshcore_push_frames_total{opcode}` (counter): asynchronous push frames received from upstream (`0x80`, `0x83`, `0x88`, etc.).
  - `meshcore_rf_packets_total{route_type,payload_type}` (counter): decoded `PUSH_CODE_LOG_RX_DATA` (`0x88`) packets categorized by route type (`flood`, `direct`, `transport_flood`, `transport_direct`) and payload type (`advert`, `txt_msg`, `grp_txt`, etc.).
  - `meshcore_rf_channel_packets_total{status}` (counter): decoded `0x88` `GRP_TXT` (`0x05`) and `GRP_DATA` (`0x06`) packets classified against the active known channel hash set (`known` vs `unknown`), using fixed `[256]bool` bitsets with zero channel PSK secret retention.
  - `meshcore_rf_distinct_channel_hashes{status}` (gauge): count of distinct 1-byte channel hashes observed over the air since startup partitioned by `known` vs `unknown` status (subject to 256-bucket birthday collisions; live-reclassified if `CMD_SET_CHANNEL` adds or clears a slot).
- **Ring Buffer, Cursors & Path Store**:
  - `meshcore_ring_buffer_head_seq_id` (gauge): latest sequence ID assigned in the virtual message ring buffer.
  - `meshcore_ring_buffer_oldest_seq_id` (gauge): oldest retained sequence ID in the sliding window.
  - `meshcore_ring_buffer_size` (gauge): current number of messages retained in memory and disk.
  - `meshcore_harvested_messages_total{type}` (counter): offline messages harvested from the upstream radio queue, classified as `direct` (`RESP_CODE_CONTACT_MSG_RECV` `7` / `RESP_CODE_CONTACT_MSG_RECV_V3` `16`) or `channel` (`RESP_CODE_CHANNEL_MSG_RECV` `8` / `RESP_CODE_CHANNEL_MSG_RECV_V3` `17` / `RESP_CODE_CHANNEL_DATA_RECV` `27`).
  - `meshcore_cursor_seq_id{cursor_group}` (gauge): current persisted sequence ID bookmark per cursor group.
  - `meshcore_cursor_unread_messages{cursor_group}` (gauge): unread message lag per cursor group.
  - `meshcore_path_store_contacts` (gauge): number of contact advert paths cached in `paths.json`.
  - `meshcore_advert_path_queries_total{result}` (counter): `CMD_GET_ADVERT_PATH` (`42`) cache lookups (`hit` vs `miss`).
  - `meshcore_outbound_echoes_total{kind}` (counter): synthesized outbound message echoes committed to the ring buffer (`channel` vs `dm`).
  - `meshcore_send_acks_total{outcome}` (counter): `PUSH_CODE_SEND_CONFIRMED` (`0x82`) delivery ACKs processed by routing outcome (`routed` vs `orphaned`).
  - `meshcore_channel_cache_hits_total` (counter): `CMD_GET_CHANNEL` (`31`) requests served from the upstream channel cache.
  - `meshcore_messages_deduplicated_total` (counter): duplicate received messages suppressed by the Harvester `dedup_window`.

### 1.2 Health & Readiness Probes (`GET /healthz`, `GET /readyz`)
- **`GET /healthz` (Liveness)**: Always returns `200 OK` with JSON `{"status":"ok","upstream_connected":<bool>,"ring_buffer_head":<uint64>,"cached_paths":<int>}` once the proxy listeners and HTTP server are bound. Used by Docker `HEALTHCHECK` via `meshcore-proxy --healthcheck <url>`.
- **`GET /readyz` (Readiness)**: Returns `200 OK` (`"status":"ready"`) when `upstream.Connected() == true` and `503 Service Unavailable` (`"status":"not_ready"`) when the upstream radio link is disconnected.

### 1.3 Loki-Compatible Structured Logging (`log/slog`)
`NewLogger(level, format, w)` configures `slog.NewJSONHandler` (default) or `slog.NewTextHandler` with normalized lowercase level strings (`debug`, `info`, `warn`, `error`) via `ReplaceAttr`. Lowercase severity ensures Grafana Alloy's `docker_process` pipeline extracts `level` cleanly without false error-level alerts.

---

## 2. Alternatives Considered

### 2.1 Official `prometheus/client_golang` vs Standard Library Exposition
- **Proposed**: Import `github.com/prometheus/client_golang/prometheus`.
- **Rejection**: Pulls a large transitive dependency tree (`protobuf`, `golang.org/x/sys`, `cespare/xxhash`), inflating binary size and requiring repeated Nix `vendorHash` updates. All required MeshCore metrics are fixed-cardinality counters, gauges, and a single histogram that are trivially expressed with Go stdlib primitives in under 300 lines.
- **Chosen Design**: Zero-dependency standard library exposition server and atomic/mutex registry.

---

## 3. Verification Gate

Run `go test -race ./internal/metrics/...` and verify exit code `0` with zero race warnings.
