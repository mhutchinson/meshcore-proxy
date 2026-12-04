# proxy

`internal/proxy` coordinates the multi-port TCP listener infrastructure, enforces role-based access control (RBAC) opcode filters, routes asynchronous push broadcasts, and manages downstream client lifecycle sessions. It serves as the primary ingress gateway between untrusted network clients and the upstream radio subsystems.

The package resolves client authorization and cross-talk friction by isolating distinct consumer types (such as read-only telemetry monitors, standard mobile chat apps, Home Assistant automation controllers, and local administrative tools) onto dedicated TCP ports with deterministic permission policies, eliminating unauthorized command execution before frames reach the radio hardware.

### Non-Goals
- **No Upstream Physical Radio Framing**: Encoding and decoding byte streams on the wire belongs to [`internal/framing/`](../framing/README.md), and physical socket connection handling belongs to [`internal/upstream/`](../upstream/README.md).
- **No Direct Disk Storage Operations**: Persisting message logs and managing cursors belongs to [`internal/buffer/`](../buffer/README.md).

---

## 1. Design

### 1.1 Multi-Port Listener Topology, Strict Config Validation & Privilege Tiers
The proxy binds distinct TCP listener ports, configuring each with an assigned RBAC role and cursor group:

| Role Name | Default Port | Target Client | Permitted Actions |
| :--- | :--- | :--- | :--- |
| `observer` | `5002` | Prometheus / Telegraf / Scrapers | Read-only telemetry, battery levels, stats, and contact queries (excludes `CMD_GET_CHANNEL` PSK secrets). Mutations denied. |
| `chat` | `5000` | Native Android / iOS apps, Web UI | Send text messages, channel chat, read channel info (`CMD_GET_CHANNEL`), contact sharing, adverts, and path discovery. |
| `operator` | `5001` | Home Assistant integration | Full chat capabilities plus contact management, clock sync, and channel configuration (`CMD_SET_CHANNEL`). |
| `admin` | `5003` | Local CLI (localhost only) | All opcodes. Dangerous actions (private key export, factory reset) guarded by config flags. |

**Strict Configuration Validation (`Config.Validate()`)**:
`LoadConfig` decodes YAML strictly via `yaml.NewDecoder` with `KnownFields(true)` (without falling back to a permissive line parser that silently ignores typos) and invokes `Validate()`:
- Rejects unsupported `upstream.type` values (only `"tcp"` is supported prior to Milestone 5 serial transport), empty `upstream.address`, or zero configured `listeners`.
- Rejects listeners with empty `name` or `bind`, duplicate listener `name` or `bind` addresses, or unknown `role` values outside `observer`, `chat`, `operator`, and `admin`.
- Rejects unknown `logging.level` or `logging.format` values.

### 1.2 Opcode Permission Evaluator & Immediate Rejection
When a `<` frame is parsed on an active client socket:
1. **RBAC Policy Check**: The proxy inspects `payload[0]`. `CMD_GET_CHANNEL` (`31`) requires at least `chat` role because `RESP_CODE_CHANNEL_INFO` (`18`) returns the raw 16-byte group channel secret (PSK). If the opcode is denied for the port's role, the proxy immediately synthesizes a response frame containing `[RESP_CODE_DISABLED (15)]` and writes it to the socket. The frame is dropped prior to reaching upstream queues.
2. **Local Virtualization Dispatch**:
   - `CMD_APP_START` (`1`): Serves cached `RESP_CODE_SELF_INFO` (`5`) from the upstream handshake cache. On cold boot before the cache is first populated, waits up to a bounded readiness timeout (or returns `RESP_CODE_ERR` `1` if the radio has never connected). Once populated, the cache persists across subsequent upstream radio reconnects, allowing client handshakes to succeed instantly. Immediately after returning `RESP_CODE_SELF_INFO`, if the client's assigned cursor contains unread messages, synthesizes and transmits `PUSH_CODE_MSG_WAITING` (`0x83`) to that client.
   - `CMD_DEVICE_QUERY` (`22`): Serves cached `RESP_CODE_DEVICE_INFO` (`13`) from the upstream handshake cache. On cold boot before the cache is first populated, waits up to a bounded readiness timeout (or returns `RESP_CODE_ERR` `1` if the radio has never connected). Once populated, persists across radio reconnects.
   - `CMD_SYNC_NEXT_MESSAGE` (`10`): Dispatches to [`internal/buffer/`](../buffer/README.md) to replay the next unread message from the client's cursor, or returns `RESP_CODE_NO_MORE_MESSAGES` (`10`) when caught up. When `replay_rx_log_on_sync` is enabled (default `true`) and `entry.SeqID <= session.connectedAtSeqID`, any correlated `PUSH_CODE_LOG_RX_DATA` (`0x88`) frame is written atomically under `writeMu` immediately before the message frame (`WriteFrames`), giving offline clients full repeater paths without duplicating `0x88` on already-connected live clients.
   - `CMD_GET_ADVERT_PATH` (`42`): Looks up the 7-byte or 32-byte contact public key in [`internal/pathspool/`](../pathspool/README.md) (`PathStore`) and returns synthesized `RESP_CODE_ADVERT_PATH` (`22`) immediately on cache hit, falling back upstream on cache miss and caching valid responses.
3. **Upstream Transaction Routing**: If the opcode is permitted and non-virtualized, the frame is submitted to the upstream transaction serializer in [`internal/upstream/`](../upstream/README.md).

### 1.3 Asynchronous Push Broadcast Fan-Out & Bounded Path Ingestion
The proxy maintains a thread-safe registry of all active downstream client connections:
- **General Broadcasts (`0x80..0xFF`, excluding `0x83`)**: Incoming radio push frames (adverts `0x80`, route updates `0x81`, RX logs `0x88`, telemetry `0x8B`, packet traces `0x89`) are fanned out via per-session bounded push queues (`pushCh`, capacity 64) drained by dedicated per-session writer loops with write deadlines (default 5 seconds), ensuring a stalled client is evicted and never blocks `pushLoop`, `Harvester`, or healthy sessions.
- **Bounded Path Spooling & Staging Hooks**: On `0x88`, the proxy updates `PathStore` for `PAYLOAD_TYPE_ADVERT` (`0x04`) and stages message RF frames in `RXCorrelator`. On `0x80`, `0x81`, and `0x8A`, the proxy schedules background `CMD_GET_ADVERT_PATH` (`42`) queries through a bounded concurrency semaphore (maximum 4 concurrent in-flight harvest queries; dropping excess triggers when saturated) so advert bursts never spawn unbounded goroutines or starve downstream commands.
- **Isolated Push Notifications (`0x83`)**: Raw `PUSH_CODE_MSG_WAITING` (`0x83`) frames from the radio are never broadcast. Instead, synthesized `0x83` notifications are delivered strictly to client sockets that have unread items in their cursor queue (following Harvester commits or client `CMD_APP_START`).

### 1.4 Downstream Client Lifecycle & Framing Buffers
- **Per-Socket Isolation**: Each client connection maintains a dedicated 512-byte framing scratch buffer, isolating frame boundaries across concurrent connections.
- **Deregistration & Stream Cancellation**: When a downstream socket closes, it is removed from the broadcast fan-out registry. If the client closed while an upstream streaming command was in progress, the upstream serializer is signaled to drain residual radio frames before releasing the channel lock.

---

## 2. Alternatives Considered

### 2.1 In-Band Authentication vs Multi-Port Architecture
- **Proposed**: Single TCP port requiring an initial authentication challenge before granting operator or admin privileges.
- **Rejection**: Breaks compatibility with native MeshCore mobile apps, which speak only the raw binary framing protocol without proxy authentication handshakes.
- **Chosen Design**: Multi-port listener topology where port assignment enforces privilege tiers transparently.

---

## 3. Verification Gate

```bash
go test -race ./internal/proxy/...
```
