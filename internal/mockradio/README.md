# mockradio

`internal/mockradio` provides a stateful virtual MeshCore companion radio and deterministic test double that faithfully emulates the binary wire protocol and hardware-level firmware quirks of an ESP32 companion node (`companion_radio_wifi`). It serves as the primary test harness for [`internal/upstream`](../upstream/README.md), [`internal/buffer`](../buffer/README.md), and [`internal/proxy`](../proxy/README.md), while also backing the standalone `mock-radio` simulator CLI (`cmd/mock-radio`) for interactive multi-client testing.

By modeling physical microcontroller behaviors in software: single-socket connection eviction (`client.stop()` in `SerialWifiInterface.cpp`), volatile 256-entry SRAM queue exhaustion, contact stream interruption hazards (`_iter_started` reset bug in `MyMesh.cpp`), and protocol version pinning: this package enables hermetic verification of upstream reconnection loops, transaction locks, and virtual cursor queues without requiring physical radio hardware.

### Non-Goals
- **No Physical Radio Hardware or Serial TTY Management**: Operates as a synthetic TCP server; physical USB UART and BLE interactions are out of scope.
- **No Real LoRa RF Simulation or Routing Topology**: Emulates companion wire protocol framing and locally staged queues rather than simulating RF physics, packet collision, or multi-hop routing topologies.
- **No Production Proxy Logic**: Contains no virtual cursor tracking or RBAC filtering; its purpose is strictly that of an emulated radio target.

---

## 1. Design

### 1.1 Single-Socket TCP Listener, Thread Safety & Connection Eviction
Physical MeshCore Wi-Fi firmware (`SerialWifiInterface.cpp`) accepts only one active client TCP socket at a time. When a secondary client connects to port 5000, the ESP32 invokes `client.stop()` on the incumbent connection, terminating its session abruptly.

`internal/mockradio` models this behavior with strict concurrency control:
1. **Exclusive Socket Bound**: The mock radio accepts an incoming TCP connection. If a second TCP connection arrives while a client is connected, the mock radio invokes `client.stop()` on the active connection, closes the socket, and accepts the newcomer.
2. **Session Context Cancellation**: Each accepted client connection is bound to a per-session `context.Context` (with `cancel` func). When a newcomer triggers `client.stop()` or when `DisconnectActiveClient()` is invoked, this context is canceled immediately. This terminates the connection's reader loop and any active background streaming worker goroutines, preventing goroutine leaks.
3. **Thread-Safe Outbound Socket Writes**: All writes to the active client socket are protected by a per-connection write mutex (`writeMu sync.Mutex`) or routed through a dedicated outbound writer channel. This ensures that concurrent socket writes from the contact streaming worker, command replies, and programmatic fault injection calls (`EmitPush`, `QueueIncomingMessage`) never race under `go test -race`.
4. **Eviction Telemetry**: Each socket kick increments an internal connection drop counter (`EvictedConnections`). Test suites inspect this counter to assert that `meshcore-proxy` maintains exactly one upstream transport link and never opens competing sockets against the radio.

### 1.2 Destructive SRAM Offline Message Queue
The physical radio stages incoming mesh messages in a fixed 256-entry volatile SRAM FIFO buffer (`OFFLINE_QUEUE_SIZE = 256`).

`internal/mockradio` emulates this destructive storage model:
1. **SRAM Queue Capacity**: Holds up to 256 staged message payloads. If injected messages exceed 256 entries without being drained, the oldest message is overwritten or rejected, matching ESP32 ring buffer bounds.
2. **Destructive Consumption (`CMD_SYNC_NEXT_MESSAGE` `10`)**: When a client sends opcode 10, the mock radio removes the head message from the FIFO queue and returns it:
   - For negotiated protocol version 3: emits `RESP_CODE_CONTACT_MSG_RECV_V3` (`16`) or `RESP_CODE_CHANNEL_MSG_RECV_V3` (`17`).
   - For legacy protocol versions (< 3): emits `RESP_CODE_CONTACT_MSG_RECV` (`7`) or `RESP_CODE_CHANNEL_MSG_RECV` (`8`).
   - When the queue is empty: emits `RESP_CODE_NO_MORE_MESSAGES` (`10`).
3. **Volatile SRAM Lifetime**: Staged messages exist only in memory. When the mock radio restarts or receives a simulated power-cycle, the queue is cleared, matching physical radio SRAM loss.

### 1.3 Stateful Contact Streaming & Stream Interruption Hazard
The companion radio firmware implements contact sharing as a multi-frame stream with internal iterator state (`MyMesh.cpp`).

`internal/mockradio` models both the expected stream sequence and its real-world race condition using decoupled, cancellable goroutines:
1. **Decoupled Reader & Cancellable Contact Streaming Worker**:
   Each connection runs a continuous, non-blocking reader loop that parses incoming client frames. When `CMD_GET_CONTACTS` (`4`) arrives, the reader sets an internal flag `_iter_started = true` and launches a background streaming worker goroutine governed by a per-stream cancellable `context.Context`. The reader immediately resumes reading the socket for subsequent client commands without blocking on stream delivery.
2. **Contact Stream Sequencing (`CMD_GET_CONTACTS` `4`)**:
   The background streaming worker emits `RESP_CODE_CONTACTS_START` (`2`), followed by `N` sequential `RESP_CODE_CONTACT` (`3`) frames (one for each configured contact), and terminates with `RESP_CODE_END_OF_CONTACTS` (`4`). All frames are written via `writeMu`.
3. **Configurable Pacing**:
   Supports an optional per-contact emission delay (`ContactStreamDelay`). This allows tests to simulate slow radios and verify that the proxy holds the upstream transaction lock across the entire streaming window.
4. **Stream Abort Hazard (`_iter_started` Reset Bug)**:
   In physical firmware, executing `CMD_APP_START` (`1`) resets the radio iterator (`_iter_started = false`). In `internal/mockradio`, if `CMD_APP_START` (`1`) arrives on the non-blocking reader loop while `_iter_started == true`, the reader immediately cancels the active streaming worker's context, sets `_iter_started = false`, atomically increments an `AbortedStreams` counter, and returns `RESP_CODE_SELF_INFO` (`5`). Test suites assert `mockradio.AbortedStreams == 0` to verify that `meshcore-proxy` handshake virtualization prevents stream corruption.

### 1.4 Handshake Protocol Negotiation & Device Identity
1. **Protocol Version Pinning (`CMD_DEVICE_QUERY` `22`)**: The mock radio accepts client-requested protocol version (such as version 3), records the active negotiated version, and returns `RESP_CODE_DEVICE_INFO` (`13`) with emulated firmware revision, board type, and protocol capability flags.
2. **Application Start (`CMD_APP_START` `1`)**: Returns a firmware-faithful `>= 58`-byte `RESP_CODE_SELF_INFO` (`5`) payload containing radio parameters, 32-byte public key, and `node_name` starting at byte offset `58` (running to frame end without NUL termination).

### 1.5 Mutative & Administrative Opcode State Machine
The mock radio provides deterministic handlers for all standard MeshCore commands:
* **Outbound Text Messages (`CMD_SEND_TXT_MSG` `2` & `CMD_SEND_CHANNEL_TXT_MSG` `3`)**: Captures outbound message payloads into an inspection slice for test assertions. `CMD_SEND_TXT_MSG` (`2`) returns a 10-byte `[RESP_CODE_SENT (6), is_flood(0), tag_or_ack(u32 LE), est_timeout_ms(u32 LE)]` with a deterministic non-zero `tag_or_ack` and `est_timeout_ms = 5000`; `CMD_SEND_CHANNEL_TXT_MSG` (`3`) returns `[RESP_CODE_OK (0)]`, matching physical firmware.
* **Time & Contact Updates (`CMD_SET_DEVICE_TIME` `6` & `CMD_ADD_UPDATE_CONTACT` `9`)**: Updates mock radio internal state and returns `RESP_CODE_OK` (`0`).
* **Channel Configuration (`CMD_SET_CHANNEL` `32`)**: Stores channel settings and returns `RESP_CODE_OK` (`0`).
* **Guarded Administrative Opcodes (`CMD_EXPORT_PRIVATE_KEY` `23` & `CMD_FACTORY_RESET` `51`)**: Simulates export of radio private key or memory clearing, returning `RESP_CODE_OK` (`0`).
* **Advert Path Table & Identity Mutations (`CMD_GET_ADVERT_PATH` `42`, `CMD_SET_ADVERT_NAME` `8`, `CMD_SEND_TELEMETRY_REQ` `39`)**: Maintains a volatile 16-entry MRU `advert_paths` ring (evicting oldest entries and clearable via `ClearAdvertPaths` to simulate reboot), updates `selfInfo[58:]` on `CMD_SET_ADVERT_NAME`, and emulates the 4-byte self-telemetry `0x8B` response quirk.
* **General Synchronous Queries**: Responds with valid `RESP_CODE_OK` (`0`) or specific response frames matching protocol definitions.

### 1.6 Scriptable RF Event & Fault Injection Interface
To support deterministic end-to-end testing, `internal/mockradio` exposes a thread-safe programmatic injection API protected by `writeMu`:

| Injection Method | Operational Behavior | Verification Purpose |
| :--- | :--- | :--- |
| `QueueIncomingMessage(payload []byte, pushNotify bool)` / `QueueMessage(isChannel bool, body []byte, pushNotify bool)` | Stages a direct or channel message into volatile SRAM; optionally emits `PUSH_CODE_MSG_WAITING` (`0x83`) on the active socket via `writeMu`. Callers can either supply a complete framed response payload (prefixed with `RESP_CODE_CONTACT_MSG_RECV_V3` `16` or `RESP_CODE_CHANNEL_MSG_RECV_V3` `17`), or pass `isChannel` and raw body bytes which the mock radio automatically prefixes with `16`/`17` for V3 or `7`/`8` for legacy V1/V2. | Tests Autonomous Harvester drain loop and virtual ring buffer ingestion. |
| `QueueIncomingMessageWithPath(isChannel, snr, rssi, pathLen, path, body, pushNotify)` | Emits a `PUSH_CODE_LOG_RX_DATA` (`0x88`) frame carrying full RF header and `path[]`, stages a V3 message frame (`0xFF` for direct), and optionally emits `0x83`. | Tests RX log correlation and offline path replay. |
| `InjectAdvertWithPath(pubKey, pathLen, path, snr, rssi)` | Stores the advert path in the 16-entry MRU ring and emits both `0x88` (`PAYLOAD_TYPE_ADVERT`) and `PUSH_CODE_ADVERT` (`0x80`). | Tests 16-entry SRAM eviction and persistent `paths.json` virtualization. |
| `EmitPush(opcode byte, payload []byte)` | Immediately transmits an asynchronous push frame (`PUSH_CODE_ADVERT` `0x80`, `PUSH_CODE_TELEMETRY_RESPONSE` `0x8B`, etc.) to the active socket via `writeMu`. | Tests proxy push broadcast fan-out to downstream clients. |
| `DisconnectActiveClient()` | Forcibly closes the active TCP client socket and cancels the active session context. | Validates proxy upstream reconnect backoff and fail-fast `RESP_CODE_ERR` delivery. |
| `SetResponseDelay(d time.Duration)` | Injects artificial latency before responding to upstream commands. | Tests upstream 5-second command timeouts and stream drain-on-disconnect. |

---

## 2. Alternatives Considered

### 2.1 Generic Mock Socket vs Firmware-Faithful Radio Double
- **Proposed**: Use a standard request-response mock interface or recorded packet replay script.
- **Rejection**: Generic mock sockets fail to reproduce asynchronous hardware quirks such as single-socket eviction (`client.stop()`), destructive SRAM popping, and iterator abortion on interleaved handshakes. Tests written against simplified mocks pass even when proxy transaction locks are fundamentally broken.
- **Chosen Design**: Stateful, protocol-accurate virtual radio that actively enforces ESP32 firmware constraints and exposes violation counters (`EvictedConnections`, `AbortedStreams`).

---

## 3. Verification Gate

```bash
go test -race ./internal/mockradio/...
```
