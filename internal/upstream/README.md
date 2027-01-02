# upstream

`internal/upstream` manages the persistent upstream transport link to the physical MeshCore companion radio, serializes concurrent downstream commands through a single-flight FIFO transaction queue, pins target protocol version 3 via cached initialization handshakes, and coordinates multi-frame streaming responses with clean disconnection drainage.

The package resolves the single-socket limitation of ESP32 companion firmware (`SerialWifiInterface.cpp`), protects fragile contact iteration from concurrent handshakes (`CMD_APP_START` state resets in `MyMesh.cpp`), and guarantees deterministic transaction isolation across competing downstream applications.

### Non-Goals
- **No RBAC Opcode Filtering**: Downstream permission checks occur at listener ingress before transactions enter upstream queuing; this package assumes submitted commands have already been authorized.
- **No Virtual Ring Buffer Storage**: Storage of offline message history and cursor management belongs to [`internal/buffer/`](../buffer/README.md).
- **No Serial Transport Multiplexing**: Physical serial port management is deferred beyond v0.2.0; this component focuses strictly on resilient single-socket TCP transport.

---

## 1. Design

### 1.1 Resilient Transport Lifecycle & Auto-Reconnect
The upstream transport maintains a persistent TCP client connection to the companion radio on port 5000:
- **Connection Health Monitoring**: Continuously monitors the socket for data and EOF conditions. When a network partition or radio reboot occurs, the transport enters an exponential backoff reconnection loop with randomized jitter.
- **Disconnection Error Semantics**: While the upstream link is disconnected or reconnecting, any queued or newly submitted upstream-bound commands fail immediately with synthesized `RESP_CODE_ERR` (`1`) frames. This fail-fast semantic prevents client connection timeouts, while local virtualized commands (`CMD_SYNC_NEXT_MESSAGE`, cached `CMD_DEVICE_QUERY` and `CMD_APP_START`) continue operating smoothly from local cache and disk storage.

### 1.2 Radio Initialization Handshake & Virtualization Cache
Upon establishing or re-establishing the upstream radio connection, the upstream manager runs a mandatory two-step initialization sequence before accepting downstream traffic:
1. **Protocol Version Pinning**: Transmits `CMD_DEVICE_QUERY` (`22`) specifying target protocol version 3. The radio responds with `RESP_CODE_DEVICE_INFO` (`13`), confirming firmware capabilities and locking message delivery into V3 format (`RESP_CODE_*_MSG_RECV_V3`). The proxy caches this response payload.
2. **Node Identity & Channel Handshake**: Transmits `CMD_APP_START` (`1`), caching `RESP_CODE_SELF_INFO` (`5`) (exposing `SelfName()` from byte offset `58`), and probes configured channel slots (`CMD_GET_CHANNEL` `31`) to populate both `CachedChannel(idx)` (`RESP_CODE_CHANNEL_INFO` `18`) and 1-byte secret hashes.

**Handshake Push Filtering & Opcode Validation**:
Because a physical companion radio on an active mesh emits asynchronous push notifications (`0x88` `PUSH_CODE_LOG_RX_DATA`, `0x83` `PUSH_CODE_MSG_WAITING`, `0x80` `PUSH_CODE_ADVERT`) immediately upon TCP acceptance, the handshake reader must loop past any interleaved push frames (`frame[0] >= 0x80`):
- Interleaved push frames received during handshake are enqueued onto `pushCh` so `0x83` triggers and `0x88` RF logs are never silently dropped.
- The synchronous response frame must strictly match the expected opcode (`RESP_CODE_DEVICE_INFO` `13` for Step 1, `RESP_CODE_SELF_INFO` `5` for Step 2). Any unexpected synchronous opcode aborts the handshake and forces a clean reconnect rather than poisoning the virtualization cache.

**Handshake Virtualization Contract**:
Downstream client queries for `CMD_DEVICE_QUERY` (`22`) and `CMD_APP_START` (`1`) are answered directly from this cache and are **never** forwarded to the physical radio:
- *Rationale*: In MeshCore firmware (`MyMesh.cpp`), executing `CMD_APP_START` resets `_iter_started = false`. If a secondary client connected and dispatched `CMD_APP_START` while another client was streaming contacts, the iteration would reset mid-stream and corrupt client contact tables. Furthermore, allowing downstream clients to issue `CMD_DEVICE_QUERY` risks negotiating an older protocol version.
- *Cold-Boot Handshake Cache Miss & Persistence*: If a downstream client connects on cold boot and sends `CMD_DEVICE_QUERY` (`22`) or `CMD_APP_START` (`1`) before the initial upstream connection has completed its handshake, the proxy waits up to a bounded readiness timeout (default 5 seconds) for cache population. If the radio has never connected or the timeout expires, the proxy returns `RESP_CODE_ERR` (`1`). Once successfully populated on initial boot, cached handshake frames persist in memory across subsequent upstream radio disconnects and reconnects. Consequently, clients connecting during temporary upstream radio dropouts receive cached handshake responses immediately without waiting, while upstream-bound commands fail fast with `RESP_CODE_ERR` (`1`).
- *Cache Invalidation & Refresh*: When state-mutating administrative commands (`8`, `11`, `12`, `14`, `19`, `24`, `37`, `38`, `61`) return `RESP_CODE_OK`, the upstream client refreshes cached `RESP_CODE_DEVICE_INFO` and `RESP_CODE_SELF_INFO` under `txMu` before releasing the transaction lock. `CMD_SET_CHANNEL` (`32`) updates the cached `RESP_CODE_CHANNEL_INFO` and channel secret hash in place; `CMD_FACTORY_RESET` (`51`) and upstream reconnects clear and re-probe the channel cache.

### 1.3 Single-Flight FIFO Transaction Serializer
All commands destined for the physical radio enter a serialized First-In-First-Out queue:
- **Exclusive Channel Lock & Drain-on-Cancel**: Exactly one transaction occupies the upstream transport at any time. Subsequent transactions wait in FIFO order until the active transaction finishes or fails. If a caller's context cancels *after* the command frame has been written to the radio socket, `executeLocked` must not abruptly tear down the upstream TCP link (`forceDisconnect`). Instead, it holds `txMu` and drains the in-flight response frame up to `commandTimeout` (only forcing a disconnect if the radio actually times out or the client is shutting down). This guarantees that a single disconnecting or evicted downstream client cannot bounce the shared radio connection for healthy clients.
- **Response Demultiplexing, Synchronous Hook & Self-Telemetry Quirk**: Frames with synchronous response opcodes (`payload[0] < 0x80`) are matched to the active transaction and routed back exclusively to the initiating client. `ExecuteWithHook(ctx, cmd, onResp)` invokes `onResp` synchronously inside `readerLoop` as soon as the reply arrives (before reading any subsequent push frame such as `0x82`), enabling race-free ACK correlation. Additionally, when the active transaction is a 4-byte self-telemetry query (`CMD_SEND_TELEMETRY_REQ`, `39`), `PUSH_CODE_TELEMETRY_RESPONSE` (`0x8B`) is routed synchronously to the active transaction instead of `onPush`.
- **Ordered Asynchronous Bypass**: Incoming asynchronous push frames (`payload[0] >= 0x80`) are dispatched through a single ordered FIFO push channel (`pushCh`) to `onPush`, preserving strict `0x88` -> `0x83` arrival ordering for RX log correlation without blocking `readerLoop`.

### 1.4 Multi-Frame Stream Coordination & Drain-on-Disconnect
Streaming commands, such as `CMD_GET_CONTACTS` (`0x04`), emit multiple frames across a single transaction:

| Sequence Phase | Expected Opcode | Serializer Action | Lock State |
| :--- | :--- | :--- | :--- |
| **Stream Start** | `RESP_CODE_CONTACTS_START` (`2`) | Forward frame to client; reset transaction timer | Held |
| **Intermediate** | `RESP_CODE_CONTACT` (`3`) | Forward frame to client; reset transaction timer | Held |
| **Terminal Success** | `RESP_CODE_END_OF_CONTACTS` (`4`) | Forward frame to client; complete transaction | Released |
| **Terminal Error** | `RESP_CODE_ERR` (`1`) / `RESP_CODE_DISABLED` (`15`) | Forward frame to client; abort transaction | Released |

**Drain-on-Disconnect Invariant**:
If the downstream client that initiated `CMD_GET_CONTACTS` disconnects while iteration is in progress, the serializer **must not** release the lock or dispatch the next queued command. It continues reading and discarding incoming `RESP_CODE_CONTACT` frames from the radio until `RESP_CODE_END_OF_CONTACTS` (or timeout) arrives.
- *Failure Mode Without Draining*: If the lock were released immediately upon client disconnect, residual contact frames from the radio would be delivered to whichever unrelated command next acquired the lock, corrupting its response data.

### 1.5 Iterative Timeout Management & Safe Error Synthesis
- **Per-Frame Timeout Reset**: The serializer enforces a 5-second timeout window. For multi-frame streaming commands, each valid intermediate frame resets the timer, allowing arbitrarily large contact lists to stream without artificial limits.
- **Synthetic Error Injection**: If the radio fails to respond within the timeout window or the TCP socket drops mid-transaction, the serializer synthesizes a `RESP_CODE_ERR` (`1`) frame to the waiting client, releases the channel lock, and marks the transport for reconnection.

---

## 2. Alternatives Considered

### 2.1 Transparent Handshake Forwarding vs Handshake Virtualization
- **Proposed**: Pass all `CMD_APP_START` and `CMD_DEVICE_QUERY` frames transparently to the radio through the FIFO queue.
- **Rejection**: Causes severe multi-client collisions. In tests, a connecting phone issuing `CMD_APP_START` wiped active contact stream state on the ESP32 while Home Assistant was syncing, forcing both clients into error states.
- **Chosen Design**: Cache handshake responses during upstream boot and virtualize all downstream handshake queries locally.

---

## 3. Verification Gate

```bash
go test -race ./internal/upstream/...
```
