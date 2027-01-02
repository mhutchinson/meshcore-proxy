# meshcore-proxy Architecture

`meshcore-proxy` is a protocol-faithful 1-to-N TCP and Serial multiplexer, virtual message replay queue, and role-based access control (RBAC) proxy for MeshCore companion radios. It enables multiple client applications, such as Home Assistant, mobile apps, and administrative consoles, to concurrently share a single physical MeshCore radio node without connection drops, dropped chat frames, or mid-stream command collisions.

---

## 0. High-Level Overview

### 0.0 Context, Problem Statement & Core Concept
MeshCore companion radios running on ESP32 microcontrollers communicate via Wi-Fi (`companion_radio_wifi`), Bluetooth Low Energy (`companion_radio_ble`), or USB Serial (`companion_radio_usb`). The firmware uses a lightweight framed binary protocol for device configuration, contact exchange, and message routing. While effective for personal 1-to-1 handheld pairing, the physical companion firmware introduces three architectural constraints that prevent multi-client automation:

1. **Strict Single-Socket TCP Capacity**:
   In `SerialWifiInterface.cpp`, the firmware accepts a single active TCP client on port 5000. When a second socket connects, the firmware calls `client.stop()` on the incumbent, abruptly terminating the prior session. Running Home Assistant (`meshcore-dev/meshcore-ha`) alongside a mobile phone or desktop client leads to continuous disconnect loops.
2. **Destructive Queue Consumption**:
   Incoming mesh messages are staged in a volatile 256-entry SRAM FIFO queue on the ESP32. Downstream clients drain this queue using `CMD_SYNC_NEXT_MESSAGE` (`0x0A`). Each execution removes the head message frame permanently from radio memory. If Home Assistant pulls messages to update entity sensors, the MeshCore Android/iOS client never receives them. Home Assistant users are currently advised to disable incoming message polling entirely to avoid breaking handheld devices.
3. **Fragile Stream Iteration**:
   Streaming commands, such as `CMD_GET_CONTACTS` (`0x04`), emit multiple frames (`RESP_CODE_CONTACTS_START`, `RESP_CODE_CONTACT`, and `RESP_CODE_END_OF_CONTACTS`). If a second client initiates a handshake via `CMD_APP_START` (`0x01`) while iteration is active, the radio firmware resets its internal iterator state, prematurely truncating the active contact stream and corrupting client caches.

`meshcore-proxy` resolves these tensions by acting as a stateful protocol gateway. It maintains a single persistent link to the companion radio, serializes commands through a non-reentrant transaction manager, virtualizes the offline message queue across independent consumer cursors backed by disk, and exposes distinct listener ports configured with role-based opcode filters.

### 0.1 Non-Negotiable System Scope & Explicit Trade-Offs
1. **Single Physical Radio Node per Proxy Process**:
   Each proxy instance manages exactly one physical upstream radio endpoint (via TCP or serial). Multi-radio aggregation across distinct mesh networks is deliberately out of scope to avoid multi-tenant routing ambiguity.
2. **Zero In-Band Protocol Transcoding**:
   The proxy preserves native MeshCore binary framing byte-for-byte. Downstream clients speak unmodified MeshCore framing (`<` and `>`), requiring zero custom client libraries or modified mobile apps.
3. **Local Cursor State Durability**:
   The proxy stores message history in a bounded on-disk ring buffer. While the ESP32 loses unsynced messages upon hardware reboot, `meshcore-proxy` persists frames across restarts, ensuring that offline downstream clients can catch up without message loss.
4. **Explicit Hardware Isolation Boundaries**:
   The proxy isolates sensitive commands (such as cryptographic key export and factory reset) behind an administrative listener role with explicit configuration flags, protecting shared deployments from malicious or accidental radio wipes.

### 0.2 Primary End-to-End Flow & Subsystem Map
The system processes data across four modular pipeline stages:

1. **Client Listener & RBAC Ingress**:
   Accepts client connections across configured TCP ports, parses incoming `<` wire frames, validates opcodes against the port's assigned role policy, virtualizes local commands (`CMD_APP_START`, `CMD_DEVICE_QUERY`, and `CMD_SYNC_NEXT_MESSAGE`), and routes upstream-bound frames to the transaction serializer. Owned by [`internal/proxy/`](../internal/proxy/README.md) and [`internal/framing/`](../internal/framing/README.md).
2. **Upstream Transaction Serializer**:
   Acquires a single-flight execution lock, submits the serialized command to the radio transport, manages the initialization handshake and protocol version pinning, monitors incoming `>` frames, drains multi-frame streaming responses, and routes synchronous replies back exclusively to the initiating client while enforcing safety timeouts. Owned by [`internal/upstream/`](../internal/upstream/README.md).
3. **Radio Push & Offline Queue Harvester**:
   Monitors asynchronous push frames emitted by the radio (`PUSH_CODE_*`). Raw `PUSH_CODE_MSG_WAITING` (`0x83`) frames are intercepted and consumed internally to trigger an autonomous drain loop, preventing downstream race conditions. All other push frames (`0x80..0xFF`) are fanned out immediately to all active downstream clients. Synthesizes `PUSH_CODE_MSG_WAITING` (`0x83`) to clients whose cursor has unread messages once harvested frames are committed. Owned by [`internal/buffer/`](../internal/buffer/README.md) and [`internal/proxy/`](../internal/proxy/README.md).
4. **Virtual Ring Buffer & Cursor Replay**:
   Stores ingested message frames in a bounded in-memory sliding window backed by an append-only disk log with monotonic sequence IDs and atomic compaction. Maintains mutex-synchronized read cursors per consumer group, clamping lagging cursors forward and advancing cursors only after successful transmission to downstream client sockets. Owned by [`internal/buffer/`](../internal/buffer/README.md).

---

## 1. System-Wide Invariants, State Progression & Verification Gates

### 1.0 Wire Framing Specification
Every transmission across both downstream client connections and the upstream radio link conforms to MeshCore length-prefixed binary framing:

| Direction | Prefix Byte | Length Field | Payload Length | Maximum Size |
| :--- | :--- | :--- | :--- | :--- |
| **Client to Radio (Command)** | `'<'` (`0x3c`) | 2 bytes (uint16 little-endian) | Specified length | 512 bytes |
| **Radio to Client (Response/Push)** | `'>'` (`0x3e`) | 2 bytes (uint16 little-endian) | Specified length | 512 bytes |

The physical radio firmware defines a standard frame buffer limit of 172 bytes (`MAX_FRAME_SIZE`). The proxy buffers frames up to 512 bytes to safely accommodate future protocol extensions without truncation.

**Frame Payload Invariant**: Every valid frame must contain a payload length of at least 1 byte (`len(payload) >= 1`). Zero-length payloads are rejected at the framing layer as framing errors. This invariant guarantees that inspecting `payload[0]` for opcode classification and dispatch never triggers a slice bounds panic.

### 1.1 Opcode Taxonomy: Synchronous Responses vs Asynchronous Broadcasts
The first byte of every response payload (`payload[0]`) establishes the frame's execution semantics. For the exhaustive byte-level reference across all `CMD_*` (`1..66`), `RESP_CODE_*` (`0..29`), `PUSH_CODE_*` (`0x80..0x90`), and over-the-air LoRa RF packet headers, see [docs/protocol-packets.md](protocol-packets.md).

| Payload[0] Range | Category | Dispatch Semantic | Concurrency Rule |
| :--- | :--- | :--- | :--- |
| `0x00 .. 0x7F` | **Synchronous Response** (`RESP_CODE_*`) | Directed reply to the active command issuer | Exclusive upstream lock held |
| `0x80 .. 0xFF` | **Asynchronous Push** (`PUSH_CODE_*`) | Global broadcast to active clients (except `0x83` which is harvester-isolated) | Interleaved transparently |

#### Synchronous Response Code Reference
* `RESP_CODE_OK` (`0`): Command succeeded with no data payload.
* `RESP_CODE_ERR` (`1`): Command failed or invalid parameters (optional 1-byte `ERR_CODE_*` subcode).
* `RESP_CODE_CONTACTS_START` (`2`): Beginning of contact list stream.
* `RESP_CODE_CONTACT` (`3`): Intermediate contact entry in stream (or reply to `CMD_GET_CONTACT_BY_KEY`).
* `RESP_CODE_END_OF_CONTACTS` (`4`): Successful completion of contact stream.
* `RESP_CODE_SELF_INFO` (`5`): Radio hardware, name, and public key identity.
* `RESP_CODE_SENT` (`6`): Outbound message or request queued for RF transmission.
* `RESP_CODE_CONTACT_MSG_RECV` (`7`): Direct message payload (legacy format, `ver < 3`).
* `RESP_CODE_CHANNEL_MSG_RECV` (`8`): Channel broadcast payload (legacy format, `ver < 3`).
* `RESP_CODE_CURR_TIME` (`9`): Current device RTC Unix timestamp (`CMD_GET_DEVICE_TIME`).
* `RESP_CODE_NO_MORE_MESSAGES` (`10`): Offline queue fully drained.
* `RESP_CODE_EXPORT_CONTACT` (`11`): Serialized raw advert packet (`CMD_EXPORT_CONTACT`).
* `RESP_CODE_BATT_AND_STORAGE` (`12`): Battery voltage in mV and flash storage stats (`CMD_GET_BATT_AND_STORAGE`).
* `RESP_CODE_DEVICE_INFO` (`13`): Firmware version, board model, and protocol capabilities.
* `RESP_CODE_PRIVATE_KEY` (`14`): Exported 64-byte node private key (`CMD_EXPORT_PRIVATE_KEY`).
* `RESP_CODE_DISABLED` (`15`): Opcode rejected by proxy RBAC or radio configuration.
* `RESP_CODE_CONTACT_MSG_RECV_V3` (`16`): Direct message payload (V3 protocol format).
* `RESP_CODE_CHANNEL_MSG_RECV_V3` (`17`): Channel broadcast payload (V3 protocol format).
* `RESP_CODE_CHANNEL_INFO` (`18`): Group channel name and 16-byte secret (`CMD_GET_CHANNEL`).
* `RESP_CODE_SIGN_START` (`19`): Maximum chunked signing buffer size (`CMD_SIGN_START`).
* `RESP_CODE_SIGNATURE` (`20`): 64-byte Ed25519 signature (`CMD_SIGN_FINISH`).
* `RESP_CODE_CUSTOM_VARS` (`21`): Comma-separated custom sensor/board variables (`CMD_GET_CUSTOM_VARS`).
* `RESP_CODE_ADVERT_PATH` (`22`): Cached inbound advert timestamp and repeater hop path (`CMD_GET_ADVERT_PATH`).
* `RESP_CODE_TUNING_PARAMS` (`23`): RX delay base and airtime factor (`CMD_GET_TUNING_PARAMS`).
* `RESP_CODE_STATS` (`24`): Core, radio, or packet counters (`CMD_GET_STATS`).
* `RESP_CODE_AUTOADD_CONFIG` (`25`): Contact auto-add bitmask and max hops (`CMD_GET_AUTOADD_CONFIG`).
* `RESP_CODE_ALLOWED_REPEAT_FREQ` (`26`, firmware macro `RESP_ALLOWED_REPEAT_FREQ`): Allowed client-repeater frequency bands (`CMD_GET_ALLOWED_REPEAT_FREQ`).
* `RESP_CODE_CHANNEL_DATA_RECV` (`27`): Raw binary channel data frame.
* `RESP_CODE_DEFAULT_FLOOD_SCOPE` (`28`): Persisted default region flood scope name and key (`CMD_GET_DEFAULT_FLOOD_SCOPE`).
* `RESP_CODE_CLI_REPLY` (`29`): Text reply to `CMD_RUN_CLI_COMMAND` (`v14+`).

#### Asynchronous Push Code Reference
* `PUSH_CODE_ADVERT` (`0x80`): Node advertisement received over mesh.
* `PUSH_CODE_PATH_UPDATED` (`0x81`): Route metrics or next-hop updated for contact.
* `PUSH_CODE_SEND_CONFIRMED` (`0x82`): Transmission acknowledgment from mesh recipient.
* `PUSH_CODE_MSG_WAITING` (`0x83`): New unread message staged in radio SRAM queue (intercepted internally by proxy Harvester).
* `PUSH_CODE_RAW_DATA` (`0x84`): Raw packet capture or unparsed RF frame.
* `PUSH_CODE_LOGIN_SUCCESS` (`0x85`): Remote node authentication succeeded.
* `PUSH_CODE_LOGIN_FAIL` (`0x86`): Remote node authentication rejected.
* `PUSH_CODE_STATUS_RESPONSE` (`0x87`): Status ping reply from mesh node.
* `PUSH_CODE_LOG_RX_DATA` (`0x88`): Diagnostic radio reception logs.
* `PUSH_CODE_TRACE_DATA` (`0x89`): Route trace payload hop reports.
* `PUSH_CODE_NEW_ADVERT` (`0x8A`): Discovery of a previously unknown mesh contact.
* `PUSH_CODE_TELEMETRY_RESPONSE` (`0x8B`): Sensor telemetry report from remote node.
* `PUSH_CODE_BINARY_RESPONSE` (`0x8C`): Custom binary query reply.
* `PUSH_CODE_PATH_DISCOVERY_RESPONSE` (`0x8D`): Path discovery hop evaluation.
* `PUSH_CODE_CONTROL_DATA` (`0x8E`): Remote node control packet.
* `PUSH_CODE_CONTACT_DELETED` (`0x8F`): Contact removed from radio storage.
* `PUSH_CODE_CONTACTS_FULL` (`0x90`): Radio contact storage capacity reached.

**Push Code Isolation Rule**:
Raw `PUSH_CODE_MSG_WAITING` (`0x83`) frames from the radio are strictly consumed by the proxy's internal Harvester and never transparently broadcast to downstream clients. Transparently broadcasting `0x83` before the proxy drains the radio queue causes clients to query `CMD_SYNC_NEXT_MESSAGE` against an empty ring buffer, resulting in premature `RESP_CODE_NO_MORE_MESSAGES` frames. Downstream clients receive synthesized `PUSH_CODE_MSG_WAITING` (`0x83`) frames only after the Harvester (or outbound echo synthesis) commits new eligible messages to the ring buffer and the client's assigned cursor has unread items. Similarly, `PUSH_CODE_SEND_CONFIRMED` (`0x82`) frames are unicast-routed by `ack_crc` strictly to the live downstream session that issued the matching `CMD_SEND_TXT_MSG` (`2`), dropping orphaned confirmations rather than broadcasting them to `observer` or unrelated sessions. All other asynchronous push frames (`payload[0] >= 0x80`, excluding `0x83` and `0x82`) are fanned out immediately to all connected downstream clients.

### 1.2 Upstream Transaction Serializer Rules
1. **FIFO Command Queue**:
   All commands destined for the physical radio enter a serialized First-In-First-Out queue. Only one transaction occupies the upstream transport at any moment. If the upstream transport is disconnected, upstream-bound commands fail immediately with `RESP_CODE_ERR` (`1`), while local virtualized commands remain operable.
2. **Handshake Virtualization, Protocol V3 Pinning & Channel Read Cache**:
   On upstream connection or reconnection, the proxy executes an initialization handshake with the companion radio: it issues `CMD_DEVICE_QUERY` (`22`) with target protocol version 3 and caches `RESP_CODE_DEVICE_INFO` (`13`), followed by `CMD_APP_START` (`1`) and caches `RESP_CODE_SELF_INFO` (`5`), and probes configured channel slots (`CMD_GET_CHANNEL` `31`) to cache `RESP_CODE_CHANNEL_INFO` (`18`) payloads and 1-byte channel secret hashes.
   Downstream client requests for `CMD_DEVICE_QUERY` (`22`) and `CMD_APP_START` (`1`) are fully virtualized: the proxy answers them directly using the cached response frames without forwarding the opcodes to the physical radio. This eliminates two critical race conditions: (a) downstream handshakes cannot reset contact iteration (`_iter_started = false` in `MyMesh.cpp`), and (b) downstream clients cannot accidentally downgrade protocol negotiation. If administrative commands update radio identity (such as `CMD_SET_ADVERT_NAME`), the proxy updates its cached `RESP_CODE_SELF_INFO`. Similarly, post-RBAC `CMD_GET_CHANNEL` (`31`) queries from `chat`+ listeners are served from the in-memory channel cache on hit, updated on `CMD_SET_CHANNEL` (`32`), and cleared/re-probed on `CMD_FACTORY_RESET` (`51`) and reconnect.
   *Cold-Boot Handshake Cache Miss & Persistence*: If a downstream client connects on cold boot and requests `CMD_DEVICE_QUERY` (`22`) or `CMD_APP_START` (`1`) before the initial upstream handshake has populated the cache, the proxy waits up to a bounded readiness timeout (default 5 seconds) for cache population, returning `RESP_CODE_ERR` (`1`) if the radio has never connected or the timeout expires. Once populated on initial connection, cached handshake frames persist in memory across subsequent upstream radio reconnects, ensuring client handshakes always succeed instantly even if the radio transport is temporarily reconnecting.
3. **Stream Lock Invariant & Drain-on-Disconnect**:
   When a client issues `CMD_GET_CONTACTS` (`0x04`), the transaction manager holds the upstream channel open across `RESP_CODE_CONTACTS_START` (`2`) and all intermediate `RESP_CODE_CONTACT` (`3`) frames until a terminal frame arrives: `RESP_CODE_END_OF_CONTACTS` (`4`), `RESP_CODE_ERR` (`1`), or `RESP_CODE_DISABLED` (`15`) (or upstream timeout/EOF).
   If the initiating downstream client disconnects mid-stream while `CMD_GET_CONTACTS` is active, the upstream transaction serializer must continue draining and discarding incoming `RESP_CODE_CONTACT` frames from the radio until `RESP_CODE_END_OF_CONTACTS` (or timeout) arrives before releasing the transaction lock and dispatching the next queued command.
4. **Iterative Timeout Extension**:
   Standard commands have a default execution timeout of 5 seconds. For multi-frame streaming commands, the timeout counter resets upon the arrival of each valid intermediate frame. If the radio fails to emit the next frame within the timeout window, the transaction fails with a synthesized error frame, releasing the lock to prevent pipeline stall.
5. **Safe Error Synthesis**:
   If an upstream transaction times out or the connection drops during execution, the proxy synthesizes a `RESP_CODE_ERR` (`1`) frame, delivers it to the waiting client, and marks the transport for reconnection.

### 1.3 Virtual Message Replay & Cursor Architecture
To prevent destructive message consumption across competing clients:

1. **Autonomous Queue Draining, Push Isolation & Fair Interleaving**:
   When the physical radio emits `PUSH_CODE_MSG_WAITING` (`0x83`), the proxy intercepts and consumes the frame internally. The frame is **never** transparently forwarded to downstream clients. Instead, receipt of `0x83` triggers the Autonomous Queue Harvester, which coordinates a single-flight coalescing drain loop. Rather than monopolizing the radio link for up to 256 messages at once, the Harvester submits each individual `CMD_SYNC_NEXT_MESSAGE` (`10`) request as a standard single-frame synchronous transaction through an `UpstreamSubmitter` interface (`Execute(ctx context.Context, cmd []byte) ([]byte, error)`). This ensures downstream client commands (such as text messages or channel updates) interleave fairly between harvested frames in the FIFO queue. The Harvester continues until the radio returns `RESP_CODE_NO_MORE_MESSAGES` (`10`), and notifies downstream clients via an `onMessagesHarvested` callback once new messages are committed.
2. **In-Memory Sliding Window & Disk Append-Only Log**:
   Ingested message frames (`RESP_CODE_CONTACT_MSG_RECV`, `RESP_CODE_CHANNEL_MSG_RECV`, `RESP_CODE_CONTACT_MSG_RECV_V3`, `RESP_CODE_CHANNEL_MSG_RECV_V3`, and `RESP_CODE_CHANNEL_DATA_RECV`) are assigned incremental 64-bit sequence IDs. The proxy holds a bounded sliding window of up to 5,000 entries in memory (under 1.5 megabytes of RAM at maximum frame size) backed by an on-disk append-only log (`messages.jsonl` or binary WAL).
3. **Atomic Compaction Without Offset Invalidation**:
   When stored message count exceeds the configured capacity threshold, the proxy initiates atomic log compaction: it rewrites the on-disk log from the in-memory sliding window using a temporary file followed by an atomic rename (`os.Rename`). Because concurrent client readers query the in-memory ring slice by monotonic sequence ID rather than raw disk offsets, compaction never invalidates active file offsets or blocks reading clients.
4. **Local Opcode Interception, Thread-Safe Cursors & Deferred Cursor Ack**:
   When any downstream client sends `CMD_SYNC_NEXT_MESSAGE` (`10`), the proxy intercepts the frame. The command is **never** forwarded to the physical radio. The proxy looks up the client's assigned named cursor group (`phone`, `ha`, `metrics`), filtering entries per the listener's `echo_outbound` policy (`none`, `channels`, `all`) and suppressing self-echoes matching `origin_cursor_group`. If the client's cursor lags behind the oldest retained sequence ID (`cursor < oldest_seq_id`), the proxy clamps it forward to `oldest_seq_id`. By default (`deferred_cursor_ack: true`), the proxy delivers the unread frame and holds its sequence ID pending on the session until the client's next valid `<` frame arrives (at-least-once delivery across mid-sync disconnects), committing monotonically via `AdvanceCursor`. When `deferred_cursor_ack: false`, the cursor advances immediately after socket write. When no eligible unread messages remain, the proxy advances past any trailing skipped echoes and returns `RESP_CODE_NO_MORE_MESSAGES` (`10`).
5. **Post-Handshake Sync Push**:
   Immediately after replying to a newly connected client's `CMD_APP_START` (`1`) with cached `RESP_CODE_SELF_INFO` (`5`), the proxy checks the client's assigned cursor against its `EntryFilter`. If eligible unread frames exist in the virtual ring buffer, the proxy synthesizes and transmits a `PUSH_CODE_MSG_WAITING` (`0x83`) notification directly to that client, triggering standard application sync workflows. Likewise, whenever the Harvester or outbound echo synthesis commits eligible new messages to the ring buffer, it delivers synthesized `PUSH_CODE_MSG_WAITING` (`0x83`) frames to connected clients whose cursors have eligible unread entries.
6. **Opt-In Received Message Deduplication**:
   When `storage.dedup_window` is configured to a positive duration, the Harvester correlates incoming `0x88` RX logs first (preserving FIFO alignment) and then checks a bounded 512-entry TTL cache keyed by normalized V1/V3 sender/channel, `txt_type`, timestamp, and text (excluding `snr_x4` and `path_len`), suppressing duplicate RF deliveries within the window.

### 1.4 Role-Based Access Control (RBAC) Matrix
Downstream TCP listener ports are classified into four privilege tiers:

| Opcode ID & Command Name | `observer` | `chat` | `operator` | `admin` |
| :--- | :---: | :---: | :---: | :---: |
| `1` `CMD_APP_START` | Virtualized | Virtualized | Virtualized | Virtualized |
| `2` `CMD_SEND_TXT_MSG` | Denied | Permitted | Permitted | Permitted |
| `3` `CMD_SEND_CHANNEL_TXT_MSG` | Denied | Permitted | Permitted | Permitted |
| `4` `CMD_GET_CONTACTS` | Permitted | Permitted | Permitted | Permitted |
| `5` `CMD_GET_DEVICE_TIME` | Permitted | Permitted | Permitted | Permitted |
| `6` `CMD_SET_DEVICE_TIME` | Denied | Denied | Permitted | Permitted |
| `7` `CMD_SEND_SELF_ADVERT` | Denied | Permitted | Permitted | Permitted |
| `9` `CMD_ADD_UPDATE_CONTACT` | Denied | Denied | Permitted | Permitted |
| `10` `CMD_SYNC_NEXT_MESSAGE` | Virtualized | Virtualized | Virtualized | Virtualized |
| `13` `CMD_RESET_PATH` | Denied | Denied | Permitted | Permitted |
| `15` `CMD_REMOVE_CONTACT` | Denied | Denied | Permitted | Permitted |
| `16` `CMD_SHARE_CONTACT` | Denied | Permitted | Permitted | Permitted |
| `17` `CMD_EXPORT_CONTACT` | Denied | Permitted | Permitted | Permitted |
| `18` `CMD_IMPORT_CONTACT` | Denied | Denied | Permitted | Permitted |
| `20` `CMD_GET_BATT_AND_STORAGE`| Permitted | Permitted | Permitted | Permitted |
| `22` `CMD_DEVICE_QUERY` | Virtualized | Virtualized | Virtualized | Virtualized |
| `23` `CMD_EXPORT_PRIVATE_KEY` | Denied | Denied | Denied | Guarded Opt-In |
| `25` `CMD_SEND_RAW_DATA` | Denied | Denied | Permitted | Permitted |
| `26` `CMD_SEND_LOGIN` | Denied | Permitted | Permitted | Permitted |
| `27` `CMD_SEND_STATUS_REQ` | Denied | Permitted | Permitted | Permitted |
| `28` `CMD_HAS_CONNECTION` | Permitted | Permitted | Permitted | Permitted |
| `29` `CMD_LOGOUT` | Denied | Permitted | Permitted | Permitted |
| `30` `CMD_GET_CONTACT_BY_KEY` | Permitted | Permitted | Permitted | Permitted |
| `31` `CMD_GET_CHANNEL` | Denied | Permitted | Permitted | Permitted |
| `32` `CMD_SET_CHANNEL` | Denied | Denied | Permitted | Permitted |
| `36` `CMD_SEND_TRACE_PATH` | Denied | Permitted | Permitted | Permitted |
| `39` `CMD_SEND_TELEMETRY_REQ` | Denied | Permitted | Permitted | Permitted |
| `40` `CMD_GET_CUSTOM_VARS` | Permitted | Permitted | Permitted | Permitted |
| `42` `CMD_GET_ADVERT_PATH` | Virtualized | Virtualized | Virtualized | Virtualized |
| `43` `CMD_GET_TUNING_PARAMS` | Permitted | Permitted | Permitted | Permitted |
| `50` `CMD_SEND_BINARY_REQ` | Denied | Denied | Permitted | Permitted |
| `51` `CMD_FACTORY_RESET` | Denied | Denied | Denied | Guarded Opt-In |
| `52` `CMD_SEND_PATH_DISCOVERY_REQ`| Denied | Permitted | Permitted | Permitted |
| `55` `CMD_SEND_CONTROL_DATA` | Denied | Denied | Permitted | Permitted |
| `56` `CMD_GET_STATS` | Permitted | Permitted | Permitted | Permitted |
| `57` `CMD_SEND_ANON_REQ` | Denied | Denied | Permitted | Permitted |
| `58` `CMD_SET_AUTOADD_CONFIG` | Denied | Denied | Permitted | Permitted |
| `59` `CMD_GET_AUTOADD_CONFIG` | Permitted | Permitted | Permitted | Permitted |
| `60` `CMD_GET_ALLOWED_REPEAT_FREQ`| Permitted | Permitted | Permitted | Permitted |
| `62` `CMD_SEND_CHANNEL_DATA` | Denied | Permitted | Permitted | Permitted |
| `64` `CMD_GET_DEFAULT_FLOOD_SCOPE`| Permitted | Permitted | Permitted | Permitted |
| All other opcodes (`1..66`) | Denied | Denied | Denied | Permitted |

**RBAC Rejection Enforcement**:
When a client sends an unauthorized opcode for its listener port role, the proxy immediately synthesizes a response frame containing `[RESP_CODE_DISABLED (15)]` and transmits it directly to that client. The frame is dropped prior to reaching the transaction serializer, protecting upstream radio state.

### 1.5 Verification Gate (Mandatory)
Every code change, refactoring, and milestone increment must pass the repository verification command with exit code 0:

```bash
just test
just build
```

When building inside the Nix devshell or Nix environment:
```bash
just check
```

**Deterministic Simulation & Test Double**:
Automated integration tests execute hermetically against the stateful virtual companion radio double ([`internal/mockradio/`](../internal/mockradio/README.md)). It faithfully models ESP32 single-socket TCP eviction (`client.stop()`), volatile SRAM queue exhaustion (256 entries), contact stream abort hazards on interleaved handshakes (`_iter_started` reset bug), and scriptable RF push/fault injection without requiring physical radio hardware. The companion CLI simulator (`cmd/mock-radio`) enables interactive manual verification with real downstream mobile and Home Assistant clients.

---

## 2. Cross-Cutting Performance Architecture

### 2.0 Zero-Copy Frame Forwarding
Wire frames maintain identical length-prefixed formats between clients and the radio. Asynchronous push frames (`0x80..0xFF`, excluding intercepted `0x83`) are broadcast to downstream client send queues via shared byte slices, eliminating redundant heap allocations during high-frequency mesh advert bursts.

### 2.1 Bounded Memory Footprint
* **In-Memory Ring Sliding Window**: The active window of up to 5,000 message frames is held directly in memory, requiring under 1.5 megabytes of RAM at maximum frame size (512 bytes).
* **Per-Client Framing Buffers**: Each downstream socket maintains a dedicated 512-byte framing scratch buffer, ensuring constant memory utilization regardless of connection count.
* **Compaction & Atomic Snapshot Rewrite**: When storage capacity exceeds thresholds, the on-disk log (`messages.jsonl` or binary WAL) is atomically rewritten from the in-memory sliding window using a temporary file and rename (`os.Rename`). This guarantees bounded disk consumption (typically under 2 megabytes) without invalidating file offsets or blocking active concurrent readers.

---

## 3. Operational & Deployment Considerations

### 3.0 Deployment Footprint
`meshcore-proxy` runs as a single, statically compiled binary or lightweight Docker container on any Linux or Unix host (including Raspberry Pi, NAS, or router appliances). Core framing, concurrency, and storage rely on Go standard library primitives (`net`, `sync`, `io`, `encoding/binary`, `encoding/json`, `log/slog`), with minimal external dependencies strictly bounded to vetted utility packages (such as `gopkg.in/yaml.v3` for YAML configuration).

### 3.1 Network Topology & Port Bindings
A standard multi-client deployment binds distinct ports to match consumer trust levels:
* `127.0.0.1:5000` or LAN interface for native mobile apps (Role: `chat`).
* `127.0.0.1:5001` for Home Assistant container integration (Role: `operator`).
* `127.0.0.1:5002` for Prometheus or Telegraf metrics scrapers (Role: `observer`).
* `127.0.0.1:5003` bounded strictly to localhost for administrative CLI utilities (Role: `admin`).

### 3.2 Upstream Radio Recovery
If the upstream radio resets, power-cycles, or drops its Wi-Fi association:
1. The proxy detects socket EOF or read error and transitions the transport into reconnect backoff.
2. Active upstream transactions receive a synthesized `RESP_CODE_ERR` (`1`) frame.
3. Connected downstream clients remain connected to the proxy listeners; upstream-bound queries receive `RESP_CODE_ERR` (`1`) until radio link re-establishment, while virtualized commands (`CMD_SYNC_NEXT_MESSAGE`, cached `CMD_DEVICE_QUERY` / `CMD_APP_START`) continue to be served locally from proxy cache and the disk ring buffer.
4. Upon successful reconnect, the proxy re-runs handshake initialization (`CMD_DEVICE_QUERY` + `CMD_APP_START`) and drains any pending radio offline messages into the ring buffer.

---

## 4. Milestones & Roadmap

The implementation plan progresses through sequenced vertical milestones:

* **[Milestone 1: Core Framing, Upstream Transaction Serializer, Disk-Backed Ring Buffer & Multi-Port RBAC Proxy](milestones/milestone-01.md)** *(Complete)*:
  Complete end-to-end multi-port proxy with frame parsing, single-flight FIFO upstream locking, disk ring buffer storage, cursor tracking, and role-based opcode filters.
* **[Milestone 2: Always-On Path Spooling, RX Log Correlation & Advert Path Virtualization](milestones/milestone-02.md)** *(Complete)*:
  Over-the-air LoRa packet & path decoding from `PUSH_CODE_LOG_RX_DATA` (`0x88`), persistent advert path caching (`paths.json`) virtualizing `CMD_GET_ADVERT_PATH` (`42`), message-to-path correlation and replay for offline clients, and protocol completeness fixes.
* **[Milestone 3: Health Telemetry, Prometheus Observability, Loki Structured Logging & Multi-Stage Docker Packaging](milestones/milestone-03.md)** *(Complete)*:
  Zero-dependency Prometheus metrics exporter (`/metrics`), liveness/readiness HTTP probes (`/healthz`, `/readyz`, `--healthcheck`), Loki-compatible lowercase `log/slog` formatting, and multi-stage Alpine Docker + Compose packaging.
* **[Milestone 4: Production Reliability, Storage Durability & Security Hardening](milestones/milestone-04.md)** *(Complete)*:
  Upstream handshake push filtering and opcode validation, drain-on-cancel transaction recovery without dropping the radio link, strict YAML configuration validation (`KnownFields`), durable WAL append `fsync` with mid-file corruption resilience, high-water compaction and bidirectional cursor clamping, periodic Harvester safety sweep, debounced `PathStore` persistence with bounded advert harvest concurrency, `observer` RBAC secret isolation (`CMD_GET_CHANNEL` restricted to `chat+`), Docker bind-mount/port fixes, and physical ESP32 hardware soak verification.
* **[Milestone 5 (v0.2.0): Protocol UX & Delivery Hardening](milestones/milestone-05.md)** *(Complete)*:
  Wire-fidelity fixes for `RESP_CODE_SELF_INFO` (`5`) offset `58` and outbound send replies in `mockradio`, opt-in cross-client outbound message echoes (`echo_outbound: none|channels|all`) with `origin_cursor_group` suppression, default-on at-least-once `deferred_cursor_ack`, race-free `0x82` (`PUSH_CODE_SEND_CONFIRMED`) unicast ACK routing, `CMD_GET_CHANNEL` (`31`) read caching, opt-in Harvester received message deduplication (`dedup_window`), and four new Prometheus counters.
* **Milestone 6: USB Serial Transport & Auto-Baud Detection**:
  Direct serial connection support (`/dev/ttyUSB0`, `/dev/ttyACM0`) for co-located radios without Wi-Fi overhead.
* **Milestone 7: Native Home Assistant Add-on Packaging**:
  Home Assistant Supervisor Add-on packaging with ingress discovery and pre-configured internal loopback bridge.

---

## 5. Retired Ideas & Alternatives Considered

### 5.0 Transparent TCP Layer-4 SOCKS/Port Multiplexing
* **Rejected Alternative**: Using a generic TCP multiplexer or connection pooler.
* **Rejection Reason**: The ESP32 companion radio is strictly stateful and single-client. Interleaved raw TCP streams send simultaneous `CMD_APP_START` frames, which resets `_iter_started = false` and destroys in-flight contact streaming. Furthermore, generic connection pooling cannot virtualize the destructive `CMD_SYNC_NEXT_MESSAGE` offline queue, failing the primary goal of multi-client coexistence.
* **Chosen Design**: Stateful layer-7 MeshCore protocol proxy with opcode classification, transaction serialization, and virtual cursor queues.

### 5.1 In-Memory-Only Virtual Queue
* **Rejected Alternative**: Storing popped offline messages purely in RAM.
* **Rejection Reason**: If the host machine or Docker container restarts while a downstream client (such as a handheld phone) is disconnected, any messages drained from the physical radio during that period would be permanently lost.
* **Chosen Design**: Lightweight disk-backed append log with monotonic sequence IDs and persistent cursor bookmarks.

---

## 6. Design Log

* **Initial Specification (Software Architecture & Lead Review)**:
  - `feat(arch)`: Authored initial Type A system architecture defining wire framing, opcode categorization, FIFO transaction locking, virtual ring buffer replay, and multi-port RBAC matrix.
  - `docs(contracts)`: Formalized 4-role listener topology (`observer`, `chat`, `operator`, `admin`) resolving Home Assistant and phone coexistence dilemmas.
  - **Verification Gate**: `just test` passed cleanly with exit code 0.
* **Round 2 Review (Architectural Audit & Invariant Hardening)**:
  - `fix(harvester)`: Isolated `PUSH_CODE_MSG_WAITING` (`0x83`) strictly to internal Harvester loop, eliminating race where downstream clients queried empty ring buffers. Synthesized `0x83` is dispatched to clients with unread messages only after ring buffer commits.
  - `fix(handshake)`: Virtualized downstream `CMD_DEVICE_QUERY` (`22`) and `CMD_APP_START` (`1`) via proxy cache with target protocol version 3 pinning, preventing radio iteration resets (`_iter_started = false`) and version downgrades.
  - `fix(storage)`: Defined in-memory sliding window (up to 5,000 frames under 1.5 MB RAM) with atomic snapshot compaction via temporary file and rename (`os.Rename`), eliminating file offset invalidation and reader blocking.
  - `fix(framing)`: Standardized asynchronous push opcode range to `0x80 .. 0xFF`, enforced minimum payload length bound (`len(payload) >= 1`) to eliminate slice bounds panics, and catalogued synchronous response codes `RESP_CODE_OK` (`0`), `RESP_CODE_SENT` (`6`), and `RESP_CODE_DEVICE_INFO` (`13`).
  - `fix(upstream)`: Extended streaming lock termination criteria to include `RESP_CODE_END_OF_CONTACTS` (`4`), `RESP_CODE_ERR` (`1`), and `RESP_CODE_DISABLED` (`15`), and mandated drain-and-discard on client disconnect. Standardized upstream disconnection failures to `RESP_CODE_ERR` (`1`).
  - `fix(cursor)`: Established thread-safe cursor groups with automatic forward clamping for lagging cursors and advance-on-write persistence semantics.
  - `feat(deps)`: Established Minimal External Dependencies policy permitting vetted minimal libraries such as `gopkg.in/yaml.v3` for YAML configuration alongside standard library primitives.
  - **Verification Gate**: `just test` passed cleanly with exit code 0.
* **Round 3 Review (Virtual Companion Radio & Test Double)**:
  - `feat(mockradio)`: Specified stateful virtual companion radio (`internal/mockradio` and `cmd/mock-radio`) emulating ESP32 single-socket TCP eviction (`client.stop()`), destructive SRAM message queue (256 entries), contact stream abort hazard (`_iter_started` reset bug), and scriptable RF push/fault injection.
  - `docs(milestone)`: Added Phase 1.2 to Milestone 1 and expanded Phase 1.6 E2E integration test matrix against `mockradio`.
  - **Verification Gate**: `just test` and `just build` passed cleanly with exit code 0.
* **Round 4 Review (Mockradio Concurrency & Harvester Fair Interleaving)**:
  - `fix(mockradio)`: Specified decoupled non-blocking reader loop and cancellable contact streaming worker goroutine; per-session context cancellation on eviction (`client.stop()`) and disconnect; per-connection write mutex (`writeMu sync.Mutex`) protecting concurrent socket writes under `-race`; clarified `QueueIncomingMessage` API for pre-formatted or auto-prefixed payloads.
  - `fix(harvester)`: Specified fair interleaving for Autonomous Queue Harvester via `UpstreamSubmitter` single-frame synchronous transactions, preventing 256-frame radio starvation; single-flight coalescing drain loop with `onMessagesHarvested` notification callback.
  - `fix(handshake)`: Formalized cold-boot handshake cache miss behavior with bounded readiness timeout and `RESP_CODE_ERR` (`1`) fail-fast fallback, and persistent cache across upstream radio reconnects.
  - **Verification Gate**: `just test` and `just build` passed cleanly with exit code 0.
* **Round 5 Review (Exhaustive Protocol Reference & Milestone 2 Scoping)**:
  - `docs(protocol)`: Authored [docs/protocol-packets.md](protocol-packets.md) enumerating all MeshCore firmware opcodes (`CMD_*` `1..66`, `RESP_CODE_*` `0..29`, `PUSH_CODE_*` `0x80..0x90`, and over-the-air LoRa RF header/payload types inside `PUSH_CODE_LOG_RX_DATA` `0x88`) against upstream `MyMesh.cpp` (`v1.18.0`, protocol v14), and completed `internal/framing/constants.go`.
  - `docs(milestone)`: Scoped [docs/milestones/milestone-02.md](milestones/milestone-02.md) for Always-On Path Spooling, RX Log Correlation & Advert Path Virtualization (`CMD_GET_ADVERT_PATH` `42` -> `RESP_CODE_ADVERT_PATH` `22` backed by `paths.json`, `0x88` message-to-path correlation in `messages.jsonl`, handshake cache refresh on admin mutations, and `CMD_SEND_TELEMETRY_REQ` `len == 4` quirk handling).
* **Round 6 Review (Milestone 3: Prometheus Observability, Loki Logging & Multi-Stage Docker)**:
  - `feat(metrics)`: Implemented zero-dependency `internal/metrics` package exposing Prometheus text exposition (`GET /metrics`), liveness (`GET /healthz`), readiness (`GET /readyz`), `--healthcheck` CLI probe, and lowercase `log/slog` structured logging for Grafana Alloy/Loki.
  - `build(docker)`: Updated `go.mod` to `go 1.24` for standard `golang:1.24-alpine` multi-stage builds and added `Dockerfile`, `.dockerignore`, `config.example.yaml`, and `docker-compose.yml`.
  - `docs(roadmap)`: Reordered §4 Milestones & Roadmap so Observability & Docker Packaging is Milestone 3 and USB Serial Transport is Milestone 4.
