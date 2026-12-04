# Milestone 1: Core Framing, Virtual Companion Radio, Upstream Transaction Serializer, Disk-Backed Ring Buffer & Multi-Port RBAC Proxy

**Status**: ✅ **Complete**  
**Target Completion**: 2026-W46  
**Epic**: Deliver the foundational 1-to-N MeshCore protocol gateway, featuring wire framing codecs, a stateful virtual companion radio test double and simulator, serialized upstream transaction execution, a disk-backed virtual message replay queue with independent cursors, and multi-port role-based access control.

---

## 1. Objectives & Success Criteria

1. **Protocol Framing Verification**: Binary codec accurately serializes and deserializes length-prefixed `<` (App -> Radio) and `>` (Radio -> App) wire frames with zero corruption across frames up to 512 bytes, rejecting zero-length payloads (`len(payload) >= 1`) to eliminate slice bounds panics.
2. **Stateful Virtual Companion Radio & Firmware Quirk Emulation**: Deliver `internal/mockradio` and `cmd/mock-radio` to model single-socket eviction (`client.stop()`), destructive SRAM message queue (256 entries), contact streaming abortion on interleaved `CMD_APP_START`, and scriptable RF push/fault injection.
3. **Upstream Transaction Serialization & Handshake Virtualization**: Downstream commands queue through a non-reentrant FIFO lock, holding the channel across multi-frame `CMD_GET_CONTACTS` responses without allowing interleaved state resets, and draining residual frames if client disconnects mid-stream. Virtualizes `CMD_DEVICE_QUERY` (22) and `CMD_APP_START` (1) from cache to pin protocol version 3 and prevent radio iteration resets.
4. **Virtual Replay Queue Coexistence & Push Isolation**: Proxy isolates raw `PUSH_CODE_MSG_WAITING` (0x83) to an internal autonomous harvester, commits messages to an in-memory sliding window and disk append log with atomic compaction, and synthesizes 0x83 to clients with unread messages, allowing independent downstream consumers (`phone` and `ha`) to query `CMD_SYNC_NEXT_MESSAGE` without race conditions or message loss.
5. **Multi-Port RBAC Ingress**: Dedicated TCP listener ports enforce role-based opcode filters (`observer`, `chat`, `operator`, `admin`), returning synchronous `RESP_CODE_DISABLED` (15) frames on unauthorized opcodes without passing them to the radio, and returning `RESP_CODE_ERR` (1) for upstream commands when radio is disconnected.
6. **Deterministic Verification Gate**: Complete automated unit and integration test suite passing with `go test -race ./...` (or `just test`) and binary compilation passing with `just build`.

---

## 2. Actionable Task Breakdown

### Phase 1.1: Wire Framing & Binary Codec (`internal/framing`)
- [x] **1.1.1 Frame Header Parsing & Encoding**: Implement reader and writer for MeshCore wire frames (`'<'` and `'>'` prefix + `uint16_le` length + payload).
- [x] **1.1.2 Buffer Protection & Bounds Checking**: Enforce frame size bounds (`MAX_FRAME_SIZE` 172 to 512 bytes) and minimum payload length (`len(payload) >= 1`) to eliminate slice bounds panics on `payload[0]`, handling split TCP segments and chunked reads deterministically.
- [x] **1.1.3 Table-Driven Framing Tests**: Exhaustive unit tests validating partial frame buffering, maximum size boundaries, and error detection on corrupted prefix bytes.

### Phase 1.2: Stateful Virtual Companion Radio & Simulator (`internal/mockradio` & `cmd/mock-radio`)
- [x] **1.2.1 Single-Socket TCP Listener, Concurrency & Eviction**: Implement standalone TCP listener accepting single active socket, binding each connection to a cancellable per-session context (canceled on `client.stop()` or `DisconnectActiveClient()`), guarding all outbound socket writes with a mutex (`writeMu sync.Mutex`), invoking `client.stop()` and incrementing `EvictedConnections` counter when competing connections arrive, and tracking negotiated protocol versions via `CMD_DEVICE_QUERY` (22).
- [x] **1.2.2 Decoupled Reader, Cancellable Streaming Worker & SRAM Queue**: Implement continuous non-blocking reader loop decoupled from a background cancellable contact streaming worker goroutine paced by `ContactStreamDelay`. On `CMD_GET_CONTACTS` (4), launch worker emitting `RESP_CODE_CONTACTS_START` (2), `RESP_CODE_CONTACT` (3), and `RESP_CODE_END_OF_CONTACTS` (4) via `writeMu`. If `CMD_APP_START` (1) arrives on reader loop while `_iter_started == true`, immediately cancel worker context, set `_iter_started = false`, atomically increment `AbortedStreams`, and return `RESP_CODE_SELF_INFO` (5). Model 256-entry volatile SRAM FIFO buffer with destructive pop on `CMD_SYNC_NEXT_MESSAGE` (10) returning V3 message frames (16/17) or `RESP_CODE_NO_MORE_MESSAGES` (10), and `CMD_SEND_*` (2/3) capture returning `RESP_CODE_SENT` (6).
- [x] **1.2.3 RF Event & Fault Injection Harness**: Programmatic API for injecting `PUSH_CODE_MSG_WAITING` (0x83), asynchronous mesh adverts (`PUSH_CODE_ADVERT` 0x80), telemetry, artificial response latency (`SetResponseDelay`), and forced client socket drops (`DisconnectActiveClient`). Support `QueueIncomingMessage` with both pre-formatted payloads (16/17) and helper parameters (`isChannel bool, body []byte`) with safe concurrent socket writes via `writeMu`.
- [x] **1.2.4 Standalone Simulator CLI (`cmd/mock-radio`)**: Interactive CLI binary with configurable listening port, contact fixture loading, and periodic advert/message ticker for live multi-client testing with real mobile apps and Home Assistant.

### Phase 1.3: Upstream Transport & Transaction Serializer (`internal/upstream`)
- [x] **1.3.1 Upstream TCP Client & Auto-Reconnect**: Manage resilient single-socket TCP connection to ESP32 companion radio (`:5000`) with exponential backoff reconnect logic.
- [x] **1.3.2 Radio Initialization Handshake & Virtualization Cache**: Dispatch `CMD_DEVICE_QUERY` (22) with target protocol version 3 and cache `RESP_CODE_DEVICE_INFO` (13); dispatch `CMD_APP_START` (1) and cache `RESP_CODE_SELF_INFO` (5). Intercept and virtualize downstream client calls to opcodes 1 and 22 from cache, never forwarding them upstream.
- [x] **1.3.3 FIFO Transaction Serializer & Disconnection Semantics**: Single-flight transaction queue holding upstream lock until synchronous response (`payload[0] < 0x80`) returns to requesting client. Return immediate `RESP_CODE_ERR` (1) for upstream-bound commands when transport is disconnected while virtualized commands remain operable.
- [x] **1.3.4 Streaming Response Coordinator & Drain-on-Disconnect**: Detect `CMD_GET_CONTACTS` (0x04) and extend transaction lock across `RESP_CODE_CONTACTS_START` (2) and intermediate `RESP_CODE_CONTACT` (3) frames until `RESP_CODE_END_OF_CONTACTS` (4), `RESP_CODE_ERR` (1), or `RESP_CODE_DISABLED` (15) terminates the stream. If downstream client disconnects mid-stream, continue reading and discarding residual frames from radio until `RESP_CODE_END_OF_CONTACTS` before dispatching the next queued transaction.
- [x] **1.3.5 Transaction Timeout & Error Synthesis**: Implement configurable per-command timer (default 5s, refreshed on streaming frames) with synthetic `RESP_CODE_ERR` (1) delivery on timeout.

### Phase 1.4: Virtual Message Ring Buffer & Persistent Cursors (`internal/buffer`)
- [x] **1.4.1 In-Memory Sliding Window & Disk Append Log**: Sliding window holding up to 5,000 active message frames in memory (under 1.5 MB RAM) backed by an on-disk append-only log (`messages.jsonl` or binary WAL) with monotonic sequence IDs and crash recovery.
- [x] **1.4.2 Atomic Compaction Without Offset Invalidation**: When storage capacity exceeds thresholds, atomically rewrite on-disk log from in-memory sliding window using temporary file and `os.Rename`, ensuring zero file offset invalidation and zero reader blocking.
- [x] **1.4.3 Mutex-Synchronized Persistent Cursors with Clamping**: Maintain independent thread-safe cursors per consumer group (`phone`, `ha`, `metrics`), clamp lagging cursors forward to oldest available sequence ID, and advance/persist cursor position to `cursors.json` only after successful socket transmission (advance-on-write).
- [x] **1.4.4 Autonomous Queue Harvester & Push Isolation**: Intercept physical radio `PUSH_CODE_MSG_WAITING` (0x83) internally without client broadcast. Trigger `CMD_SYNC_NEXT_MESSAGE` (10) draining loop until `RESP_CODE_NO_MORE_MESSAGES` (10). Once committed to ring buffer, synthesize and dispatch `PUSH_CODE_MSG_WAITING` (0x83) to connected clients whose cursor has unread items.
- [x] **1.4.5 Virtual Sync Interceptor**: Intercept downstream `CMD_SYNC_NEXT_MESSAGE` (10) requests, replay next unread frame from client's cursor, advance and persist cursor upon successful client write, and emit `RESP_CODE_NO_MORE_MESSAGES` (10) when caught up.

### Phase 1.5: Multi-Port RBAC Listeners & Broadcast Dispatcher (`internal/proxy`)
- [x] **1.5.1 Opcode Permission Evaluator**: Implement RBAC rule table mapping opcodes (`1..66`) to roles (`observer`, `chat`, `operator`, `admin`), marking `CMD_APP_START` (1), `CMD_SYNC_NEXT_MESSAGE` (10), and `CMD_DEVICE_QUERY` (22) as virtualized, and guarding `CMD_EXPORT_PRIVATE_KEY` (23) and `CMD_FACTORY_RESET` (51) behind explicit configuration flags.
- [x] **1.5.2 Ingress Port Listener**: Multi-port TCP server accepting concurrent connections across configured ports, binding each to an assigned role and cursor group.
- [x] **1.5.3 Opcode Rejection Responder**: Synthesize immediate `RESP_CODE_DISABLED` (15) reply frames for disallowed opcodes without touching upstream radio state.
- [x] **1.5.4 Push Frame Fan-Out**: Route asynchronous broadcast frames (`payload[0] >= 0x80 && payload[0] != 0x83`, such as adverts and telemetry) immediately to all connected downstream client sockets.
- [x] **1.5.5 Post-Handshake Sync Push**: Immediately after replying to a newly connected client's `CMD_APP_START` (1) with cached `RESP_CODE_SELF_INFO` (5), synthesize and transmit `PUSH_CODE_MSG_WAITING` (0x83) if unread messages exist in their cursor queue.

### Phase 1.6: Configuration, CLI Assembly & Multi-Client E2E Verification (`cmd/meshcore-proxy`)
- [x] **1.6.1 YAML Configuration Parser**: Parse configuration file using `gopkg.in/yaml.v3` (permitted minimal external dependency) specifying upstream radio endpoint, storage directory, and listener port mappings.
- [x] **1.6.2 CLI Application Assembly (`cmd/meshcore-proxy`)**: Wire subsystems into runnable server binary with graceful shutdown on SIGINT/SIGTERM.
- [x] **1.6.3 Comprehensive Multi-Client E2E Verification**: End-to-end integration tests using `internal/mockradio` covering:
  - Concurrent `phone` (`chat`), `ha` (`operator`), `metrics` (`observer`), and `admin` clients interacting simultaneously over distinct listener ports.
  - Independent cursor replay when `mockradio` emits `PUSH_CODE_MSG_WAITING` (0x83), asserting `mockradio` queue drains exactly once while both `phone` and `ha` receive all messages across reconnects and proxy restarts.
  - Mid-stream `CMD_APP_START` (1) from `phone` during slow `CMD_GET_CONTACTS` (4) stream to `ha`, asserting `mockradio.AbortedStreams == 0` due to proxy handshake virtualization.
  - Downstream client disconnect mid-`CMD_GET_CONTACTS` stream, asserting the proxy drains remaining contact frames from `mockradio` before running the next queued command.
  - RBAC enforcement on restricted ports, asserting immediate `RESP_CODE_DISABLED` (15) rejection frames without passing disallowed opcodes to `mockradio`.
- [x] **1.6.4 Verification Gate Execution**: Validate repository compliance using `just test` and `just build`.

---

## 3. Retrospective & Deliverables
* **Shipped Commit**: `8312e05`
* **Completed Date**: 2026-11-13
* **Key Wins & Deviations**: Delivered full foundational 1-to-N MeshCore protocol gateway with binary framing codec, stateful virtual companion radio test double and CLI simulator, single-flight FIFO upstream transaction serializer with protocol V3 pinning and drain-on-disconnect, disk-backed virtual message ring buffer with atomic compaction and persistent cursors, and multi-port RBAC ingress with zero external runtime dependencies beyond vendored YAML parsing. All verification gates and race detector suites passing cleanly.
