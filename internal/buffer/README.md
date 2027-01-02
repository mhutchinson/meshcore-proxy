# buffer

`internal/buffer` provides the in-memory sliding window, persistent disk-backed append log, atomic compaction, and thread-safe cursor tracking that virtualizes MeshCore's destructive offline message queue. It hosts the Autonomous Queue Harvester, which silently intercepts radio message waiting notifications to drain messages from physical radio SRAM into durable storage.

The package resolves the single-consumer limitation of MeshCore offline message storage (`CMD_SYNC_NEXT_MESSAGE`, opcode `10`), allowing multiple concurrent applications (such as Home Assistant and mobile devices) to independently ingest, acknowledge, and catch up on mesh message history without dropping frames or competing for queue head items.

### Non-Goals
- **No Upstream Connection Management**: Network socket lifecycle and transaction serialization belong to [`internal/upstream/`](../upstream/README.md).
- **No Opcode Privilege Enforcement**: Validating client roles and rejecting unauthorized commands belongs to [`internal/proxy/`](../proxy/README.md).

---

## 1. Design

### 1.1 In-Memory Sliding Window & Disk Append-Only Log
Incoming mesh messages are committed to an append-only log backed by an in-memory sliding window:
- **Monotonic Sequence IDs**: Each ingested message frame is assigned an incremental 64-bit sequence ID (`1, 2, 3...`) alongside an ingestion timestamp.
- **In-Memory Sliding Window**: Maintains up to 5,000 active entries in an in-memory ring slice. At the maximum frame size of 512 bytes, this sliding window requires under 1.5 megabytes of RAM while enabling sub-millisecond cursor lookups.
- **Append-Only Disk Log & Durability**: Newly harvested frames are immediately written and `fsync`-committed (`logFile.Sync()`) to an on-disk append log (`messages.jsonl`, with optional correlated `rx_log_hex,omitempty` metadata). On startup, the buffer reads the log line-by-line to repopulate the in-memory window, skipping any malformed line while recovering all subsequent valid entries and compacting the file if corruption or excess capacity was observed.
- **Amortized High-Water Compaction**: Rather than rewriting and `fsync`-ing the entire 5,000-entry JSONL file on every single message once capacity is reached, `AppendWithRXLogSeq` trims the in-memory sliding window on every append past `capacity` and triggers full on-disk snapshot compaction (`compactLocked`) at a 10% high-water mark (`capacity + max(capacity/10, 1)` entries appended since last compaction).
- **Ingested Message Opcode Set**: Stores direct messages (`RESP_CODE_CONTACT_MSG_RECV`, `7` and `RESP_CODE_CONTACT_MSG_RECV_V3`, `16`), channel broadcasts (`RESP_CODE_CHANNEL_MSG_RECV`, `8` and `RESP_CODE_CHANNEL_MSG_RECV_V3`, `17`), and raw channel data (`RESP_CODE_CHANNEL_DATA_RECV`, `27`).
- **RX Log Correlation & Outbound Echo Entries**: Before persisting a harvested message, the Harvester queries [`internal/pathspool/`](../pathspool/README.md) (`RXCorrelator`) to attach the matching `PUSH_CODE_LOG_RX_DATA` (`0x88`) frame in `MessageEntry.RXLogPayload` for offline replay. Opt-in outbound echo frames committed via `AppendEcho` carry `origin_cursor_group` (`omitempty` in `messages.jsonl`) and no `RXLogPayload`, allowing per-listener `EntryFilter` predicates (`HasUnreadFiltered`, `SyncNextEntryFiltered`) to suppress self-echoes and control DM vs channel echo visibility.

### 1.2 Atomic Compaction Without Offset Invalidation
When total recorded messages reach the high-water compaction threshold, the buffer executes atomic compaction:
1. Snapshots the active in-memory sliding window of the most recent `capacity` frames (default 5,000).
2. Writes the snapshot entries sequentially to a temporary file (`messages.tmp`) in the storage directory.
3. Calls `f.Sync()` and `f.Close()`, then issues an atomic file system rename (`os.Rename`) replacing `messages.jsonl` with `messages.tmp`.

**Zero Offset Invalidation Invariant**:
Because downstream readers query the in-memory sliding window using monotonic 64-bit sequence IDs rather than reading byte offsets from the open log file, compaction never invalidates file descriptors or blocks active reader iterations.

### 1.3 Mutex-Synchronized Persistent Cursors with Bidirectional Clamping
The buffer maintains named read positions per consumer group (such as `phone`, `ha`, and `metrics`), persisted in `cursors.json`:
- **Thread Safety & Per-Group Sync Locks**: All cursor reads and updates are serialized per `cursor_group` via dedicated group mutexes, and `b.mu` is always released before invoking socket write callbacks (`SyncNext` / `SyncNextEntry`) so a stalled client cannot block other cursor groups or `Append`.
- **Monotonic Cursors & Crash-Safe Persistence**: `SetCursor` enforces monotonic forward progress, and both `compactLocked` and `CursorManager` verify `Write`, `Sync`, and `Close` errors before calling `os.Rename`.
- **Lagging & Ahead Cursor Clamping Invariant**: If a consumer disconnects for an extended duration while messages exceed buffer capacity, its persisted cursor position will fall behind the oldest retained sequence ID (`cursor < oldest_seq_id - 1`), and the manager clamps it forward to `oldest_seq_id - 1`. Conversely, if `messages.jsonl` is truncated, deleted, or reset while `cursors.json` survives with `cursor > last_seq_id`, startup recovery clamps any ahead cursor down to `last_seq_id` and persists the correction so newly ingested messages never remain invisible.
- **Advance-on-Write & Deferred Monotonic Ack**: By default, `SyncNextEntryFiltered` supports `deferAck: true`, delivering an entry without committing `cursors.json` until the session commits monotonically via `AdvanceCursor(cursorGroup, seqID)` on the next valid client frame (at-least-once delivery across mid-sync disconnects). When `deferAck: false`, the cursor advances immediately after `writeFn` succeeds. When `SyncNextEntryFiltered` skips trailing ineligible entries (such as self-echoes) and reaches `RESP_CODE_NO_MORE_MESSAGES`, it advances the cursor past the skipped entries so the group never rescans them.

### 1.4 Autonomous Queue Harvester & Push Isolation
The Harvester runs as an autonomous background service triggered by radio alert events and periodic safety sweeps:

1. **Fair Interleaving via `UpstreamSubmitter`**:
   The Harvester interacts with the upstream transport through a minimal `UpstreamSubmitter` interface (`Execute(ctx context.Context, cmd []byte) ([]byte, error)`).
   Rather than locking the upstream radio channel for up to 256 messages at once, the Harvester submits each individual `CMD_SYNC_NEXT_MESSAGE` (`10`) request as a standard single-frame synchronous transaction. Because each sync request passes through the FIFO transaction serializer, downstream client commands (such as sending a text message `CMD_SEND_TXT_MSG` or channel configuration `CMD_SET_CHANNEL`) interleave fairly between harvested frames without unbounded delay.

2. **Single-Flight Coalescing Harvester Loop & Periodic Safety Sweep**:
   The Harvester coordinates executions using a single-flight coalescing loop driven by a 1-element buffered trigger channel, an atomic `dirty` flag, and a periodic sweep ticker (default 60 seconds, configurable via `WithSweepInterval`):
   - When a `PUSH_CODE_MSG_WAITING` (`0x83`) arrives from the radio, upon initial upstream connection, or when the periodic sweep timer fires, a trigger is sent to the Harvester.
   - If the Harvester is already actively draining the radio, subsequent triggers coalesce cleanly into a dirty flag, prompting an immediate re-check loop iteration upon completing the current cycle.
   - The Harvester continues draining while `Execute` returns a valid storeable message opcode (`IsStoreableMessage(opcode)`). It terminates the drain cycle cleanly upon `RESP_CODE_NO_MORE_MESSAGES` (`10`), `RESP_CODE_ERR` (`1`), any unexpected non-storeable opcode (logged with `slog.Warn` to prevent infinite loops), transport disconnection, or context cancellation.
   - Because `CMD_SYNC_NEXT_MESSAGE` destructively pops the radio SRAM queue before disk persistence, `AppendWithRXLogSeq` always appends the entry to the in-memory sliding window first so downstream clients can still read it; if the disk append or sync fails, the Harvester logs `slog.Error`, invokes the `WithOnStorageError` callback (wired to `meshcore_storage_errors_total`), and keeps the in-memory copy intact. A failed or partial append also forces a snapshot rewrite on the next append so a malformed line cannot linger.
   - **Opt-In Message Deduplication (`WithDedupWindow`)**: When enabled (`dedupWindow > 0`), `drainLoop` runs `correlator.MatchMessage(resp)` first (keeping `0x88` FIFO alignment intact) and then checks a bounded 512-entry TTL map keyed by normalized V1/V3 contact (`7`/`16`) or channel (`8`/`17`) metadata (excluding `snr_x4` and `path_len`). Duplicate deliveries within the window are skipped and counted via `meshcore_messages_deduplicated_total`.

3. **Batch Commit & Client Notification Callback**:
   Harvested message frames are committed incrementally to the in-memory sliding window and appended to disk storage. Once a batch completes or new messages are committed, the Harvester invokes a registered callback (`onMessagesHarvested func()`). The proxy engine uses this callback to synthesize and dispatch `PUSH_CODE_MSG_WAITING` (`0x83`) frames strictly to downstream clients whose cursors have unread entries.

| Phase | Trigger / Event | Action Taken | Concurrency & Safety Guarantee |
| :--- | :--- | :--- | :--- |
| **Alert Interception** | Radio emits `PUSH_CODE_MSG_WAITING` (`0x83`) | Intercept and consume internally; coalesce into trigger channel | Eliminates empty-buffer client sync race |
| **Draining Loop** | Harvester activated | Dispatch individual `CMD_SYNC_NEXT_MESSAGE` (`10`) frames via `UpstreamSubmitter` until `RESP_CODE_NO_MORE_MESSAGES` (`10`) | Fair FIFO interleaving with downstream client commands |
| **Durability Commit** | Submitter returns message frame | Append frame to memory ring and disk log with next sequence ID | Persists frames across process restarts |
| **Client Notification** | Commit completes | Invoke `onMessagesHarvested()`, synthesizing `PUSH_CODE_MSG_WAITING` (`0x83`) to clients with unread messages | Awakens client sync workflows safely |

### 1.5 Virtual Sync Interceptor
When a downstream client transmits `CMD_SYNC_NEXT_MESSAGE` (`10`):
1. The proxy intercepts the frame and prevents upstream transmission.
2. The buffer evaluates the client's assigned cursor. If an unread message exists, the next frame is formatted into a `>` wire packet, dispatched to the socket, and the cursor is incremented upon successful write.
3. If no unread frames remain for this cursor, the proxy immediately synthesizes a `RESP_CODE_NO_MORE_MESSAGES` (`10`) frame to the client.

---

## 2. Alternatives Considered

### 2.1 File Byte-Offset Tracking vs Monotonic Sequence IDs
- **Proposed**: Track cursor positions as raw byte offsets into `messages.jsonl`.
- **Rejection**: Log compaction alters byte offsets, requiring complex in-flight cursor translations that risk data corruption.
- **Chosen Design**: Monotonic 64-bit sequence IDs decoupled from disk file layout.

---

## 3. Verification Gate

```bash
go test -race ./internal/buffer/...
```
