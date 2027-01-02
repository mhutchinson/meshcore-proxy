# Agent Guidelines & Operating Contract: meshcore-proxy

> **Operating Contract for AI Agents**: This document establishes the working contract, architectural boundaries, and verification gates for autonomous coding agents contributing to `meshcore-proxy`.
> Canonical architecture, wire protocols, and invariants live in [docs/design.md](docs/design.md). Always consult canonical docs before proposing or implementing changes.

---

## 1. Documentation Sitemap & Reading Order

| Document | Purpose | What to Look For |
| :--- | :--- | :--- |
| **[README.md](README.md)** | User-facing documentation | Problem statement, ecosystem friction (`meshcore-ha` coexistence), listener port topology, and quickstart. |
| **[docs/design.md](docs/design.md)** | Canonical Type A Architecture | Wire framing (`<` and `>`), opcode classification, FIFO transaction serializer, virtual ring buffer replay, and RBAC matrix. |
| **[docs/protocol-packets.md](docs/protocol-packets.md)** | Complete Packet Reference | Exhaustive tables of all `CMD_*` (`1..66`), `RESP_CODE_*` (`0..29`), `PUSH_CODE_*` (`0x80..0x90`), and LoRa RF packet headers (`0x88`). |
| **[docs/milestones/milestone-01.md](docs/milestones/milestone-01.md)** | Milestone 1 Specification | Completed baseline work breakdown, acceptance criteria, and verification commands. |
| **[docs/milestones/milestone-02.md](docs/milestones/milestone-02.md)** | Milestone 2 Specification | Completed path spooling, `0x88` RX log correlation, `CMD_GET_ADVERT_PATH` (`42`) virtualization, and protocol completeness. |
| **[docs/milestones/milestone-03.md](docs/milestones/milestone-03.md)** | Milestone 3 Specification | Completed health telemetry, Prometheus observability, Loki structured logging, and multi-stage Docker packaging. |
| **[docs/milestones/milestone-04.md](docs/milestones/milestone-04.md)** | Milestone 4 Specification | Production reliability, handshake push filtering, strict config validation, WAL durability, harvester sweep, and RBAC hardening. |
| **[docs/milestones/milestone-05.md](docs/milestones/milestone-05.md)** | Milestone 5 Specification | Protocol UX and delivery hardening: opt-in outbound echo, deferred cursor ack, `0x82` unicast ACK routing, `CMD_GET_CHANNEL` caching, and deduplication. |
| **[internal/framing/README.md](internal/framing/README.md)** | Type B Framing Specification | Binary wire codec, length-prefixed frame parser and writer, buffer bounds enforcement, and partial read buffering. |
| **[internal/mockradio/README.md](internal/mockradio/README.md)** | Type B Mock Radio Specification | Stateful virtual companion radio, single-socket eviction, volatile SRAM queue, contact stream hazard emulation, and fault injection. |
| **[internal/pathspool/README.md](internal/pathspool/README.md)** | Type B Path Spool Specification | Over-the-air LoRa `0x88` packet decoder, persistent `paths.json` advert path cache, and FIFO RX log correlator. |
| **[internal/upstream/README.md](internal/upstream/README.md)** | Type B Upstream Specification | Single-socket TCP transport, handshake virtualization, single-flight FIFO transaction serializer, and stream draining. |
| **[internal/buffer/README.md](internal/buffer/README.md)** | Type B Ring Buffer Specification | In-memory sliding window, disk-backed append log, atomic compaction without offset invalidation, persistent cursors, and queue harvesting. |
| **[internal/proxy/README.md](internal/proxy/README.md)** | Type B Proxy Engine Specification | Multi-port TCP listeners, RBAC opcode evaluator, push broadcast fan-out, and synthetic response dispatch. |
| **[internal/metrics/README.md](internal/metrics/README.md)** | Type B Metrics & Logging Spec | Zero-dependency Prometheus `/metrics` exposition, `/healthz` and `/readyz` endpoints, and Loki-compatible `log/slog` formatting. |
| **[justfile](justfile)** | Workflow recipes | Standard recipes for testing (`just test`), race checks (`just test-race`), building (`just build`), and Nix flake checks (`just check`). |

---

## 2. Hard Architectural Invariants Checklist

Before writing code or tests, verify your implementation against these strict invariants (defined in [docs/design.md](docs/design.md)):

* [ ] **Strict Wire Framing Fidelity:**
  Every frame from client to proxy starts with `'<'` (`0x3c`) followed by a 2-byte little-endian length. Every frame from radio to client starts with `'>'` (`0x3e`) followed by a 2-byte little-endian length. Never strip or mutate inner payload bytes unless explicitly virtualizing opcodes (such as `CMD_SYNC_NEXT_MESSAGE`, `CMD_APP_START`, and `CMD_DEVICE_QUERY`). Framing parsers must reject payloads with length < 1 byte (`len(payload) >= 1`) to eliminate slice bounds panics during opcode routing.
* [ ] **Single-Transaction Upstream Lock:**
  Only one downstream client may execute a synchronous command against the upstream radio at any given moment. All subsequent commands queue in FIFO order. If the upstream radio link is disconnected, upstream-bound commands fail immediately with `RESP_CODE_ERR` (`1`), while local virtualized commands remain operable.
* [ ] **Multi-Frame Stream Integrity & Drain-on-Disconnect:**
  Streaming commands such as `CMD_GET_CONTACTS` (`0x04`) hold the upstream lock across all received `RESP_CODE_CONTACT` (`3`) frames until a terminal frame arrives: `RESP_CODE_END_OF_CONTACTS` (`4`), `RESP_CODE_ERR` (`1`), or `RESP_CODE_DISABLED` (`15`) (or timeout/EOF). Interleaved commands (especially `CMD_APP_START`) must never be dispatched while streaming. If the initiating downstream client disconnects mid-stream, the upstream transaction serializer must continue draining and discarding incoming `RESP_CODE_CONTACT` frames from the radio until `RESP_CODE_END_OF_CONTACTS` arrives before dispatching the next queued command.
* [ ] **Handshake Virtualization & Protocol V3 Pinning:**
  On upstream connection or reconnection, the proxy issues `CMD_DEVICE_QUERY` (`22`) with target protocol version 3 and caches `RESP_CODE_DEVICE_INFO` (`13`), followed by `CMD_APP_START` (`1`) and caches `RESP_CODE_SELF_INFO` (`5`). Downstream client `CMD_DEVICE_QUERY` (`22`) and `CMD_APP_START` (`1`) commands are virtualized directly from cache and never forwarded upstream, preventing radio iteration resets (`_iter_started = false`) and protocol version downgrades. Immediately after replying to a client's `CMD_APP_START` (`1`) with cached `RESP_CODE_SELF_INFO` (`5`), if that client's cursor has unread messages, the proxy synthesizes `PUSH_CODE_MSG_WAITING` (`0x83`) directly to that client.
* [ ] **Virtual Message Ring Buffer Isolation & Atomic Compaction:**
  `CMD_SYNC_NEXT_MESSAGE` (`10`) must **never** be forwarded to the physical radio when requested by downstream clients. The proxy actively drains the physical radio offline queue into its virtual ring buffer and serves downstream clients strictly from their independent named cursor positions. The ring buffer maintains an in-memory sliding window of up to 5,000 entries backed by an on-disk append-only log with atomic snapshot rewrite on compaction without invalidating file offsets. Cursors are mutex-synchronized, lagging cursors are clamped forward to the oldest retained sequence ID, and cursors advance and persist only after successful transmission to the client socket.
* [ ] **Push Code Isolation & Queue Harvester:**
  Raw `PUSH_CODE_MSG_WAITING` (`0x83`) frames arriving from the radio must **never** be transparently broadcast to downstream clients. The proxy intercepts `PUSH_CODE_MSG_WAITING` internally to trigger the Autonomous Queue Harvester (`CMD_SYNC_NEXT_MESSAGE` loop). Only after new messages are committed to the virtual ring buffer does the proxy synthesize and dispatch `PUSH_CODE_MSG_WAITING` (`0x83`) to downstream clients whose cursors have unread messages. Similarly, `PUSH_CODE_SEND_CONFIRMED` (`0x82`) frames are unicast-routed by `ack_crc` strictly to the originating live `CMD_SEND_TXT_MSG` session, dropping orphaned confirmations rather than broadcasting them to `observer` or unrelated sessions. All other asynchronous push frames (`payload[0] >= 0x80`, excluding `0x83` and `0x82`) are transparently fanned out immediately to all active downstream clients.
* [ ] **Multi-Port RBAC Enforcement:**
  Role restrictions are enforced strictly at listener ingress. If a client sends an unauthorized opcode on a restricted port (e.g., `CMD_SET_CHANNEL` on an `observer` or `chat` port), the proxy immediately returns a synchronous rejection frame containing `[RESP_CODE_DISABLED (15)]` without passing the frame upstream.
* [ ] **Minimal External Dependencies:**
  Core framing, concurrency, networking, and WAL/ring-buffer storage use standard library primitives (`net`, `sync`, `io`, `encoding/binary`, `encoding/json`, `log/slog`), while well-vetted minimal libraries such as `gopkg.in/yaml.v3` for YAML configuration are explicitly permitted.
* [ ] **Documentation Invariant:**
  Never use LaTeX or prose em-dashes (`—`) in markdown documentation. Use colons, parentheses, commas, or semicolons instead.

---

## 3. Git Workflow & Contributions

* **Upstream Repository**: `https://github.com/mhutchinson/meshcore-proxy`
* **Pull Requests**: Open feature or bugfix branches and submit standard GitHub Pull Requests against `main`. Keep commits atomic and scoped to a single cohesive change.
* **Pre-Commit Verification**: Run `just ci` locally before pushing or opening a PR.

---

## 4. Pre-Commit Quality Gate

Before declaring any task or milestone complete, verify:

```bash
just ci
```

This runs `go mod tidy -diff`, `just lint`, `just test-race`, `just build`, and `just check` (`nix flake check`). Exit code must be `0` with zero warnings.
