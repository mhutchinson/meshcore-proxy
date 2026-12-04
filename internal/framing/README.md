# framing

`internal/framing` provides the binary wire codec, stream parser, and buffer bounds enforcement for the length-prefixed MeshCore companion radio protocol. It serves as the foundational data marshaling layer for both downstream TCP client sessions and the upstream radio transport, translating unstructured TCP byte streams into discrete, verified protocol frames without heap fragmentation.

The package eliminates stream boundary ambiguity, prevents memory exhaustion from malformed or oversized payloads, and guarantees that downstream packet dispatchers never encounter slice bounds panics on zero-length frames.

### Non-Goals
- **No Opcode Validation or RBAC Routing**: This package does not evaluate whether an opcode is permitted for a given client role; privilege enforcement belongs strictly to [`internal/proxy/`](../proxy/README.md).
- **No Connection Management or Socket I/O**: This package operates on generic byte streams and buffers; it does not manage network sockets, backoff loops, or reconnection logic, which belong to [`internal/upstream/`](../upstream/README.md) and [`internal/proxy/`](../proxy/README.md).

---

## 1. Design

### 1.1 Wire Frame Anatomy & Binary Layout
All MeshCore protocol frames adhere to a strict 3-byte header followed by variable payload bytes:

| Offset | Field Name | Width | Format | Description |
| :--- | :--- | :--- | :--- | :--- |
| `0` | Direction Prefix | 1 byte | Byte literal | `'<'` (`0x3c`) for client-to-radio commands; `'>'` (`0x3e`) for radio-to-client responses and pushes. |
| `1..2` | Payload Length | 2 bytes | `uint16` little-endian | Explicit length of subsequent payload in bytes (`1..512`). |
| `3..N+2` | Payload Data | `N` bytes | Binary slice | Raw frame content. First byte (`payload[0]`) specifies the opcode. |

**Frame Size & Content Invariants**:
- **Minimum Payload Bound (`N >= 1`)**: Framing parsers reject zero-length payloads as fatal framing errors. Every valid MeshCore transmission requires at least an opcode byte. Permitting 0-byte payloads would cause panics when downstream routing layers inspect `payload[0]` for classification.
- **Maximum Payload Bound (`N <= 512`)**: Physical radio firmware uses a 172-byte buffer (`MAX_FRAME_SIZE`). The proxy caps allowable payload length at 512 bytes. If an incoming length header exceeds 512 bytes, the parser terminates the stream immediately to prevent memory exhaustion from hostile or desynchronized streams.

### 1.2 Stream Parsing, Split TCP Buffering & Resynchronization
TCP provides a continuous byte stream without application-level message boundaries. Frames may arrive fragmented across multiple socket reads, or multiple frames may arrive coalesced in a single read buffer.

The parser tracks stream state across three sequential phases:
1. **Prefix Scan**: Locates the direction prefix (`'<'` or `'>'`). If unexpected bytes precede the prefix, the parser advances through the buffer, discarding corrupted bytes until a valid prefix is aligned.
2. **Header Ingestion**: Accumulates the 2-byte little-endian length. If fewer than 2 length bytes are available, the parser preserves the partial segment and awaits further socket reads.
3. **Payload Accumulation**: Reads exactly `N` payload bytes into a dedicated buffer. The completed frame is dispatched only when all `N` bytes are present.

### 1.3 Memory Efficiency & Zero-Copy Forwarding
To ensure high throughput and bounded memory usage under continuous mesh traffic:
- **Dedicated Framing Buffers**: Each client connection maintains an internal 512-byte scratch buffer, bounding framing memory to constant space per active socket.
- **Zero-Copy Broadcast Payloads**: Parsed asynchronous push payloads (`0x80..0xFF`) are treated as immutable byte slices and shared across downstream client transmission channels without duplicate heap allocations.

---

## 2. Alternatives Considered

### 2.1 Unbounded Dynamic Buffering vs Fixed 512-Byte Bound
- **Proposed**: Dynamically allocate buffers sized to incoming `uint16` length headers up to 65,535 bytes.
- **Rejection**: Vulnerable to heap exhaustion attacks where a malfunctioning or adversarial client sends corrupted `0xFFFF` length headers, forcing large allocations.
- **Chosen Design**: Strict 512-byte maximum bound rejected at header ingestion time before allocating payload space.

---

## 3. Verification Gate

```bash
go test -race ./internal/framing/...
```
