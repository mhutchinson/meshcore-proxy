# meshcore-proxy

**Share one Wi-Fi [MeshCore](https://meshcore.co.uk) companion radio across your phones, tablets, smart home, and other TCP clients at the same time, without extra radios, extra antennas, or missed messages.**

---

## The Problem

If you have a well-placed outdoor antenna and a Wi-Fi MeshCore companion radio, you naturally want to use it from more than one place. Out of the box, however, a MeshCore companion radio has a few frustrating limits:

1. **Only one app can connect at a time.**
   If [Home Assistant (`meshcore-ha`)](https://github.com/meshcore-dev/meshcore-ha) or a bridge is connected to your radio over Wi-Fi, opening the MeshCore app on your phone immediately kicks it offline.
2. **Messages are first-come, first-served.**
   Once one app downloads incoming messages from the radio, they are cleared from the radio's memory. If Home Assistant picks up a message while your phone is asleep, your phone never sees it. Until now, people either had to turn off message receiving in Home Assistant or buy a second radio and put up a second antenna.
3. **Devices trip over each other.**
   Two apps connecting or loading your contact list at the same time can interrupt each other mid-sync.

---

## The Solution

`meshcore-proxy` is a lightweight helper that runs on a Raspberry Pi, NAS, home server, or always-on PC on your home network. It stays connected to your single MeshCore radio and lets all of your TCP apps share it cleanly.

```
+-----------------------------+      +-----------------------------+      +-----------------------------+
| Phone / Tablet Apps         |      | Home Assistant              |      | Dashboards / Bridges / TUI  |
| Connects to :5000           |      | Connects to :5001           |      | Connects to :5002           |
+--------------+--------------+      +--------------+--------------+      +--------------+--------------+
               |                                    |                                    |
               +------------------------------------+------------------------------------+
                                                    |
                                                    v
                                    +-------------------------------+
                                    |        meshcore-proxy         |
                                    |  - Shares one radio cleanly   |
                                    |  - Saves message history      |
                                    |  - Separate ports & access    |
                                    +---------------+---------------+
                                                    | (Single Wi-Fi / TCP connection)
                                                    v
                                    +-------------------------------+
                                    |  Your MeshCore Radio (:5000)  |
                                    |  + One Great Antenna          |
                                    +-------------------------------+
```

### What Can Share the Same Radio?
Any MeshCore client that supports connecting over **Wi-Fi / TCP (`IP:port`)**:
* **Official MeshCore mobile apps** on [Android (Google Play)](https://play.google.com/store/apps/details?id=net.liamcottle.meshcore) and [iPhone / iPad (App Store)](https://apps.apple.com/app/meshcore/id6736569107): connect multiple phones or tablets at once
* **[Home Assistant (`meshcore-ha`)](https://github.com/meshcore-dev/meshcore-ha)** for home automations, notifications, and live maps
* **Bridges, TUIs, and monitoring tools**, such as [meshcore-mqtt](https://github.com/ipnet-mesh/meshcore-mqtt), terminal clients, or Prometheus/Grafana dashboards

*(Note: The browser-based MeshCore web client only supports Bluetooth and USB serial (browsers cannot open raw TCP sockets to an IP address), so it cannot connect through a TCP proxy.)*

### Why This Matters
* **One radio, one antenna.** Put your effort into a single good outdoor antenna and radio instead of juggling duplicate hardware and coax runs.
* **No missed messages.** `meshcore-proxy` saves incoming mesh messages to disk (5,000 messages by default) and keeps track of where each app left off. If your phone is offline for hours, it catches up on every message as soon as you open the app, without taking anything away from Home Assistant.
* **Zero disconnect fights.** Open your phone app, check your tablet, and keep Home Assistant running 24/7 without any of them kicking the others off.
* **Safe separation by port.** Give phones everyday chat access on port `5000`, Home Assistant operator access on port `5001`, read-only monitors port `5002`, and keep sensitive radio admin controls (like rebooting or factory-resetting) tucked away on a local-only admin port (`5003`).

*(Note: Wi-Fi / TCP companion radios are supported today; direct USB serial connections and a native Home Assistant Add-on are on the roadmap below.)*

---

## Quickstart

Pick whichever install method suits your setup best. In all cases, you only need to change one setting in `config.yaml`: put your MeshCore radio's local IP address (for example `192.168.1.50:5000`) under `upstream.address`.

### 1. Docker Compose (Easiest on a NAS, Pi, or Home Server)
```bash
curl -fsSLO https://raw.githubusercontent.com/mhutchinson/meshcore-proxy/main/docker-compose.yml
curl -fsSL https://raw.githubusercontent.com/mhutchinson/meshcore-proxy/main/config.example.yaml -o config.yaml
# Edit upstream.address in config.yaml to point at your MeshCore radio IP:5000
docker compose up -d
```

Or run directly from the published GHCR image (`linux/amd64` and `linux/arm64`):
```bash
docker run -d --name meshcore-proxy --restart unless-stopped \
  -p 5000:5000 -p 5001:5001 -p 5002:5002 -p 127.0.0.1:5003:5003 -p 9091:9091 \
  -v "$(pwd)/config.yaml:/etc/meshcore-proxy/config.yaml:ro" \
  -v meshcore-data:/data \
  ghcr.io/mhutchinson/meshcore-proxy:latest
```

State (`messages.jsonl`, `cursors.json`, `paths.json`) lives in the `meshcore-data` named volume, which is writable by the non-root container user (UID `10001`). If you switch to a host bind mount instead, run `sudo chown 10001:10001 ./data` first or the proxy will fail to start.

The `admin` listener binds `0.0.0.0:5003` inside the container, and `docker-compose.yml` publishes it only on the host's `127.0.0.1`. If you change `metrics.bind` away from port `9091` (or disable metrics), also override the image `HEALTHCHECK`, which probes `http://127.0.0.1:9091/healthz`.

### 2. Pre-Built Release Binaries
Download static binaries (`linux/amd64`, `linux/arm64`, `linux/armv7`, `darwin/amd64`, `darwin/arm64`) and `checksums.txt` from [GitHub Releases](https://github.com/mhutchinson/meshcore-proxy/releases):
```bash
meshcore-proxy --version
meshcore-proxy --config config.yaml
```

### 3. Nix Flakes
```bash
nix run github:mhutchinson/meshcore-proxy -- --config config.yaml
```

### 4. Go Install
```bash
go install github.com/mhutchinson/meshcore-proxy/cmd/meshcore-proxy@latest
meshcore-proxy --config config.yaml
```

---

## Configuration Example

```yaml
upstream:
  type: tcp # only "tcp" is supported today
  address: "192.168.1.50:5000"
  reconnect_delay: 2s
  command_timeout: 5s

storage:
  # Use "/data" inside Docker, or a host path like "/var/lib/meshcore-proxy" when running natively.
  dir: "/data"
  ring_buffer_capacity: 5000
  # Optional received message deduplication window (e.g. "30s"). Default "0s" (disabled).
  # dedup_window: "0s"

logging:
  level: "info"   # debug, info, warn, error
  format: "json"  # json or text

metrics:
  bind: "0.0.0.0:9091" # optional; exposes /metrics, /healthz, and /readyz

listeners:
  - name: "phone-chat"
    role: "chat"
    bind: "0.0.0.0:5000"
    cursor_group: "phone"
    replay_rx_log_on_sync: true
    echo_outbound: "none"       # "none" (default), "channels", or "all"
    deferred_cursor_ack: true   # true (default) for at-least-once sync; false for advance-on-write

  - name: "home-assistant"
    role: "operator"
    bind: "0.0.0.0:5001"
    cursor_group: "ha"
    replay_rx_log_on_sync: true

  - name: "metrics-observer"
    role: "observer"
    bind: "0.0.0.0:5002"
    cursor_group: "metrics"

  # In Docker, bind 0.0.0.0 here: docker-compose.yml publishes the port on the host's 127.0.0.1 only.
  # Running natively, prefer bind: "127.0.0.1:5003".
  - name: "local-admin"
    role: "admin"
    bind: "0.0.0.0:5003"
    allow_private_key_export: false
    allow_factory_reset: false
```

*(Tip: Give each device or app its own listener entry with its own `cursor_group` so each one gets its own complete copy of incoming messages. For example, if you have two phones, add a second `chat` listener on port `5004` with `cursor_group: "phone-2"`. Set `echo_outbound` to `"channels"` or `"all"` if you want listeners to see messages sent from other cursor groups, and set `storage.dedup_window` (for example `"30s"`) to suppress duplicate RF deliveries.)*

---

## Home Assistant (`meshcore-ha`) & Mobile Client Setup

Point `meshcore-ha` (`v3.0.5+`) at the **`operator`** listener (default `:5001`) and MeshCore mobile apps at **`chat`** (default `:5000`) for shared/guest messaging, or a guarded **`admin`** listener (`allow_private_key_export: false`, `allow_factory_reset: false`) for your primary owner phone if you create channels or change radio settings from the app. Both keep independent message history (`ha` and `phone`) and can safely enable incoming message sync at the same time. See [Troubleshooting & Gotchas](#troubleshooting--gotchas) below for expected log messages, mobile channel spinners, and Home Assistant recorder tuning.

---

## Tested Firmware & Clients Log

This is not a formal compatibility matrix, just a running log of the exact MeshCore firmware and hardware this proxy is actually run against day-to-day. If your radio firmware is much older or much newer than the latest entry below, treat it as uncharted waters (and feel free to open an issue if protocol changes break anything).

| Date | `meshcore-proxy` | Radio Hardware | MeshCore Firmware | Clients Verified |
| :--- | :--- | :--- | :--- | :--- |
| 2026-11-23 | `v0.1.0` | Seeed Studio XIAO ESP32-S3 + Wio-SX1262 (`companion_radio_wifi`) | `v1.18.0-81dbae5` (protocol v14) | MeshCore mobile app (Android/iOS), `meshcore-ha` `v3.0.5` |
| 2026-12-31 | `v0.2.0-rc1` | Seeed Studio XIAO ESP32-S3 + Wio-SX1262 (`companion_radio_wifi`) | `v1.18.0-81dbae5` (protocol v14) | MeshCore mobile app (Android/iOS), `meshcore-ha` `v3.0.5` |

**Live Soak (`v0.2.0-rc1`)**: Verified over a continuous 37h+ soak against a physical ESP32 companion radio with concurrent `meshcore-ha` and mobile clients (`0` restarts, `0` storage errors, `12` upstream Wi-Fi reconnects recovered in ~2.5s, `912` cached advert paths, `200` channel cache hits, and flat ~10.6 MiB RAM usage).

---

## How It Works Under the Hood (Technical Details)

For developers, integrators, and power users who want to understand the wire-level behavior:

### Why MeshCore Firmware Has These Limits
1. **Single-Client TCP Socket**: In MeshCore's ESP32 `SerialWifiInterface.cpp`, accepting a new TCP client on port 5000 calls `client.stop()` on any existing socket before assigning the new one.
2. **Volatile SRAM Queue & Destructive Popping**: Incoming messages live in a 256-entry SRAM ring (`OFFLINE_QUEUE_SIZE=256`). `CMD_SYNC_NEXT_MESSAGE` (`0x0A`) pops each frame destructively.
3. **Interleaved Handshake Resets**: `CMD_APP_START` (`0x01`) resets `_iter_started = false` in `MyMesh.cpp`, aborting any active `CMD_GET_CONTACTS` (`0x04`) stream mid-flight.

### Core Proxy Mechanisms
1. **Protocol-Faithful Wire Multiplexing**: Preserves MeshCore's 3-byte framed protocol (`<` App -> Radio, `>` Radio -> App) byte-for-byte. Synchronous replies (`0x00..0x7F`) route strictly to the requesting client. Raw `PUSH_CODE_MSG_WAITING` (`0x83`) alerts are intercepted by the harvester, with synthesized notifications dispatched post-commit only to clients with eligible unread messages. `PUSH_CODE_SEND_CONFIRMED` (`0x82`) delivery ACKs are matched by `ack_crc` from `RESP_CODE_SENT` (`6`) and unicast strictly to the originating live `CMD_SEND_TXT_MSG` (`2`) session, dropping orphaned confirmations instead of broadcasting them to `observer` or unrelated sessions. All other asynchronous pushes (`0x80..0xFF`) broadcast to connected clients.
2. **Upstream Transaction Serializer**: Serializes upstream commands through a strict FIFO queue (default timeout: 5s). Multi-frame streams like `CMD_GET_CONTACTS` hold the lock until `RESP_CODE_END_OF_CONTACTS`, draining residual frames if a client disconnects mid-stream.
3. **Handshake Virtualization, Protocol V3 Pinning & Channel Read Cache**: Caches `CMD_DEVICE_QUERY` (`22`) and `CMD_APP_START` (`1`) on startup and serves all downstream handshakes from cache, eliminating `_iter_started` resets and protocol version downgrades. Also probes and caches `CMD_GET_CHANNEL` (`31`) (`RESP_CODE_CHANNEL_INFO` `18`) payloads in memory on startup and reconnect, serving post-RBAC cache hits to `chat`, `operator`, and `admin` clients (`observer` still receives `RESP_CODE_DISABLED` `15`), updating on `CMD_SET_CHANNEL` (`32`), and clearing/re-probing on `CMD_FACTORY_RESET` (`51`).
4. **Virtual Message Replay Queue, Deferred Cursors, Outbound Echo & Dedup**: Harvests the radio's offline queue into an `fsync`-backed on-disk ring buffer (`messages.jsonl`, default 5,000 messages) with monotonic sequence IDs and per-`cursor_group` persistent cursors (`cursors.json`). By default (`deferred_cursor_ack: true`), delivered entries stay uncommitted until the client sends its next valid frame for at-least-once delivery across mid-sync disconnects (set `deferred_cursor_ack: false` for immediate advance-on-write). Listeners can opt into cross-client outbound echoes via `echo_outbound` (`none` default, `channels`, or `all`), synthesizing `RESP_CODE_CHANNEL_MSG_RECV_V3` (`17`) and plain-text (`txt_type == 0`) `RESP_CODE_CONTACT_MSG_RECV_V3` (`16`) frames while suppressing self-echoes via `origin_cursor_group`. Setting `storage.dedup_window` (default `"0s"`, disabled) enables a bounded 512-entry Harvester TTL cache after `0x88` RX correlation, normalizing V1/V3 contact and channel frames to suppress duplicate RF deliveries.
5. **Multi-Port Role-Based Access Control (RBAC)**:

| Listener Role | Default Port | Permitted Opcodes | Typical Consumer |
| :--- | :--- | :--- | :--- |
| **`chat`** | `:5000` | Read-only opcodes + channel info (`CMD_GET_CHANNEL`) + Text messaging & discovery (`CMD_SEND_TXT_MSG`, `CMD_SEND_CHANNEL_TXT_MSG`, `CMD_SEND_SELF_ADVERT`) | MeshCore Mobile / TCP Chat Apps |
| **`operator`**| `:5001` | `chat` opcodes + Contact & time synchronization (`CMD_SET_DEVICE_TIME`, `CMD_ADD_UPDATE_CONTACT`, `CMD_SET_CHANNEL`) | Home Assistant (`meshcore-ha`) |
| **`observer`**| `:5002` | Strictly read-only opcodes that do not expose secrets (`CMD_GET_CONTACTS`, `CMD_SYNC_NEXT_MESSAGE`, `CMD_GET_STATS`); `CMD_GET_CHANNEL` is excluded because it returns channel PSKs | Metrics Exporters & Dashboards |
| **`admin`** | `:5003` | Full access (`1..66`), with private key export and factory reset guarded by explicit opt-in | Configuration & Maintenance Tools |

Disallowed opcodes on restricted ports receive an immediate synchronous rejection frame (`RESP_CODE_DISABLED` `15`) without touching the upstream radio.

### Security Model & Operational Notes
* **No authentication or TLS.** Privilege is determined solely by which port a client connects to. Run `meshcore-proxy` on a trusted LAN or behind a firewall, bind `operator`/`admin` ports to loopback or a private interface, and never expose any listener to the internet. The `admin` role can reboot the radio, import keys, and set the device PIN.
* **Cursor groups are per listener, not per client.** Two clients connected to the same port (same `cursor_group`) share one read cursor and will split incoming messages between them. Give each consumer (phone, Home Assistant, exporter) its own listener. A brand-new cursor group starts at the beginning of retained history and replays up to `ring_buffer_capacity` messages on its first sync.
* **Strict configuration.** Unknown YAML keys, unsupported `upstream.type`, duplicate listener names or binds, unknown roles, and an empty `listeners:` list are fatal at startup rather than silently ignored.
* **Durability.** Harvested messages are `fsync`-ed to `messages.jsonl` before the proxy considers them stored. Disk failures are logged at `error` level and counted in `meshcore_storage_errors_total`; the message remains readable from memory until restart. Alert on that counter.
* **Safety sweep.** Besides `PUSH_CODE_MSG_WAITING` pushes and reconnects, the radio queue is polled every 60 seconds so a missed push cannot strand messages on the radio.

---

## Verify in 60 Seconds

### Against a Live Instance
Once running, verify liveness, upstream radio readiness, and Prometheus metrics on port `9091`:
```bash
# Always 200 OK once listeners and HTTP server are bound
curl -s http://127.0.0.1:9091/healthz

# 200 OK when connected to the ESP32 companion radio, 503 Service Unavailable when disconnected
curl -i http://127.0.0.1:9091/readyz

# Prometheus metrics exposition
curl -s http://127.0.0.1:9091/metrics | grep '^meshcore_'
```

### Zero-Hardware Local Simulation (`mock-radio`)
Test multi-client failover, contact streaming, and offline message replay locally without a physical ESP32:
```bash
# Terminal 1: start the virtual companion radio on 127.0.0.1:5000 with periodic adverts & messages
just run-mock --listen 127.0.0.1:5000 --advert-interval 10s --msg-interval 15s

# Terminal 2: point config.yaml upstream.address to 127.0.0.1:5000 (and proxy listeners to 5100..5103)
just run --config config.yaml
```

### Key Prometheus Metrics
| Metric | Type | Description |
| :--- | :--- | :--- |
| `meshcore_upstream_connected` | Gauge | `1` when connected to the physical radio, `0` when reconnecting |
| `meshcore_upstream_reconnects_total` | Counter | Total upstream radio reconnection attempts |
| `meshcore_upstream_commands_total{opcode,status}` | Counter | Upstream commands by decimal opcode and status (`ok`, `err`, `timeout`) |
| `meshcore_downstream_active_sessions{listener,role}` | Gauge | Active client TCP connections per listener |
| `meshcore_downstream_disconnects_total{listener,reason}` | Counter | Client disconnects by reason (`eof`, `read_error`, `write_timeout`, `write_error`, `push_queue_overflow`, `shutdown`) |
| `meshcore_downstream_commands_total{listener,role,action}` | Counter | Downstream commands by RBAC decision (`permit`, `virtualize`, `deny`) |
| `meshcore_ring_buffer_size` / `meshcore_cursor_unread_messages{cursor_group}` | Gauge | Retained message count and per-consumer unread lag |
| `meshcore_harvested_messages_total{type}` | Counter | Offline messages harvested from radio SRAM by type (`direct`, `channel`) |
| `meshcore_rf_channel_packets_total{status}` | Counter | Over-the-air `GRP_TXT`/`GRP_DATA` packets classified by `known` vs `unknown` channel hash |
| `meshcore_rf_distinct_channel_hashes{status}` | Gauge | Distinct observed 1-byte channel hashes since startup (`known` vs `unknown`) |
| `meshcore_path_store_contacts` / `meshcore_advert_path_queries_total{result}` | Gauge / Counter | Cached advert paths in `paths.json` and `CMD_GET_ADVERT_PATH` cache hit/miss counts |
| `meshcore_outbound_echoes_total{kind}` | Counter | Synthesized outbound message echoes committed to the ring buffer (`channel`, `dm`) |
| `meshcore_send_acks_total{outcome}` | Counter | `PUSH_CODE_SEND_CONFIRMED` (`0x82`) delivery ACKs by routing outcome (`routed`, `orphaned`) |
| `meshcore_channel_cache_hits_total` | Counter | `CMD_GET_CHANNEL` (`31`) requests served from the upstream channel cache |
| `meshcore_messages_deduplicated_total` | Counter | Duplicate received messages suppressed by the Harvester `dedup_window` |
| `meshcore_storage_errors_total` | Counter | Disk persistence errors (alert on any non-zero increase) |

Import the ready-to-use Grafana dashboard from [deploy/grafana/meshcore-proxy-dashboard.json](deploy/grafana/meshcore-proxy-dashboard.json) to visualize link health, channel hash discovery, harvested messages, client cursors, RBAC activity, and radio command latency.

---

## Troubleshooting & Gotchas

### 1. Mobile app spins forever when creating or joining a channel (`opcode 32`)
* **Symptom**: Adding or editing a group channel in the MeshCore mobile app hangs with an infinite spinner.
* **Why**: The `chat` role blocks `CMD_SET_CHANNEL` (`32`) and returns `RESP_CODE_DISABLED` (`15`), and current MeshCore mobile apps spin indefinitely instead of surfacing that rejection.
* **Fix**: Choose the listener role that matches the device's trust level:
  * **`chat`**: Guest or shared phones (send/read messages and read channels, no channel/radio mutations).
  * **`operator`**: Home Assistant (`meshcore-ha`) or trusted devices that manage contacts and channels (`CMD_SET_CHANNEL`).
  * **`admin`** (with `allow_private_key_export: false` and `allow_factory_reset: false`): Personal owner phone if you want full channel, contact, and flood-scope management directly from the app.

### 2. Benign `rbac command denied` log warnings (`opcode 38`, `opcode 54`)
* **How to diagnose unexpected client behavior**: Search proxy logs for `"rbac command denied"` and match the numeric `opcode` against [docs/protocol-packets.md](docs/protocol-packets.md) to see whether a feature is intentionally blocked by that listener's role.
* **Common harmless denials**:
  * `opcode=38` (`CMD_SET_OTHER_PARAMS`) on `operator`: `meshcore-ha` attempts to update radio-wide telemetry/auto-add parameters once at startup. `operator` rejects it with `RESP_CODE_DISABLED` (`15`) to keep device-wide settings isolated to `admin`; `meshcore-ha` logs a non-fatal warning and continues normally.
  * `opcode=54` (`CMD_SET_FLOOD_SCOPE_KEY`) on `chat` or `operator`: Mobile apps may send flood scope key overrides during session setup. The proxy returns `RESP_CODE_DISABLED` (`15`) without affecting normal messaging.

### 3. `CMD_SET_DEVICE_TIME` (`opcode 6`) returning `RESP_CODE_ERR`
* **Why**: MeshCore firmware rejects timestamps that are older than or equal to the radio's current RTC with `RESP_CODE_ERR` (`ERR_CODE_ILLEGAL_ARG`).
* **Fix**: No action needed. This happens transiently whenever the ESP32 RTC drifts slightly ahead of host NTP time and resolves automatically once host time catches up.

### 4. Mobile clients disconnecting overnight or in the background
* **Why**: Mobile OS power management (Android Doze or iOS background suspension) pauses or closes idle TCP sockets, or triggers the proxy's 5-second per-frame write deadline (`write_timeout`) when push frames arrive for a sleeping phone.
* **How to tell them apart**: Check the `reason` field on `"downstream client disconnected"` log lines or `meshcore_downstream_disconnects_total{listener,reason}` in `/metrics`:
  * `eof`: Clean client/OS socket close.
  * `read_error`: Abrupt TCP reset or half-open drop.
  * `write_timeout`: Socket stalled past the 5-second write deadline (common during mobile sleep).
  * `push_queue_overflow`: More than 64 unacknowledged push frames queued on a stalled socket.
  * `shutdown`: Proxy process shutdown or restart.
* **Data safety**: Every listener's named cursor persists on disk (`cursors.json`). By default (`deferred_cursor_ack: true`), the proxy holds the delivered sequence ID pending and commits the cursor monotonically only when the client sends its next valid frame, giving at-least-once delivery across mid-sync disconnects (set `deferred_cursor_ack: false` to restore immediate advance-on-write after the socket write). Any messages received while a phone was asleep are automatically replayed (with correlated `0x88` repeater paths) when it reconnects.

### 5. Home Assistant database bloat (`meshcore_raw_event`)
On busy meshes, `meshcore-ha` fires a `meshcore_raw_event` for every received RF packet. Exclude it from Home Assistant's `recorder` in `configuration.yaml` to avoid SD card wear and SQLite/MariaDB bloat:
```yaml
recorder:
  exclude:
    event_types:
      - meshcore_raw_event
```

---
## Milestones & Roadmap

| Milestone | Scope | Status |
| :--- | :--- | :--- |
| **[M1](docs/milestones/milestone-01.md)** | Core wire framing, FIFO transaction serializer, disk ring buffer, cursor replay, and multi-port RBAC proxy | Complete |
| **[M2](docs/milestones/milestone-02.md)** | `0x88` LoRa RF decoder, persistent `paths.json` advert path cache (`CMD_GET_ADVERT_PATH` `42`), and offline message path replay | Complete |
| **[M3](docs/milestones/milestone-03.md)** | Zero-dependency Prometheus `/metrics`, `/healthz` & `/readyz` probes, `--healthcheck`, `log/slog` JSON logging, and Docker packaging | Complete |
| **[M4](docs/milestones/milestone-04.md)** | Handshake push filtering, drain-on-cancel recovery, strict YAML validation, WAL `fsync`, debounced `PathStore`, RBAC hardening, and 39h+ ESP32 soak | Complete |
| **[M5](docs/milestones/milestone-05.md)** | Protocol UX & delivery hardening (`SELF_INFO` offset 58 fix, `echo_outbound`, `deferred_cursor_ack`, `0x82` unicast ACK routing, `CMD_GET_CHANNEL` cache, `dedup_window`, M5 metrics) | Complete |
| **M6** | Native Home Assistant Supervisor Add-on packaging | Planned |
| **M7** | USB Serial transport (`/dev/ttyUSB0`, `/dev/ttyACM0`) with auto-baud detection | Planned |

---

## Architecture & Verification

Detailed technical specifications and delivery milestones are documented in the repository:
* [docs/design.md](docs/design.md): System Architecture & Wire Protocol Specification (Type A).
* [docs/protocol-packets.md](docs/protocol-packets.md): Exhaustive MeshCore Companion Radio Packet & Opcode Reference (`CMD_*`, `RESP_CODE_*`, `PUSH_CODE_*`, and LoRa RF headers).
* [docs/milestones/milestone-01.md](docs/milestones/milestone-01.md): Milestone 1 Delivery Plan (Complete).
* [docs/milestones/milestone-02.md](docs/milestones/milestone-02.md): Milestone 2 Delivery Plan (Complete).
* [docs/milestones/milestone-03.md](docs/milestones/milestone-03.md): Milestone 3 Delivery Plan (Complete).
* [docs/milestones/milestone-04.md](docs/milestones/milestone-04.md): Milestone 4 Delivery Plan (Complete).
* [docs/milestones/milestone-05.md](docs/milestones/milestone-05.md): Milestone 5 Delivery Plan (Complete).
* [CHANGELOG.md](CHANGELOG.md): Release history and version notes.
* [AGENTS.md](AGENTS.md): Development contracts and invariants for automated contributors.
* [CONTRIBUTING.md](CONTRIBUTING.md) & [SECURITY.md](SECURITY.md): Contributor workflow and security model.

To run the full local verification suite (`go mod tidy -diff`, `golangci-lint`, race tests, builds, and Nix flake checks):
```bash
just ci
```

---

## License

Apache License 2.0. See [LICENSE](LICENSE) for details.
