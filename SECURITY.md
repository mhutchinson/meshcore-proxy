# Security Policy

## Threat Model & Deployment Scope

`meshcore-proxy` is designed for **trusted local-area networks (LANs) and loopback bridges**.

* **No In-Band Authentication or TLS**: The MeshCore companion radio wire protocol (`<` and `>` binary framing) has no authentication handshake. Access control is enforced strictly by **listener port RBAC** (`observer`, `chat`, `operator`, `admin`).
* **Never Expose Listeners to the Public Internet**: Do not port-forward or expose any `meshcore-proxy` listener port (`5000`..`5003`) to untrusted networks.
* **Isolate `admin` and `operator` Listeners**:
  * Bind `admin` listeners to `127.0.0.1` (or publish only on `127.0.0.1` in Docker Compose).
  * Keep `allow_private_key_export: false` and `allow_factory_reset: false` unless performing an intentional maintenance task.
  * Keep `CMD_GET_CHANNEL` (`31`) restricted to `chat+` listeners because it returns 16-byte group channel pre-shared keys (PSKs).

## Reporting a Vulnerability

If you discover a security vulnerability (such as an RBAC bypass, framing panic, or privilege escalation):

1. **Do not open a public GitHub issue** with exploit details.
2. Report it privately via [GitHub Security Advisories](https://github.com/mhutchinson/meshcore-proxy/security/advisories/new) on `mhutchinson/meshcore-proxy`.
3. Include affected version/commit, listener configuration, and reproduction steps (ideally against `mock-radio`).
