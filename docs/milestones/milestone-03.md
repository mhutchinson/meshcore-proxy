# Milestone 3: Health Telemetry, Prometheus Observability, Loki Structured Logging & Multi-Stage Docker Packaging

**Status**: ✅ **Complete**  
**Target Completion**: 2026-W47  
**Base Commit**: `0e7cd5d`  
**Epic**: Provide production-grade Prometheus observability (`/metrics`), Docker liveness/readiness probes (`/healthz`, `/readyz`, `--healthcheck`), Grafana Alloy/Loki-compatible lowercase structured logging (`log/slog`), and a minimal multi-stage Alpine Docker image with Compose configuration for self-hosted Linux and NAS deployment.

---

## 1. Objectives & Success Criteria

1. **Zero-Dependency Prometheus Exporter (`internal/metrics`)**: Expose high-signal MeshCore and proxy metrics at `GET /metrics` (`text/plain; version=0.0.4; charset=utf-8`) using only Go standard library primitives so `go.mod` adds zero new external dependencies and `flake.nix` `vendorHash = null` remains hermetic.
2. **Health, Readiness & Self-Probing CLI**: Expose `GET /healthz` (always `200 OK` JSON with upstream state, ring head, and cached paths) and `GET /readyz` (`200 OK` when upstream connected, `503 Service Unavailable` when disconnected), paired with `meshcore-proxy --healthcheck <url>` for curl-free container `HEALTHCHECK` execution.
3. **Structured Logging for Grafana Alloy & Loki**: Add `logging:` (`level`, `format`) and `metrics:` (`bind`) sections to configuration (including `parseSimpleYAML` fallback), configure `log/slog` with lowercase level strings (`debug`, `info`, `warn`, `error`), and emit structured lifecycle logs across upstream, harvester, RF decoder, and RBAC boundaries.
4. **Multi-Stage Docker Packaging & Compose**: Provide a multi-stage `Dockerfile` (`golang:1.24-alpine` builder, `alpine:3.21` non-root runtime with built-in `--healthcheck`), `.dockerignore`, `config.example.yaml`, and `docker-compose.yml` ready for self-hosted Linux/NAS deployment.
5. **Deterministic Verification Gate**: Verify unit tests (`internal/metrics/metrics_test.go`), E2E proxy integration tests (`internal/proxy/proxy_test.go`, `cmd/meshcore-proxy/main_test.go`), and pass `just test`, `just test-race`, `just build`, and `just check` with exit code 0.

---

## 2. Actionable Task Breakdown

### Phase 3.1: Specifications & Roadmap Alignment
- [x] **3.1.1 Type B Metrics Spec**: Author `internal/metrics/README.md` and register it in `AGENTS.md` §1 Documentation Sitemap.
- [x] **3.1.2 Milestone & Roadmap Update**: Author `docs/milestones/milestone-03.md` and reorder `docs/design.md` §4 so Observability & Docker Packaging is Milestone 3 and USB Serial Transport is Milestone 4.

### Phase 3.2: Zero-Dependency Prometheus & Health HTTP Server (`internal/metrics`)
- [x] **3.2.1 Metrics Registry & Exposition**: Implemented `Registry` in `internal/metrics/metrics.go` covering all 15 required metrics (`meshcore_upstream_*`, `meshcore_downstream_*`, `meshcore_push_frames_total`, `meshcore_rf_packets_total`, `meshcore_ring_buffer_*`, `meshcore_cursor_*`, `meshcore_path_store_contacts`, `meshcore_advert_path_queries_total`).
- [x] **3.2.2 HTTP Server & Probes**: Implemented `Server` in `internal/metrics/server.go` serving `/metrics`, `/healthz`, and `/readyz`, plus `CheckHealth(ctx, url)` with a 2-second timeout.
- [x] **3.2.3 Structured Logger Builder**: Implemented `NewLogger(level, format, w)` in `internal/metrics/logging.go` outputting lowercase `level` strings (`debug`, `info`, `warn`, `error`) in JSON or text format.

### Phase 3.3: Config, Instrumentation & CLI Wiring
- [x] **3.3.1 Configuration Schema**: Added `LoggingConfig` and `MetricsConfig` to `internal/proxy/config.go` (`yaml` tags, defaults, and `parseSimpleYAML` support).
- [x] **3.3.2 Subsystem Instrumentation**: Wired `metrics.Registry` and structured `slog` lifecycle events into `internal/upstream`, `internal/buffer`, and `internal/proxy`.
- [x] **3.3.3 CLI Entry Point**: Added `--healthcheck <url>` flag, `slog.SetDefault` setup, and optional `metrics.Server` lifecycle to `cmd/meshcore-proxy/main.go`.

### Phase 3.4: Multi-Stage Docker Packaging & Documentation
- [x] **3.4.1 Go Toolchain Compatibility**: Updated `go.mod` to `go 1.24` so standard `golang:1.24-alpine` builder images compile cleanly alongside local Nix builds.
- [x] **3.4.2 Container Assets**: Created `Dockerfile`, `.dockerignore`, `config.example.yaml`, and `docker-compose.yml`.
- [x] **3.4.3 Docs & Memory Sync**: Updated `README.md`, `docs/design.md`, `docs/milestones/milestone-03.md`, and project living memory.

### Phase 3.5: Verification & Delivery
- [x] **3.5.1 Unit & E2E Tests**: Added `internal/metrics/metrics_test.go`, logging/config tests, and E2E `/metrics`, `/healthz`, `/readyz`, and `--healthcheck` verification in `internal/proxy/proxy_test.go` and `cmd/meshcore-proxy/main_test.go`.
- [x] **3.5.2 Verification Gate**: Validated `just test`, `just test-race`, `just build`, and `just check` pass with exit code 0.

---

## 3. Verification Gate

```bash
just test
just test-race
just build
just check
```

Exit code must be `0` across all four checks with zero data races or warnings.

---

## 4. Retrospective & Deliverables
* **Shipped Commit**: `b1e2617`
* **Completed Date**: 2026-11-18
* **Key Wins & Deviations**: Implemented zero-dependency `internal/metrics` (`/metrics`, `/healthz`, `/readyz`, `--healthcheck`), lowercase `log/slog` JSON/text logging for Grafana Alloy/Loki, `go.mod` compatibility update to `go 1.24`, and multi-stage Alpine Docker + Compose packaging running as non-root `meshcore:meshcore` (UID `10001`). All unit, E2E, race, build, and Nix flake checks pass with zero warnings.
