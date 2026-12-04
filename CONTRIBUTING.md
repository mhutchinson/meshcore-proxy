# Contributing to `meshcore-proxy`

Contributions, bug reports, and pull requests are welcome!

## Before Writing Code

1. **Architecture & Invariants**: Read [docs/design.md](docs/design.md) and [AGENTS.md](AGENTS.md) to understand the single-flight upstream serializer, handshake virtualization, virtual ring buffer cursor semantics, and RBAC model.
2. **Wire Protocol Reference**: Consult [docs/protocol-packets.md](docs/protocol-packets.md) for all MeshCore `CMD_*`, `RESP_CODE_*`, `PUSH_CODE_*`, and `0x88` LoRa RF packet definitions.
3. **Module Specifications**: Check the relevant `internal/<pkg>/README.md` before modifying a package.
4. **Minimal Dependencies**: Core networking, framing, metrics, and storage use the Go standard library (`gopkg.in/yaml.v3` is the only external dependency). Keep it that way unless an exception is discussed first.

## Local Development & Testing Without Hardware

You do not need a physical ESP32 radio to develop or test `meshcore-proxy`:

* Run the virtual companion radio simulator (`cmd/mock-radio`):
  ```bash
  just run-mock --listen 127.0.0.1:5000 --advert-interval 10s --msg-interval 15s
  ```
* All unit and E2E integration tests run hermetically against `internal/mockradio`.

## Verification Gate

Run the full CI suite locally before opening a Pull Request:

```bash
just ci
```

This verifies:
* `go mod tidy -diff` (clean `go.mod`, `go.sum`, and `vendor/`)
* `just lint` (`golangci-lint run` with 0 issues)
* `just test-race` (`go test -race -v ./...`)
* `just build` (`bin/meshcore-proxy` and `bin/mock-radio`)
* `just check` (`nix flake check`, including `go vet` and Nix sandbox tests)

If you modify `go.mod`, update `vendor/` with `go mod tidy && go mod vendor` and include it in your PR.
