set shell := ["bash", "-uc"]

# Show available recipes
default:
    @just --list

# Run unit tests
test:
    @if command -v gcc >/dev/null 2>&1; then \
        go test -v ./...; \
    else \
        nix develop --command go test -v ./...; \
    fi

# Run unit tests with race detector (requires gcc/cgo)
test-race:
    @if command -v gcc >/dev/null 2>&1; then \
        go test -race -v ./...; \
    else \
        nix develop --command go test -race -v ./...; \
    fi

# Build binaries into bin/
build:
    mkdir -p bin
    @if command -v gcc >/dev/null 2>&1; then \
        go build -trimpath -o bin/meshcore-proxy ./cmd/meshcore-proxy; \
        go build -trimpath -o bin/mock-radio ./cmd/mock-radio; \
    else \
        nix develop --command bash -c "go build -trimpath -o bin/meshcore-proxy ./cmd/meshcore-proxy && go build -trimpath -o bin/mock-radio ./cmd/mock-radio"; \
    fi

# Run the proxy locally
run *args:
    go run ./cmd/meshcore-proxy {{args}}

# Run the mock companion radio simulator locally
run-mock *args:
    go run ./cmd/mock-radio {{args}}

# Run linter
lint:
    @if command -v golangci-lint >/dev/null 2>&1; then \
        golangci-lint run; \
    else \
        nix develop --command golangci-lint run; \
    fi

# Run Nix flake checks
check:
    nix flake check

# Run full CI verification suite locally
ci:
    @if command -v go >/dev/null 2>&1; then \
        go mod tidy -diff; \
    else \
        nix develop --command go mod tidy -diff; \
    fi
    just lint
    just test-race
    just build
    just check
