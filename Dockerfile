# syntax=docker/dockerfile:1

FROM golang:1.24-alpine AS builder

WORKDIR /src

COPY go.mod go.sum ./
COPY vendor/ ./vendor/
COPY cmd/ ./cmd/
COPY internal/ ./internal/

ARG VERSION=dev

RUN CGO_ENABLED=0 go build -mod=vendor -trimpath -ldflags="-s -w -X main.Version=${VERSION}" -o /out/meshcore-proxy ./cmd/meshcore-proxy

FROM alpine:3.21

RUN apk add --no-cache ca-certificates tzdata \
    && addgroup -g 10001 -S meshcore \
    && adduser -u 10001 -S -G meshcore meshcore \
    && mkdir -p /data /etc/meshcore-proxy \
    && chown -R 10001:10001 /data /etc/meshcore-proxy

COPY --from=builder /out/meshcore-proxy /usr/local/bin/meshcore-proxy

WORKDIR /data
VOLUME ["/data"]

USER meshcore:meshcore
EXPOSE 5000 5001 5002 5003 9091

HEALTHCHECK --interval=30s --timeout=3s --start-period=5s --retries=3 \
    CMD ["/usr/local/bin/meshcore-proxy", "--healthcheck", "http://127.0.0.1:9091/healthz"]

ENTRYPOINT ["/usr/local/bin/meshcore-proxy"]
CMD ["--config", "/etc/meshcore-proxy/config.yaml"]
