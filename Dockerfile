# Multi-stage build for Brook broker and CLI
FROM golang:1.26-alpine AS builder

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download

COPY . .

ARG VERSION=0.1.0-dev
ARG BUILD_TIME=unknown

RUN CGO_ENABLED=0 go build \
      -trimpath \
      -ldflags "-s -w -X 'main.version=${VERSION}' -X 'main.buildTime=${BUILD_TIME}'" \
      -o /out/brook ./cmd/brook \
    && CGO_ENABLED=0 go build \
      -trimpath \
      -ldflags "-s -w -X 'main.version=${VERSION}' -X 'main.buildTime=${BUILD_TIME}'" \
      -o /out/brookctl ./cmd/brookctl

FROM alpine:3.21

RUN adduser -D -H -u 10001 brook \
    && mkdir -p /var/lib/brook \
    && chown brook:brook /var/lib/brook

COPY --from=builder /out/brook /usr/local/bin/brook
COPY --from=builder /out/brookctl /usr/local/bin/brookctl

USER brook
WORKDIR /var/lib/brook
VOLUME ["/var/lib/brook"]

# 9092: native wire, 9093: admin (/metrics, /healthz), 9094: Raft, 9095: optional Kafka wire
EXPOSE 9092 9093 9094 9095

HEALTHCHECK --interval=10s --timeout=3s --start-period=5s --retries=3 \
  CMD wget -qO- http://127.0.0.1:9093/healthz >/dev/null 2>&1 || exit 1

ENTRYPOINT ["/usr/local/bin/brook"]
