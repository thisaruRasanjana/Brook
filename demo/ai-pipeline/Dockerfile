# Build from repository root context so demo/ai-pipeline imports github.com/brook/pkg/client
FROM golang:1.26-alpine AS builder

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags "-s -w" -o /out/pipeline ./demo/ai-pipeline

FROM alpine:3.21
RUN adduser -D -H -u 10001 pipeline
COPY --from=builder /out/pipeline /usr/local/bin/pipeline
USER pipeline
ENTRYPOINT ["/usr/local/bin/pipeline"]
