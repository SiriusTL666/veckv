# Build from repository root: docker build -f services/kv-shard/Dockerfile .
FROM golang:1.23-alpine AS builder

WORKDIR /src
ENV GOPROXY=https://goproxy.cn,direct
ENV CGO_ENABLED=0

COPY go.mod go.sum ./
COPY gen/go ./gen/go
COPY services/kv-shard/go.mod services/kv-shard/go.sum ./services/kv-shard/

WORKDIR /src/services/kv-shard
RUN go mod download

COPY services/kv-shard/ ./
RUN GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/kv-shard ./cmd/kv-shard

FROM alpine:3.20
# iproute2 provides `tc` for chaos-agent network latency/loss injection (POST /api/v1/chaos/delay)
RUN apk add --no-cache ca-certificates curl iproute2 && mkdir -p /data

WORKDIR /app
COPY --from=builder /out/kv-shard /app/kv-shard

EXPOSE 6000 6100
HEALTHCHECK --interval=5s --timeout=2s --retries=3 CMD curl -fsS http://127.0.0.1:6100/health || exit 1

ENTRYPOINT ["/app/kv-shard"]
