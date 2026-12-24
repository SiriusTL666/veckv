# Build from repository root: docker build -f services/meta-raft/Dockerfile .
FROM golang:1.23-alpine AS builder

WORKDIR /src
ENV GOPROXY=https://goproxy.cn,direct
ENV CGO_ENABLED=0

COPY go.mod go.sum ./
RUN go mod download

COPY gen/go ./gen/go
COPY services/meta-raft ./services/meta-raft

RUN go build -trimpath -ldflags="-s -w" -o /out/meta-raft ./services/meta-raft/cmd/meta-raft

FROM alpine:3.20
# iproute2 provides `tc` for chaos-agent network latency/loss injection
RUN apk add --no-cache ca-certificates curl iproute2

WORKDIR /app
COPY --from=builder /out/meta-raft /app/meta-raft

EXPOSE 5000 5100
HEALTHCHECK --interval=5s --timeout=2s --retries=3 CMD curl -fsS http://127.0.0.1:5100/health || exit 1

ENTRYPOINT ["/app/meta-raft"]
