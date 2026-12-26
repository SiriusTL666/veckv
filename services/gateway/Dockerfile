FROM golang:1.23-alpine AS build

WORKDIR /src
COPY go.mod go.sum ./
COPY gen/go ./gen/go
COPY services/gateway/go.mod services/gateway/go.sum ./services/gateway/
WORKDIR /src/services/gateway
RUN go mod download
COPY services/gateway/ ./
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/gateway ./cmd/gateway

FROM alpine:3.21
RUN adduser -D -H -u 10001 gateway
COPY --from=build /out/gateway /usr/local/bin/gateway
USER gateway
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/gateway"]
