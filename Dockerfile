# Build stage
FROM golang:1.24-alpine AS builder

WORKDIR /app

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -o /kv-store .

# Run stage
FROM alpine:3.19

RUN apk --no-cache add ca-certificates

WORKDIR /app

COPY --from=builder /kv-store .

# Raft consensus port (default 7946)
EXPOSE 7946
# HTTP API port (default 8080)
EXPOSE 8080

ENTRYPOINT ["/app/kv-store"]
