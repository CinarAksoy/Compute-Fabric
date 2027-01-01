# syntax=docker/dockerfile:1

FROM golang:1.27-alpine AS builder
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY api ./api
COPY apps/tray ./apps/tray
COPY cmd ./cmd
COPY integrations ./integrations
COPY internal ./internal
COPY proto ./proto
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/controller ./cmd/controller && \
    CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/worker ./cmd/worker && \
    CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/sum ./cmd/sum && \
    CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/batch ./cmd/batch && \
    CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/inventory ./cmd/inventory && \
    CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/watchdog ./cmd/watchdog

FROM alpine:3.21 AS controller
RUN adduser -D -u 10001 fabric && \
    mkdir -p /bootstrap /artifacts /enroll /fabric-local && \
    chown -R 10001:10001 /bootstrap /artifacts /enroll /fabric-local
COPY --from=builder --chmod=0555 /out/controller /usr/local/bin/controller
USER 10001:10001
EXPOSE 8443 8444
ENTRYPOINT ["/usr/local/bin/controller"]

FROM python:3.12-slim AS worker
COPY sdk/python /opt/compute-fabric-sdk
RUN useradd --create-home --uid 10001 --shell /bin/sh fabric && \
    mkdir -p /worker-state /worker-workspace /enroll && \
    chown -R 10001:10001 /worker-state /worker-workspace /enroll && \
    pip install --no-cache-dir numpy /opt/compute-fabric-sdk && \
    rm -rf /opt/compute-fabric-sdk
COPY --from=builder --chmod=0555 /out/worker /usr/local/bin/worker
COPY --from=builder --chmod=0555 /out/sum /usr/local/bin/sum
COPY --from=builder --chmod=0555 /out/batch /usr/local/bin/batch
COPY --from=builder --chmod=0555 /out/inventory /usr/local/bin/inventory
COPY --from=builder --chmod=0555 /out/watchdog /usr/local/bin/watchdog
USER 10001:10001
ENTRYPOINT ["/usr/local/bin/worker", "start"]
