# gobalancer

[![CI](https://github.com/heyneerav/gobalancer/actions/workflows/ci.yml/badge.svg)](https://github.com/heyneerav/gobalancer/actions/workflows/ci.yml)

A minimal, zero-dependency Layer-4 (TCP) load balancer built with Go's standard library.

## Demo

https://github.com/user-attachments/assets/18df5fb6-7067-4f2f-9ecc-65fdd9f1d837

## Quick Start

Start three echo backends in separate terminals:

```bash
go run ./cmd/dev-backend -id 1 -p 1235
go run ./cmd/dev-backend -id 2 -p 1236
go run ./cmd/dev-backend -id 3 -p 1237
```

Start the load balancer (listens on `:1234`, defaults are hardcoded in `cmd/gobalancer/main.go` and `internal/server/server.go`):

```bash
go run ./cmd/gobalancer
```

Connect and send traffic:

```bash
nc 127.0.0.1 1234
```

Run checks:

```bash
go vet ./...
go test -race ./...
```

## Architecture

```mermaid
flowchart LR
    C[Client] --> S["server (:1234)"]
    S -->|Next / MarkUnhealthy| B["balancer (RoundRobin)"]
    S -->|bidirectional copy| P["proxy"]
    P --> B1["127.0.0.1:1235"]
    P --> B2["127.0.0.1:1236"]
    P --> B3["127.0.0.1:1237"]
    H["health (TCP probe)"] -.->|atomic Alive| B1
    H -.->|atomic Alive| B2
    H -.->|atomic Alive| B3
```

- `cmd/gobalancer` — entrypoint wiring backends, health checker, balancer, server, and signal handling
- `cmd/dev-backend` — TCP echo server (`-id`, `-p` flags) for local testing
- `internal/backend` — backend address + `atomic.Bool` health flag
- `internal/balancer` — atomic round-robin selector
- `internal/health` — active TCP health checker with startup jitter and hysteresis
- `internal/proxy` — bidirectional `io.Copy` with `CloseWrite` half-close handling
- `internal/server` — listener, accept loop backoff, semaphore cap, retries, and graceful shutdown

## Benchmarks (Vegeta)

Tested locally on loopback (`127.0.0.1:1234`) against 3 backend HTTP servers with HTTP keep-alive disabled (`-keepalive=false`) so every request forces a fresh TCP connection through the proxy.

| Scenario | Command Flags | Requests | Success | Throughput | p50 | p95 | p99 | Max |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **Baseline** | `-rate=50 -duration=10s` | 500 | 100.00% | 50.09 RPS | 1.86ms | 2.42ms | 2.82ms | 4.43ms |
| **High Load** | `-rate=1500 -duration=5s` | 7,500 | 100.00% | 1,499.88 RPS | 0.60ms | 2.15ms | 4.09ms | 20.58ms |
| **Mid-Run Failover** *(1 backend killed)* | `-rate=100 -duration=15s` | 1,500 | 99.93% | 99.99 RPS | 1.78ms | 2.37ms | 2.92ms | 8.28ms |

**Round-Robin Distribution** (`-rate=50 -duration=10s`, 500 total requests):
- Backend 1 (`:1235`): **167**
- Backend 2 (`:1236`): **166**
- Backend 3 (`:1237`): **167**

## Key Decisions & Tradeoffs

| Area | Decision | Tradeoff |
| --- | --- | --- |
| **Layer-4 proxy** | Raw TCP forwarding with `io.Copy` instead of `net/http` | Protocol-agnostic and minimal, but no HTTP routing or TLS termination |
| **Concurrency** | Atomic round-robin (`atomic.Uint64`, `atomic.Bool`) + cloned backend slices | No mutex contention on selection, but backend list is static at runtime |
| **Health checks** | Active TCP probes (jitter + `3`/`2` hysteresis) + passive `MarkUnhealthy` on dial errors | Fast reaction without flapping, but TCP handshake only — wedged apps still look healthy |
| **Half-close** | Propagate EOF via `CloseWrite()`; ignore expected closed-conn errors | Supports half-close TCP protocols cleanly instead of cutting off in-flight responses |
| **Backpressure** | Semaphore cap (`100` conns) + accept backoff (`5ms`→`1s`) | Prevents goroutine spikes and CPU spin, but rejects excess conns immediately |
| **Retries** | Up to `3` distinct backends per conn (`dialAttempts * 3` pick cap) | Handles single-backend failures without looping; non-down errors aren't marked unhealthy |
| **Shutdown** | `SIGINT`/`SIGTERM` closes listener, drains up to `10s`, then force-closes tracked conns (`connTracker` closes any late `add()` after `closeAll()`) | Lets active clients finish without hanging on slow or racing connections; queued accepts may drop |
| **API & logs** | Consumer-defined `Balancer` interface in `server`; stdlib `log/slog` | Decoupled, testable, zero deps — default text handler, no dynamic log level flag |

## Out of Scope / Not Implemented

- **Configuration & discovery:** Hardcoded listen addr, backends, and limits (no flags, config file, or hot reload)
- **Additional strategies:** Only round-robin (no least-connections, weighted, or sticky sessions)
- **L7, TLS & traffic controls:** No HTTP routing, TLS termination, rate limiting, deadlines, or PROXY protocol
- **Ops & observability:** No metrics, tracing, admin endpoint, or Docker setup (`cmd/*` has no tests)
