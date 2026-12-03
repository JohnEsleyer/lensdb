# LensDB Core

LensDB is a small event-sourced database whose business logic (schema
validation, projections, queries) lives in a sandboxed WASI 0.2 WebAssembly
component called a **lens**.

This repository is the production-shaped Phase 1 prototype:

- **WIT schema** defines the event log and projected view (`wit/lens.wit`).
- **Guest lens** (`crates/inventory-lens`) is a Rust `wasm32-wasip2` component
  that validates invariants and projects inventory state.
- **Host engine** (`crates/engine`) persists the append-only ledger, replays it
  into Wasmtime on startup, serializes all Wasm access through an actor, and
  exposes an HTTP/JSON API.
- **P2P sync** lets independent nodes pull missing ledger entries from a peer
  over plain HTTP, reaching eventual consistency without a central cloud.

```
                  ┌──────────────────────────────────────────────┐
                  │                 LensDB Node                  │
Clients (POS) ───►│ [Axum HTTP API]                              │
                  │        │                                     │
                  │        ▼ (mpsc channel)                      │
Peers (P2P)   ◄──►│ [Engine Actor] ◄──► [WASI 0.2 Sandbox]       │
                  │        │             (Validate & Project)    │
                  │        ▼                                     │
                  │ [Append-Only Log (Disk)]                     │
                  └──────────────────────────────────────────────┘
```

## Layout

```
Cargo.toml                     workspace
wit/lens.wit                   schema + `lens` world
crates/inventory-lens/         guest Wasm component
crates/engine/                 host engine + HTTP API + P2P worker
```

## Prerequisites

```bash
rustup target add wasm32-wasip2
```

`cargo-component` is **not** required: the guest uses the `wit-bindgen`
`generate!` macro and Rust's native `wasm32-wasip2` target, which emits a
component directly. If you prefer `cargo component`, the WIT contract is the
same.

## Build

```bash
# Build the WASI 0.2 lens component
cargo build -p inventory-lens --target wasm32-wasip2 --release

# Build the host engine
cargo build -p engine --release
```

The component lands at:

```
target/wasm32-wasip2/release/inventory_lens.wasm
```

which is the engine's default `--wasm` path.

## Run a node

```bash
cargo run --release -p engine -- --port 5001 --log node1.log
```

CLI options:

| Flag | Default | Meaning |
| --- | --- | --- |
| `--port` | `5000` | HTTP listen port |
| `--log` | `ledger.log` | append-only ledger path |
| `--peer` | none | peer base URL for P2P sync |
| `--wasm` | `target/wasm32-wasip2/release/inventory_lens.wasm` | lens component |

## HTTP API

### Append an event

```bash
curl -X POST http://localhost:5001/events \
  -H 'Content-Type: application/json' \
  -d '{"type":"registered","sku":"CROISSANT-01","name":"Butter Croissant","price_cents":350}'
```

```json
{"status":"committed","sequence":1}
```

The event is validated by the Wasm lens **before** it is appended to disk. A
rejected event does not touch the ledger:

```bash
curl -X POST http://localhost:5001/events \
  -H 'Content-Type: application/json' \
  -d '{"type":"adjusted","sku":"CROISSANT-01","delta":-10}'
```

```json
{"error":"Invariant Violation: Insufficient stock for 'CROISSANT-01'. Current: 5, Requested delta: -10"}
```

### Query the projected view

```bash
curl http://localhost:5001/query/CROISSANT-01
```

```json
{"sku":"CROISSANT-01","name":"Butter Croissant","price_cents":350,"current_stock":5}
```

### Read the sync feed

```bash
curl 'http://localhost:5001/sync/events?since=0'
```

## End-to-end demo

Terminal A:

```bash
cargo run --release -p engine -- --port 5001 --log node1.log
```

```bash
curl -X POST http://localhost:5001/events \
  -H 'Content-Type: application/json' \
  -d '{"type":"registered","sku":"CROISSANT-01","name":"Butter Croissant","price_cents":350}'

curl -X POST http://localhost:5001/events \
  -H 'Content-Type: application/json' \
  -d '{"type":"adjusted","sku":"CROISSANT-01","delta":5}'
```

Terminal B:

```bash
cargo run --release -p engine -- --port 5002 --log node2.log --peer http://localhost:5001
```

Within a few seconds the P2P worker pulls events 1 and 2, and this returns the
same state as node 1:

```bash
curl http://localhost:5002/query/CROISSANT-01
```

The oversell attempt (`delta: -10` with 5 in stock) is rejected on node 1 and
never reaches either ledger.

Restart node 1 with the same `--log` file and the engine replays the ledger into
a fresh Wasm instance, recovering the current stock without any SQL.

## Design notes

- **Append-only ledger.** Each committed record is `{sequence, payload}`, one
  JSON line per event, flushed after every commit.
- **Validation before durability.** `validate-event` runs against the current
  in-memory projection; only success is written to disk.
- **Single-threaded Wasm, concurrent HTTP.** All `Store` access happens on one
  actor task fed by an `mpsc` channel; handlers use `oneshot` responders. This
  keeps the non-`Send` Wasm store sound under Tokio's multi-threaded runtime.
- **WASI imports.** The guest's `std` uses WASI facilities (random seed,
  stdio), so the host links `wasmtime-wasi` into the component linker.
- **Deterministic replay.** Replay applies events without re-validating them:
  they were valid at commit time and their order is fixed by the ledger.
- **P2P sync is pull-based.** Each node polls `GET /sync/events?since=<seq>` and
  validates remote events before appending them locally.

## Known Phase 1 limitations

- Sequence numbers are node-local. Two nodes that both write while partitioned
  can produce conflicting sequence numbers; conflict-free ordering is Phase 2
  work.
- No authentication or TLS on the HTTP/P2P endpoints.
- The sync worker polls every 3 seconds rather than gossiping.
- The ledger is not compacted and the lens state is in memory only.
