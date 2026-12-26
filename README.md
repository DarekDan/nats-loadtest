# nats-loadtest

A Rust CLI tool to load test a NATS.io server with configurable target host, ports, number of test runs, concurrency, payload size, and messaging mode.

## How It Works

![Animated diagram showing how nats-loadtest executes load tests against a NATS.io server](docs/how-it-works.svg)

## Build

```bash
cargo build --release
```

## Usage

Run with all defaults (`nats://127.0.0.1:4222`, monitor port `8222`, `5` test runs, `1000` messages/run, `pub-sub` mode):

```bash
cargo run --release
```

### Options

| Flag | Default | Description |
| --- | --- | --- |
| `-s, --server <SERVER>` | `127.0.0.1` | Target hostname, IP address, or full URL (e.g. `nats://host:port`) |
| `-p, --port <PORT>` | `4222` | NATS client port (ignored if `--server` already includes a scheme) |
| `--monitor-port <PORT>` | `8222` | NATS HTTP monitoring port (used with `--check-monitor`) |
| `-n, --tests <TESTS>` | `5` | Number of test runs to execute |
| `-m, --messages <MESSAGES>` | `1000` | Number of messages per test run |
| `--payload-size <BYTES>` | `256` | Payload size in bytes per message |
| `-c, --concurrency <WORKERS>` | `1` | Concurrent workers per test run |
| `--mode <MODE>` | `pub-sub` | Test mode: `pub-sub`, `req-reply`, or `pub-only` |
| `--subject <SUBJECT>` | `loadtest` | Base subject prefix for test messages |
| `--timeout-secs <SECS>` | `30` | Timeout waiting for messages per test run |
| `--tls` | `false` | Use `tls://` when constructing the URL from host and port |
| `--check-monitor` | `false` | Probe `/healthz` on the monitoring port before running tests |
| `--silent` | `false` | Suppress per-run and status console output (still prints the final summary) |

### Examples

```bash
# 10 pub-sub test runs against a custom host and port
cargo run --release -- --server nats.example.com --port 4333 --tests 10

# Check monitoring endpoint and run 5 concurrent request-reply tests
cargo run --release -- -s 127.0.0.1 -p 4222 --monitor-port 8222 --check-monitor \
  --mode req-reply -n 5 -m 500 -c 4

# Raw publish throughput test with 1 KiB payloads
cargo run --release -- -s nats://127.0.0.1:4222 --mode pub-only -n 3 -m 10000 --payload-size 1024
```

## Test Modes & Performance Impact

Choose `--mode` based on whether you want to measure **end-to-end delivery**, **synchronous round-trip latency**, or **raw outbound ingestion**.

| Mode | Pattern | Latency Meaning | Throughput Ceiling | Bytes Counted |
| --- | --- | --- | --- | --- |
| `pub-sub` (default) | Pipelined burst publish → broker → subscriber | One-way end-to-end (`now - sent_ts`) | High (pipelined per worker) | `1×` received payload |
| `req-reply` | Sequential 1-in-flight RPC per worker | Full round-trip time (RTT) | Low–Medium (`≈ concurrency / RTT`) | `2×` payload (request + echo reply) |
| `pub-only` | Fire-and-forget publish burst + `flush()` | Client enqueue/buffer time only | Highest (no subscriber wait) | `1×` published payload |

### 1. `pub-sub` (Default)

![Animated diagram of pub-sub load test mode](docs/mode-pub-sub.svg)

**How it works:**
- Each worker subscribes to a unique subject (`{subject}.r{run}.w{worker}`) and calls `flush()` so the broker confirms the subscription before publishing starts.
- A spawned publisher task stamps the first **8 bytes** of each message with the big-endian nanosecond offset from the run's start time (when `--payload-size >= 8`), publishes all messages as fast as possible, and calls `flush()` at the end.
- The subscriber reads each message from its stream, computes `Δt = now - sent_ts`, and tracks bytes received. If `--timeout-secs` expires before all messages arrive, missing messages are counted as `errors`.

**Performance impact:**
- **CPU & memory:** Higher client overhead than `pub-only` because each message clones the mutable payload buffer to stamp its timestamp and runs both a publisher and subscriber task per worker.
- **Latency sensitivity:** Because messages are burst-published without waiting for each delivery, queueing at the broker, TCP socket buffer, or subscriber channel directly raises `p95`/`p99`/`max` tail latency under heavy load.
- **Payload size note:** If `--payload-size < 8`, timestamps are omitted and per-message latency stats are skipped (`lat n/a`).
- **Best for:** Measuring realistic broker routing throughput, tail latency under bursty load, and detecting dropped messages.

### 2. `req-reply`

![Animated diagram of req-reply load test mode](docs/mode-req-reply.svg)

**How it works:**
- Each worker subscribes to `{subject}.rr.r{run}.w{worker}`, calls `flush()`, and starts a responder task that echoes every incoming payload back to `msg.reply`.
- The worker then sends `--messages / --concurrency` requests **sequentially**, timing `start.elapsed()` around each `client.request()` call (with `--timeout-secs` applied per request).
- After the worker finishes, its responder task is aborted.

**Performance impact:**
- **Throughput ceiling:** Each worker allows only **1 in-flight request at a time**, so aggregate throughput is bounded by Little's Law: $\text{msg/s} \approx \frac{\text{concurrency}}{\text{avg RTT}}$. Increasing `--concurrency` is the primary lever to raise throughput in this mode.
- **Network & broker traffic:** Every message traverses the broker twice (request to responder + echoed reply to requester's inbox), counting **2× payload bytes** in `MiB/s` and exercising NATS inbox routing on every call.
- **Latency accuracy:** Reports true synchronous RPC round-trip time with no clock-skew or timestamp-stamping overhead.
- **Best for:** Benchmarking RPC/microservice request latency, inbox creation overhead, and how RTT scales with concurrency.

### 3. `pub-only`

![Animated diagram of pub-only load test mode](docs/mode-pub-only.svg)

**How it works:**
- Each worker publishes its share of messages to `{subject}.pub.r{run}.w{worker}` using a shared `bytes::Bytes` buffer (cheap reference-counted clone) with no subscriber attached.
- Timing wraps each `client.publish()` call, and a single `flush()` runs after the loop finishes.
- Because there is no subscriber, `received` is reported as equal to `sent`.

**Performance impact:**
- **Maximum throughput:** Eliminates subscriber backpressure, timestamp mutation, and return-path traffic. It quickly exposes client serialization speed, outbound TCP bandwidth, TLS encryption cost (`--tls`), and broker ingestion limits.
- **Latency caveat:** The reported latency reflects **client-side enqueue/buffer time** (how fast `async-nats` accepts the publish into its outbound buffer), **not** end-to-end delivery or broker processing time.
- **Core NATS behavior:** With no active subscribers on the subject, the broker discards messages after reading them off the wire.
- **Best for:** Stress-testing raw ingress bandwidth, TLS overhead, and client publish rates without subscriber contention.

## Tests

```bash
cargo test
```
