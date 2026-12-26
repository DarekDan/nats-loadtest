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

## Tests

```bash
cargo test
```
