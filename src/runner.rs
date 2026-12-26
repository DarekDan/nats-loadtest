use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use async_nats::Client;
use futures::StreamExt;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::task::JoinSet;

use crate::cli::{Args, TestMode};
use crate::metrics::{LatencyStats, TestResult};

/// Lightweight HTTP GET probe against the NATS monitoring port (`/healthz`).
pub async fn check_monitor_health(host: &str, monitor_port: u16) -> Result<String> {
    let addr = format!("{host}:{monitor_port}");
    let connect_fut = TcpStream::connect(&addr);
    let mut stream = tokio::time::timeout(Duration::from_secs(5), connect_fut)
        .await
        .with_context(|| format!("timed out connecting to monitor endpoint {addr}"))?
        .with_context(|| format!("failed to connect to monitor endpoint {addr}"))?;

    let req = format!(
        "GET /healthz HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n"
    );
    stream.write_all(req.as_bytes()).await?;

    let mut resp = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), stream.read_to_end(&mut resp))
        .await
        .context("timed out reading monitor /healthz response")??;

    let text = String::from_utf8_lossy(&resp);
    let status_line = text.lines().next().unwrap_or("unknown").trim().to_string();
    Ok(status_line)
}

pub async fn run_all_tests(args: &Args) -> Result<Vec<TestResult>> {
    let url = args.nats_url();
    if !args.silent {
        println!("Connecting to NATS server at {url} ...");
    }
    let client = async_nats::connect(&url)
        .await
        .with_context(|| format!("failed to connect to NATS server at {url}"))?;
    if !args.silent {
        println!("Connected.\n");
    }

    let mut results = Vec::with_capacity(args.tests);
    for run_index in 1..=args.tests {
        let result = match args.mode {
            TestMode::PubSub => run_pub_sub(&client, args, run_index).await?,
            TestMode::ReqReply => run_req_reply(&client, args, run_index).await?,
            TestMode::PubOnly => run_pub_only(&client, args, run_index).await?,
        };
        if !args.silent {
            result.print_line();
        }
        results.push(result);
    }

    Ok(results)
}

/// Splits `total` messages evenly across `workers`, distributing any remainder to the first workers.
fn distribute_messages(total: usize, workers: usize) -> Vec<usize> {
    let base = total / workers;
    let rem = total % workers;
    (0..workers)
        .map(|i| base + usize::from(i < rem))
        .filter(|&count| count > 0)
        .collect()
}

fn stamp_payload(base: &mut [u8], origin: Instant) {
    if base.len() >= 8 {
        let nanos = origin.elapsed().as_nanos() as u64;
        base[..8].copy_from_slice(&nanos.to_be_bytes());
    }
}

fn read_latency(payload: &[u8], origin: Instant) -> Option<Duration> {
    if payload.len() < 8 {
        return None;
    }
    let mut buf = [0u8; 8];
    buf.copy_from_slice(&payload[..8]);
    let sent_nanos = u64::from_be_bytes(buf);
    let now_nanos = origin.elapsed().as_nanos() as u64;
    Some(Duration::from_nanos(now_nanos.saturating_sub(sent_nanos)))
}

struct WorkerOutcome {
    sent: usize,
    received: usize,
    errors: usize,
    bytes: u64,
    samples: Vec<Duration>,
}

async fn run_pub_sub(client: &Client, args: &Args, run_index: usize) -> Result<TestResult> {
    let counts = distribute_messages(args.messages, args.concurrency);
    let timeout = Duration::from_secs(args.timeout_secs);
    let origin = Instant::now();
    let mut tasks = JoinSet::new();

    for (worker_idx, msg_count) in counts.into_iter().enumerate() {
        let client = client.clone();
        let subject = format!("{}.r{run_index}.w{worker_idx}", args.subject);
        let payload_size = args.payload_size;

        tasks.spawn(async move {
            let mut sub = match client.subscribe(subject.clone()).await {
                Ok(s) => s,
                Err(_) => {
                    return WorkerOutcome {
                        sent: 0,
                        received: 0,
                        errors: msg_count,
                        bytes: 0,
                        samples: Vec::new(),
                    };
                }
            };
            let _ = client.flush().await;

            let pub_client = client.clone();
            let pub_subject = subject.clone();
            let pub_handle = tokio::spawn(async move {
                let mut sent = 0usize;
                let mut errors = 0usize;
                let mut buf = vec![b'x'; payload_size];
                for _ in 0..msg_count {
                    stamp_payload(&mut buf, origin);
                    match pub_client
                        .publish(pub_subject.clone(), buf.clone().into())
                        .await
                    {
                        Ok(()) => sent += 1,
                        Err(_) => errors += 1,
                    }
                }
                let _ = pub_client.flush().await;
                (sent, errors)
            });

            let mut received = 0usize;
            let mut bytes = 0u64;
            let mut samples = Vec::with_capacity(msg_count);

            let recv_fut = async {
                while received < msg_count {
                    match sub.next().await {
                        Some(msg) => {
                            if let Some(d) = read_latency(&msg.payload, origin) {
                                samples.push(d);
                            }
                            bytes += msg.payload.len() as u64;
                            received += 1;
                        }
                        None => break,
                    }
                }
            };

            let timed_out = tokio::time::timeout(timeout, recv_fut).await.is_err();
            let (sent, mut errors) = pub_handle.await.unwrap_or((0, msg_count));
            if timed_out && received < msg_count {
                errors += msg_count - received;
            }

            WorkerOutcome {
                sent,
                received,
                errors,
                bytes,
                samples,
            }
        });
    }

    collect_outcomes(run_index, origin, tasks).await
}

async fn run_req_reply(client: &Client, args: &Args, run_index: usize) -> Result<TestResult> {
    let counts = distribute_messages(args.messages, args.concurrency);
    let timeout = Duration::from_secs(args.timeout_secs);
    let origin = Instant::now();
    let mut tasks = JoinSet::new();

    for (worker_idx, msg_count) in counts.into_iter().enumerate() {
        let client = client.clone();
        let subject = format!("{}.rr.r{run_index}.w{worker_idx}", args.subject);
        let payload_size = args.payload_size;

        tasks.spawn(async move {
            let mut sub = match client.subscribe(subject.clone()).await {
                Ok(s) => s,
                Err(_) => {
                    return WorkerOutcome {
                        sent: 0,
                        received: 0,
                        errors: msg_count,
                        bytes: 0,
                        samples: Vec::new(),
                    };
                }
            };
            let _ = client.flush().await;

            let responder_client = client.clone();
            let responder = tokio::spawn(async move {
                while let Some(msg) = sub.next().await {
                    if let Some(reply) = msg.reply {
                        let _ = responder_client.publish(reply, msg.payload).await;
                    }
                }
            });

            let payload: bytes::Bytes = vec![b'r'; payload_size].into();
            let mut sent = 0usize;
            let mut received = 0usize;
            let mut errors = 0usize;
            let mut bytes = 0u64;
            let mut samples = Vec::with_capacity(msg_count);

            for _ in 0..msg_count {
                let start = Instant::now();
                sent += 1;
                match tokio::time::timeout(
                    timeout,
                    client.request(subject.clone(), payload.clone()),
                )
                .await
                {
                    Ok(Ok(reply)) => {
                        samples.push(start.elapsed());
                        bytes += (payload_size + reply.payload.len()) as u64;
                        received += 1;
                    }
                    _ => {
                        errors += 1;
                    }
                }
            }

            responder.abort();

            WorkerOutcome {
                sent,
                received,
                errors,
                bytes,
                samples,
            }
        });
    }

    collect_outcomes(run_index, origin, tasks).await
}

async fn run_pub_only(client: &Client, args: &Args, run_index: usize) -> Result<TestResult> {
    let counts = distribute_messages(args.messages, args.concurrency);
    let origin = Instant::now();
    let mut tasks = JoinSet::new();

    for (worker_idx, msg_count) in counts.into_iter().enumerate() {
        let client = client.clone();
        let subject = format!("{}.pub.r{run_index}.w{worker_idx}", args.subject);
        let payload_size = args.payload_size;

        tasks.spawn(async move {
            let payload: bytes::Bytes = vec![b'p'; payload_size].into();
            let mut sent = 0usize;
            let mut errors = 0usize;
            let mut bytes = 0u64;
            let mut samples = Vec::with_capacity(msg_count);

            for _ in 0..msg_count {
                let start = Instant::now();
                match client.publish(subject.clone(), payload.clone()).await {
                    Ok(()) => {
                        samples.push(start.elapsed());
                        sent += 1;
                        bytes += payload_size as u64;
                    }
                    Err(_) => {
                        errors += 1;
                    }
                }
            }
            let _ = client.flush().await;

            WorkerOutcome {
                sent,
                received: sent,
                errors,
                bytes,
                samples,
            }
        });
    }

    collect_outcomes(run_index, origin, tasks).await
}

async fn collect_outcomes(
    run_index: usize,
    origin: Instant,
    mut tasks: JoinSet<WorkerOutcome>,
) -> Result<TestResult> {
    let mut sent = 0usize;
    let mut received = 0usize;
    let mut errors = 0usize;
    let mut bytes_transferred = 0u64;
    let mut all_samples = Vec::new();

    while let Some(res) = tasks.join_next().await {
        let outcome = res.context("worker task panicked")?;
        sent += outcome.sent;
        received += outcome.received;
        errors += outcome.errors;
        bytes_transferred += outcome.bytes;
        all_samples.extend(outcome.samples);
    }

    Ok(TestResult {
        run_index,
        sent,
        received,
        errors,
        bytes_transferred,
        elapsed: origin.elapsed(),
        latency: LatencyStats::from_samples(all_samples),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn distributes_messages_evenly() {
        assert_eq!(distribute_messages(10, 3), vec![4, 3, 3]);
        assert_eq!(distribute_messages(2, 5), vec![1, 1]);
        assert_eq!(distribute_messages(100, 4), vec![25, 25, 25, 25]);
    }
}
