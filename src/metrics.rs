use std::time::Duration;

#[derive(Debug, Clone, Default)]
pub struct LatencyStats {
    #[allow(dead_code)]
    pub count: usize,
    pub min: Duration,
    pub avg: Duration,
    pub p50: Duration,
    pub p95: Duration,
    pub p99: Duration,
    pub max: Duration,
}

impl LatencyStats {
    pub fn from_samples(mut samples: Vec<Duration>) -> Option<Self> {
        if samples.is_empty() {
            return None;
        }
        samples.sort_unstable();
        let count = samples.len();
        let total: Duration = samples.iter().copied().sum();
        let avg = total / (count as u32);
        let percentile = |p: f64| -> Duration {
            let idx = ((p / 100.0) * (count - 1) as f64).round() as usize;
            samples[idx.min(count - 1)]
        };
        Some(Self {
            count,
            min: samples[0],
            avg,
            p50: percentile(50.0),
            p95: percentile(95.0),
            p99: percentile(99.0),
            max: samples[count - 1],
        })
    }
}

#[derive(Debug, Clone)]
pub struct TestResult {
    pub run_index: usize,
    pub sent: usize,
    pub received: usize,
    pub errors: usize,
    pub bytes_transferred: u64,
    pub elapsed: Duration,
    pub latency: Option<LatencyStats>,
}

impl TestResult {
    pub fn msg_per_sec(&self) -> f64 {
        let secs = self.elapsed.as_secs_f64();
        if secs == 0.0 {
            return 0.0;
        }
        self.received as f64 / secs
    }

    pub fn mb_per_sec(&self) -> f64 {
        let secs = self.elapsed.as_secs_f64();
        if secs == 0.0 {
            return 0.0;
        }
        (self.bytes_transferred as f64 / (1024.0 * 1024.0)) / secs
    }

    pub fn print_line(&self) {
        let lat = match &self.latency {
            Some(l) => format!(
                "lat min={:>8} avg={:>8} p50={:>8} p95={:>8} p99={:>8} max={:>8}",
                fmt_duration(l.min),
                fmt_duration(l.avg),
                fmt_duration(l.p50),
                fmt_duration(l.p95),
                fmt_duration(l.p99),
                fmt_duration(l.max),
            ),
            None => "lat n/a".to_string(),
        };
        println!(
            "Run {:>3}: sent={:<6} recv={:<6} err={:<4} time={:>8} {:>10.1} msg/s {:>7.2} MiB/s | {}",
            self.run_index,
            self.sent,
            self.received,
            self.errors,
            fmt_duration(self.elapsed),
            self.msg_per_sec(),
            self.mb_per_sec(),
            lat
        );
    }
}

#[derive(Debug, Clone)]
pub struct AggregateSummary {
    pub total_runs: usize,
    pub total_sent: usize,
    pub total_received: usize,
    pub total_errors: usize,
    pub total_elapsed: Duration,
    pub avg_msg_per_sec: f64,
    pub min_msg_per_sec: f64,
    pub max_msg_per_sec: f64,
    pub avg_mb_per_sec: f64,
    pub avg_latency: Option<Duration>,
    pub max_latency: Option<Duration>,
}

impl AggregateSummary {
    pub fn from_results(results: &[TestResult]) -> Self {
        let total_runs = results.len();
        let total_sent = results.iter().map(|r| r.sent).sum();
        let total_received = results.iter().map(|r| r.received).sum();
        let total_errors = results.iter().map(|r| r.errors).sum();
        let total_elapsed: Duration = results.iter().map(|r| r.elapsed).sum();

        let rates: Vec<f64> = results.iter().map(|r| r.msg_per_sec()).collect();
        let avg_msg_per_sec = if rates.is_empty() {
            0.0
        } else {
            rates.iter().sum::<f64>() / rates.len() as f64
        };
        let min_msg_per_sec = rates.iter().copied().fold(f64::INFINITY, f64::min);
        let max_msg_per_sec = rates.iter().copied().fold(0.0_f64, f64::max);
        let avg_mb_per_sec = if results.is_empty() {
            0.0
        } else {
            results.iter().map(|r| r.mb_per_sec()).sum::<f64>() / results.len() as f64
        };

        let lat_avgs: Vec<Duration> = results
            .iter()
            .filter_map(|r| r.latency.as_ref().map(|l| l.avg))
            .collect();
        let avg_latency = if lat_avgs.is_empty() {
            None
        } else {
            Some(lat_avgs.iter().copied().sum::<Duration>() / lat_avgs.len() as u32)
        };
        let max_latency = results
            .iter()
            .filter_map(|r| r.latency.as_ref().map(|l| l.max))
            .max();

        Self {
            total_runs,
            total_sent,
            total_received,
            total_errors,
            total_elapsed,
            avg_msg_per_sec,
            min_msg_per_sec: if min_msg_per_sec.is_finite() {
                min_msg_per_sec
            } else {
                0.0
            },
            max_msg_per_sec,
            avg_mb_per_sec,
            avg_latency,
            max_latency,
        }
    }

    pub fn print(&self) {
        println!("\n=== Summary ({} runs) ===", self.total_runs);
        println!(
            "Messages   : sent={}, received={}, errors={}",
            self.total_sent, self.total_received, self.total_errors
        );
        println!("Total Time : {}", fmt_duration(self.total_elapsed));
        println!(
            "Throughput : avg={:.1} msg/s (min={:.1}, max={:.1}), avg={:.2} MiB/s",
            self.avg_msg_per_sec, self.min_msg_per_sec, self.max_msg_per_sec, self.avg_mb_per_sec
        );
        if let (Some(avg), Some(max)) = (self.avg_latency, self.max_latency) {
            println!(
                "Latency    : avg={}, max={}",
                fmt_duration(avg),
                fmt_duration(max)
            );
        }
    }
}

pub fn fmt_duration(d: Duration) -> String {
    let micros = d.as_micros();
    if micros < 1_000 {
        format!("{micros}µs")
    } else if micros < 1_000_000 {
        format!("{:.2}ms", micros as f64 / 1_000.0)
    } else {
        format!("{:.2}s", d.as_secs_f64())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn latency_percentiles_are_computed_correctly() {
        let samples: Vec<Duration> = (1..=100).map(Duration::from_millis).collect();
        let stats = LatencyStats::from_samples(samples).unwrap();
        assert_eq!(stats.count, 100);
        assert_eq!(stats.min, Duration::from_millis(1));
        assert_eq!(stats.max, Duration::from_millis(100));
        assert_eq!(stats.p50, Duration::from_millis(51));
        assert_eq!(stats.p95, Duration::from_millis(95));
        assert_eq!(stats.p99, Duration::from_millis(99));
    }

    #[test]
    fn format_duration_scales_units() {
        assert_eq!(fmt_duration(Duration::from_micros(42)), "42µs");
        assert_eq!(fmt_duration(Duration::from_micros(1500)), "1.50ms");
        assert_eq!(fmt_duration(Duration::from_millis(2250)), "2.25s");
    }

    #[test]
    fn aggregate_summary_combines_runs() {
        let r1 = TestResult {
            run_index: 1,
            sent: 100,
            received: 100,
            errors: 0,
            bytes_transferred: 1024 * 100,
            elapsed: Duration::from_secs(1),
            latency: LatencyStats::from_samples(vec![Duration::from_millis(10)]),
        };
        let r2 = TestResult {
            run_index: 2,
            sent: 100,
            received: 98,
            errors: 2,
            bytes_transferred: 1024 * 98,
            elapsed: Duration::from_secs(1),
            latency: LatencyStats::from_samples(vec![Duration::from_millis(20)]),
        };
        let summary = AggregateSummary::from_results(&[r1, r2]);
        assert_eq!(summary.total_runs, 2);
        assert_eq!(summary.total_sent, 200);
        assert_eq!(summary.total_received, 198);
        assert_eq!(summary.total_errors, 2);
        assert_eq!(summary.avg_latency, Some(Duration::from_millis(15)));
        assert_eq!(summary.max_latency, Some(Duration::from_millis(20)));
    }
}
