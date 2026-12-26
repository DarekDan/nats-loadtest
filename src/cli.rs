use clap::{Parser, ValueEnum};

pub const DEFAULT_SERVER: &str = "127.0.0.1";
pub const DEFAULT_PORT: u16 = 4222;
pub const DEFAULT_MONITOR_PORT: u16 = 8222;
pub const DEFAULT_TESTS: usize = 5;
pub const DEFAULT_MESSAGES: usize = 1000;
pub const DEFAULT_PAYLOAD_SIZE: usize = 256;
pub const DEFAULT_CONCURRENCY: usize = 1;
pub const DEFAULT_SUBJECT: &str = "loadtest";
pub const DEFAULT_TIMEOUT_SECS: u64 = 30;

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum TestMode {
    /// Publish messages and measure end-to-end delivery to subscribers
    PubSub,
    /// Send requests and measure round-trip reply latency
    ReqReply,
    /// Publish messages only (measure raw publish throughput)
    PubOnly,
}

impl std::fmt::Display for TestMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TestMode::PubSub => write!(f, "pub-sub"),
            TestMode::ReqReply => write!(f, "req-reply"),
            TestMode::PubOnly => write!(f, "pub-only"),
        }
    }
}

#[derive(Debug, Clone, Parser)]
#[command(
    name = "nats-loadtest",
    version,
    about = "Load test a NATS.io server with configurable target server, ports, and test count"
)]
pub struct Args {
    /// Target NATS server hostname, IP address, or full URL (e.g. nats://host:port)
    #[arg(short, long, default_value = DEFAULT_SERVER)]
    pub server: String,

    /// Target NATS client port (ignored if --server already includes a scheme and port)
    #[arg(short, long, default_value_t = DEFAULT_PORT)]
    pub port: u16,

    /// NATS HTTP monitoring port (used with --check-monitor)
    #[arg(long, default_value_t = DEFAULT_MONITOR_PORT)]
    pub monitor_port: u16,

    /// Number of test runs to execute
    #[arg(short = 'n', long, default_value_t = DEFAULT_TESTS, value_parser = parse_positive_usize)]
    pub tests: usize,

    /// Number of messages per test run (distributed across --concurrency workers)
    #[arg(short, long, default_value_t = DEFAULT_MESSAGES, value_parser = parse_positive_usize)]
    pub messages: usize,

    /// Payload size in bytes for each message
    #[arg(long, default_value_t = DEFAULT_PAYLOAD_SIZE, value_parser = parse_positive_usize)]
    pub payload_size: usize,

    /// Number of concurrent workers per test run
    #[arg(short, long, default_value_t = DEFAULT_CONCURRENCY, value_parser = parse_positive_usize)]
    pub concurrency: usize,

    /// Load test mode
    #[arg(long, value_enum, default_value_t = TestMode::PubSub)]
    pub mode: TestMode,

    /// Base subject prefix used for test messages
    #[arg(long, default_value = DEFAULT_SUBJECT)]
    pub subject: String,

    /// Timeout in seconds waiting for messages in each test run
    #[arg(long, default_value_t = DEFAULT_TIMEOUT_SECS)]
    pub timeout_secs: u64,

    /// Use TLS (tls://) when building the server URL from host and port
    #[arg(long, default_value_t = false)]
    pub tls: bool,

    /// Probe the NATS monitoring port (/healthz) before starting tests
    #[arg(long, default_value_t = false)]
    pub check_monitor: bool,

    /// Suppress console output during test execution (still prints the final summary)
    #[arg(long, default_value_t = false)]
    pub silent: bool,
}

fn parse_positive_usize(s: &str) -> Result<usize, String> {
    let val: usize = s
        .parse()
        .map_err(|_| format!("'{s}' is not a valid positive integer"))?;
    if val == 0 {
        return Err("value must be at least 1".to_string());
    }
    Ok(val)
}

impl Args {
    /// Builds the NATS connection URL from `--server`, `--port`, and `--tls`.
    /// If `--server` already contains a URL scheme (`://`), it is returned as-is.
    pub fn nats_url(&self) -> String {
        if self.server.contains("://") {
            return self.server.clone();
        }
        let scheme = if self.tls { "tls" } else { "nats" };
        let host = if self.server.contains(':') && !self.server.starts_with('[') {
            // Bare IPv6 address literal
            format!("[{}]", self.server)
        } else {
            self.server.clone()
        };
        format!("{scheme}://{host}:{}", self.port)
    }

    /// Extracts the host portion of `--server` for monitoring port probes.
    pub fn monitor_host(&self) -> String {
        let stripped = self
            .server
            .split_once("://")
            .map(|(_, rest)| rest)
            .unwrap_or(&self.server);
        let authority = stripped.split('/').next().unwrap_or(stripped);
        let without_auth = authority
            .rsplit_once('@')
            .map(|(_, hostport)| hostport)
            .unwrap_or(authority);

        if let Some(ipv6) = without_auth.strip_prefix('[') {
            if let Some((addr, _)) = ipv6.split_once(']') {
                return format!("[{addr}]");
            }
        }
        if without_auth.matches(':').count() == 1 {
            without_auth
                .split_once(':')
                .map(|(h, _)| h)
                .unwrap_or(without_auth)
                .to_string()
        } else if without_auth.contains(':') && !without_auth.starts_with('[') {
            format!("[{without_auth}]")
        } else {
            without_auth.to_string()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_build_standard_nats_url() {
        let args = Args::parse_from(["nats-loadtest"]);
        assert_eq!(args.nats_url(), "nats://127.0.0.1:4222");
        assert_eq!(args.monitor_port, 8222);
        assert_eq!(args.tests, 5);
        assert_eq!(args.mode, TestMode::PubSub);
    }

    #[test]
    fn custom_host_port_and_tls() {
        let args = Args::parse_from([
            "nats-loadtest",
            "--server",
            "nats.example.com",
            "--port",
            "4333",
            "--monitor-port",
            "8333",
            "--tests",
            "10",
            "--tls",
        ]);
        assert_eq!(args.nats_url(), "tls://nats.example.com:4333");
        assert_eq!(args.monitor_host(), "nats.example.com");
        assert_eq!(args.monitor_port, 8333);
        assert_eq!(args.tests, 10);
    }

    #[test]
    fn full_url_is_preserved() {
        let args = Args::parse_from(["nats-loadtest", "-s", "nats://demo.nats.io:4222", "-n", "3"]);
        assert_eq!(args.nats_url(), "nats://demo.nats.io:4222");
        assert_eq!(args.monitor_host(), "demo.nats.io");
        assert_eq!(args.tests, 3);
    }

    #[test]
    fn ipv6_host_is_bracketed() {
        let args = Args::parse_from(["nats-loadtest", "-s", "::1", "-p", "4222"]);
        assert_eq!(args.nats_url(), "nats://[::1]:4222");
        assert_eq!(args.monitor_host(), "[::1]");
    }

    #[test]
    fn silent_flag_defaults_false_and_enables() {
        let default_args = Args::parse_from(["nats-loadtest"]);
        assert!(!default_args.silent);

        let silent_args = Args::parse_from(["nats-loadtest", "--silent"]);
        assert!(silent_args.silent);
    }
}
