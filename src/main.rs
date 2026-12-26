mod cli;
mod metrics;
mod runner;

use anyhow::Result;
use clap::Parser;

use cli::Args;
use metrics::AggregateSummary;

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();

    if !args.silent {
        println!("=== NATS Load Test ===");
        println!("Target      : {}", args.nats_url());
        println!("Monitor Port: {}", args.monitor_port);
        println!("Mode        : {}", args.mode);
        println!("Tests       : {}", args.tests);
        println!(
            "Workload    : {} msgs/test, {} bytes/msg, {} worker(s)",
            args.messages, args.payload_size, args.concurrency
        );
        println!("Subject     : {}\n", args.subject);
    }

    if args.check_monitor {
        let host = args.monitor_host();
        match runner::check_monitor_health(&host, args.monitor_port).await {
            Ok(status) => {
                if !args.silent {
                    println!("Monitor /healthz ({host}:{}): {status}\n", args.monitor_port);
                }
            }
            Err(err) => {
                if !args.silent {
                    eprintln!(
                        "Warning: monitor probe failed ({host}:{}): {err}\n",
                        args.monitor_port
                    );
                }
            }
        }
    }

    let results = runner::run_all_tests(&args).await?;
    let summary = AggregateSummary::from_results(&results);
    summary.print();

    Ok(())
}
