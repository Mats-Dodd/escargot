//! Shared benchmark harness for the escargot walkthrough.
//!
//! Every step builds its [`Kv`] and hands a factory to [`run_from_env`], which
//! drives the *same* fixed workload against real S3 and reports the numbers
//! that tell the story: throughput and latency (the contention wall) plus CAS
//! retries, request counts, and byte volume (the data-layout wall).
//!
//! The workload is deliberately simple and identical across steps: for writer
//! counts 1..=N, spawn that many writers over *disjoint* key ranges and have
//! each issue a fixed number of `put`s. Disjoint keys should not contend, so
//! any retries we observe are pure artifacts of the design under test.

mod metered;

pub use metered::{MeteredStore, Metrics, MetricsSnapshot};

use std::env;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use bytes::Bytes;
use kv::{Kv, KvError};
use metered::as_u64;
use object_storage::aws::AmazonS3Builder;
use object_storage::{ObjectStore, path::Path};
use tokio::sync::Barrier;
use tokio::task::JoinSet;

/// Builds the [`Kv`] under test on top of the supplied (metered) store.
type KvFactory = dyn Fn(Arc<dyn ObjectStore>, Path) -> Arc<dyn Kv + Send + Sync>;

/// Knobs for a benchmark run, sourced from the environment.
#[derive(Debug, Clone)]
pub struct BenchConfig {
    /// Target S3 bucket (`BENCH_BUCKET`).
    pub bucket: String,
    /// Key prefix for this run's objects (`BENCH_PREFIX`).
    pub prefix: String,
    /// Largest writer count to sweep up to (`BENCH_MAX_WRITERS`).
    pub max_writers: usize,
    /// Operations performed by each writer (`BENCH_OPS`).
    pub ops_per_writer: usize,
    /// Value size in bytes for each `put` (`BENCH_VALUE_SIZE`).
    pub value_size: usize,
}

impl BenchConfig {
    /// Reads configuration from the environment, requiring `BENCH_BUCKET`.
    pub fn from_env() -> Result<Self> {
        Ok(Self {
            bucket: env::var("BENCH_BUCKET")
                .context("BENCH_BUCKET must name the target S3 bucket")?,
            prefix: env::var("BENCH_PREFIX").unwrap_or_else(|_| "escargot-bench".to_owned()),
            max_writers: parse_env("BENCH_MAX_WRITERS", 4)?,
            ops_per_writer: parse_env("BENCH_OPS", 200)?,
            value_size: parse_env("BENCH_VALUE_SIZE", 256)?,
        })
    }
}

fn parse_env(key: &str, default: usize) -> Result<usize> {
    match env::var(key) {
        Ok(raw) => raw
            .parse()
            .with_context(|| format!("{key} must be a non-negative integer")),
        Err(_) => Ok(default),
    }
}

/// Runs the walkthrough benchmark for the [`Kv`] produced by `make_kv`.
///
/// Sweeps writer counts `1..=max_writers`, each over a fresh key prefix, and
/// prints a report comparing the runs.
pub async fn run_from_env<F>(make_kv: F) -> Result<()>
where
    F: Fn(Arc<dyn ObjectStore>, Path) -> Arc<dyn Kv + Send + Sync> + 'static,
{
    // Load a local `.env` if present so credentials and knobs can live in a
    // file rather than the shell. Real environment variables still win.
    dotenvy::dotenv().ok();

    let config = BenchConfig::from_env()?;
    let store = build_s3_store(&config)?;
    let run_id = unique_run_id();

    let mut rows = Vec::with_capacity(config.max_writers);
    for writers in 1..=config.max_writers {
        rows.push(run_one(&make_kv, &store, &config, run_id, writers).await?);
    }

    print_report(&config, &rows);
    Ok(())
}

fn build_s3_store(config: &BenchConfig) -> Result<Arc<dyn ObjectStore>> {
    let s3 = AmazonS3Builder::from_env()
        .with_bucket_name(config.bucket.clone())
        .build()
        .context("failed to build S3 client; check AWS_REGION and credentials")?;
    Ok(Arc::new(s3))
}

fn unique_run_id() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_nanos())
        .unwrap_or_default()
}

/// Latency and store metrics for one phase (writes or reads) of a run.
struct PhaseStats {
    wall: Duration,
    latencies_us: Vec<u64>,
    errors: usize,
    metrics: MetricsSnapshot,
}

/// Results of a single writer-count run, split into write and read phases.
struct Row {
    writers: usize,
    total_ops: usize,
    conflicts: usize,
    writes: PhaseStats,
    reads: PhaseStats,
}

async fn run_one(
    make_kv: &KvFactory,
    base: &Arc<dyn ObjectStore>,
    config: &BenchConfig,
    run_id: u128,
    writers: usize,
) -> Result<Row> {
    let metered = MeteredStore::new(Arc::clone(base));
    let metrics = metered.metrics();
    let store: Arc<dyn ObjectStore> = Arc::new(metered);

    let prefix = Path::from(format!("{}/run-{run_id}/writers-{writers}", config.prefix));
    let kv = make_kv(store, prefix);

    let value = Bytes::from(vec![0xAB_u8; config.value_size]);
    let ops = config.ops_per_writer;

    // --- write phase: each writer fills its own disjoint key range ---
    let barrier = Arc::new(Barrier::new(writers));
    let mut tasks = JoinSet::new();
    for writer in 0..writers {
        let kv = Arc::clone(&kv);
        let barrier = Arc::clone(&barrier);
        let value = value.clone();
        tasks.spawn(async move {
            barrier.wait().await;
            let mut latencies = Vec::with_capacity(ops);
            let mut conflicts = 0_usize;
            let mut errors = 0_usize;
            for i in 0..ops {
                let key = format!("writer-{writer}/key-{i}");
                let start = Instant::now();
                match kv.put(&key, value.clone()).await {
                    Ok(()) => latencies.push(elapsed_us(start)),
                    Err(KvError::Conflict) => conflicts += 1,
                    Err(_) => errors += 1,
                }
            }
            (latencies, conflicts, errors)
        });
    }

    let write_start = Instant::now();
    let mut write_latencies = Vec::with_capacity(writers * ops);
    let mut conflicts = 0;
    let mut write_errors = 0;
    while let Some(result) = tasks.join_next().await {
        let (latencies, task_conflicts, task_errors) = result.context("writer task panicked")?;
        write_latencies.extend(latencies);
        conflicts += task_conflicts;
        write_errors += task_errors;
    }
    let write_wall = write_start.elapsed();
    let after_writes = metrics.snapshot();

    // --- read phase: each writer reads back every key it wrote ---
    let barrier = Arc::new(Barrier::new(writers));
    let mut tasks = JoinSet::new();
    for writer in 0..writers {
        let kv = Arc::clone(&kv);
        let barrier = Arc::clone(&barrier);
        tasks.spawn(async move {
            barrier.wait().await;
            let mut latencies = Vec::with_capacity(ops);
            let mut errors = 0_usize;
            for i in 0..ops {
                let key = format!("writer-{writer}/key-{i}");
                let start = Instant::now();
                match kv.get(&key).await {
                    Ok(Some(_)) => latencies.push(elapsed_us(start)),
                    // A miss is unexpected (we just wrote the key) but still a
                    // completed read; count it as an error, not a sample.
                    Ok(None) | Err(_) => errors += 1,
                }
            }
            (latencies, errors)
        });
    }

    let read_start = Instant::now();
    let mut read_latencies = Vec::with_capacity(writers * ops);
    let mut read_errors = 0;
    while let Some(result) = tasks.join_next().await {
        let (latencies, task_errors) = result.context("reader task panicked")?;
        read_latencies.extend(latencies);
        read_errors += task_errors;
    }
    let read_wall = read_start.elapsed();
    let read_metrics = metrics_delta(metrics.snapshot(), after_writes);

    Ok(Row {
        writers,
        total_ops: writers * ops,
        conflicts,
        writes: PhaseStats {
            wall: write_wall,
            latencies_us: write_latencies,
            errors: write_errors,
            metrics: after_writes,
        },
        reads: PhaseStats {
            wall: read_wall,
            latencies_us: read_latencies,
            errors: read_errors,
            metrics: read_metrics,
        },
    })
}

/// Field-wise `end - start`, for attributing metrics to a single phase.
fn metrics_delta(end: MetricsSnapshot, start: MetricsSnapshot) -> MetricsSnapshot {
    MetricsSnapshot {
        get_requests: end.get_requests.saturating_sub(start.get_requests),
        put_requests: end.put_requests.saturating_sub(start.put_requests),
        delete_requests: end.delete_requests.saturating_sub(start.delete_requests),
        list_requests: end.list_requests.saturating_sub(start.list_requests),
        cas_conflicts: end.cas_conflicts.saturating_sub(start.cas_conflicts),
        bytes_up: end.bytes_up.saturating_sub(start.bytes_up),
        bytes_down: end.bytes_down.saturating_sub(start.bytes_down),
    }
}

fn elapsed_us(start: Instant) -> u64 {
    u64::try_from(start.elapsed().as_micros()).unwrap_or(u64::MAX)
}

/// Nearest-rank quantile (`num/den`) of an ascending-sorted slice.
fn quantile(sorted: &[u64], num: u64, den: u64) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    let last = sorted.len() - 1;
    let idx = usize::try_from(as_u64(last).saturating_mul(num) / den).unwrap_or(last);
    sorted.get(idx).copied().unwrap_or(0)
}

fn fmt_ms(micros: u64) -> String {
    format!("{}.{:03}", micros / 1000, micros % 1000)
}

fn fmt_mib(bytes: u64) -> String {
    let mib = 1024 * 1024;
    format!("{}.{:02}", bytes / mib, bytes % mib * 100 / mib)
}

fn fmt_kib(bytes: u64) -> String {
    format!("{}.{:02}", bytes / 1024, bytes % 1024 * 100 / 1024)
}

#[allow(
    clippy::as_conversions,
    clippy::cast_precision_loss,
    reason = "throughput is a human-facing approximation, not used for further computation"
)]
fn throughput(ops: usize, wall: Duration) -> f64 {
    let secs = wall.as_secs_f64();
    if secs > 0.0 { ops as f64 / secs } else { 0.0 }
}

#[allow(
    clippy::as_conversions,
    clippy::cast_precision_loss,
    reason = "amplification ratio is human-facing only"
)]
fn ratio(numerator: u64, denominator: usize) -> f64 {
    if denominator == 0 {
        0.0
    } else {
        numerator as f64 / denominator as f64
    }
}

fn print_report(config: &BenchConfig, rows: &[Row]) {
    println!();
    println!(
        "escargot bench  bucket={}  prefix={}  ops/writer={}  value={}B",
        config.bucket, config.prefix, config.ops_per_writer, config.value_size
    );

    println!("\nWRITES");
    println!(
        "{:>2}  {:>6}  {:>7}  {:>9}  {:>8}  {:>8}  {:>8}  {:>7}  {:>9}  {:>6}  {:>9}  {:>10}",
        "W",
        "ops",
        "wall(s)",
        "ops/s",
        "p50ms",
        "p99ms",
        "p999ms",
        "maxms",
        "retries",
        "conf",
        "PUT",
        "up/op(KiB)",
    );
    for row in rows {
        let mut sorted = row.writes.latencies_us.clone();
        sorted.sort_unstable();
        let m = row.writes.metrics;
        let up_per_op = m.bytes_up.checked_div(as_u64(row.total_ops)).unwrap_or(0);
        println!(
            "{:>2}  {:>6}  {:>7.2}  {:>9.1}  {:>8}  {:>8}  {:>8}  {:>7}  {:>9}  {:>6}  {:>9}  {:>10}",
            row.writers,
            row.total_ops,
            row.writes.wall.as_secs_f64(),
            throughput(sorted.len(), row.writes.wall),
            fmt_ms(quantile(&sorted, 50, 100)),
            fmt_ms(quantile(&sorted, 99, 100)),
            fmt_ms(quantile(&sorted, 999, 1000)),
            fmt_ms(sorted.last().copied().unwrap_or(0)),
            m.cas_conflicts,
            row.conflicts,
            m.put_requests,
            fmt_kib(up_per_op),
        );
    }

    println!("\nREADS (read-back of every written key)");
    println!(
        "{:>2}  {:>6}  {:>7}  {:>9}  {:>8}  {:>8}  {:>8}  {:>7}  {:>9}  {:>11}  {:>9}",
        "W",
        "reads",
        "wall(s)",
        "reads/s",
        "p50ms",
        "p99ms",
        "p999ms",
        "maxms",
        "GET",
        "GET/read",
        "down(MiB)",
    );
    for row in rows {
        let mut sorted = row.reads.latencies_us.clone();
        sorted.sort_unstable();
        let m = row.reads.metrics;
        println!(
            "{:>2}  {:>6}  {:>7.2}  {:>9.1}  {:>8}  {:>8}  {:>8}  {:>7}  {:>9}  {:>11.1}  {:>9}",
            row.writers,
            row.total_ops,
            row.reads.wall.as_secs_f64(),
            throughput(sorted.len(), row.reads.wall),
            fmt_ms(quantile(&sorted, 50, 100)),
            fmt_ms(quantile(&sorted, 99, 100)),
            fmt_ms(quantile(&sorted, 999, 1000)),
            fmt_ms(sorted.last().copied().unwrap_or(0)),
            m.get_requests,
            ratio(m.get_requests, row.total_ops),
            fmt_mib(m.bytes_down),
        );
    }

    let write_failures: usize = rows.iter().map(|row| row.writes.errors).sum();
    let read_failures: usize = rows.iter().map(|row| row.reads.errors).sum();
    if write_failures > 0 || read_failures > 0 {
        println!("\nwarning: {write_failures} write error(s), {read_failures} read miss/error(s)");
    }
    println!();
}
