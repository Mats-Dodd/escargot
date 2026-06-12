//! Worked examples for the escargot object-store KV walkthrough.
//!
//! Each step lives under `examples/step_NN/` as a multi-file example: the
//! implementation module plus a tiny `main.rs` that benchmarks it with the
//! shared [`bench`] harness. Run one with, e.g.:
//!
//! ```text
//! BENCH_BUCKET=my-bucket cargo run -p walkthrough --example step_01 --release
//! ```
