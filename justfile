default:
    just --list

fmt:
    cargo fmt --all

fmt-check:
    cargo fmt --all --check

check: fmt-check clippy
    cargo check --workspace --all-targets

clippy:
    cargo clippy --workspace --all-targets --all-features

test:
    cargo nextest run --workspace --no-tests pass

doctest:
    cargo test --workspace --doc

ci: check test doctest

# Run a walkthrough step's benchmark against real S3 (requires BENCH_BUCKET + AWS creds).
bench step="step_01":
    cargo run -p walkthrough --example {{step}} --release
