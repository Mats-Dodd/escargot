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
