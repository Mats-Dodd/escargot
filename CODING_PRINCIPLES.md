# Coding Principles

This document is the canonical description of how we write code in this repository. It is
mandatory, not aspirational. New code follows it; existing code is migrated toward it.
`AGENTS.md` defers to this document on coding style.

The rules here use MUST / SHOULD deliberately. MUST is a hard requirement. SHOULD is a
strong default that requires a stated reason to break.

## North Star

When writing code these are the top three considerations, in order:

1. **Make illegal states unrepresentable, not unrepresented.** Lean heavily on domain
   modelling to parse, not validate.
2. **Determinism is non-negotiable.** Everything non-deterministic is an injected trait.
3. **Bug != failure.** Pick `panic!` or `Result` deliberately per error. Be `Result`-heavy,
   with explicit `expect` calls only when a system invariant is violated.

Safety beats performance beats developer experience when they conflict, but a cheap clone
that clarifies ownership beats a borrow that obscures it. Clarity is part of safety.

## 1. Domain Modeling: Parse, Don't Validate

- You MUST make illegal states unrepresentable in the type system before reaching for a
  runtime check. Prefer a closed `enum` over a `bool` plus an `Option`; prefer a type that
  cannot hold a bad value over a function that rejects one.
- You MUST enforce invariants at construction and then trust them inward. A value parsed
  into a domain type does not get re-validated by consumers.
- A newtype MUST carry an invariant or a distinct meaning to justify its existence.
  Wrapping a `String` in a struct that validates nothing is ceremony.
- Conversions are the one way in. Constructing a domain value from raw or foreign data MUST
  go through `TryFrom` / `FromStr` for fallible parsing or `From` for infallible widening.
  Reserve inherent constructors for cases where one type is built from several distinct
  sources that need separate error contexts.
- Integer conversions are fallible by default; `as` MUST NOT appear on integers. Use
  `From` / `Into` for widening that cannot lose information and `TryFrom` / `try_into` for
  everything else.
- You MUST validate data at boundaries, close to where it crosses into a new layer: path
  values, headers, wire bytes, object identifiers, storage paths, and bytes read back from
  persistence.
- Get the nouns right. Use domain terms over generic names like `item`, `manager`, or
  `data`.

## 2. Errors and Panics

- `Result` is the default. Use `panic!`, `expect`, and `assert!` only for violated
  in-process invariants: programmer errors that cannot happen unless the code is wrong.
- Data crossing a durability, filesystem, process, or network boundary is a failure, not a
  bug. Return a typed `Result` variant for contradiction or corruption from the outside
  world.
- Every `expect` MUST document the invariant it guards:

  ```rust
  #[expect(clippy::expect_used, reason = "invariant: <why this cannot fail>")]
  ```

- Error enums MUST mirror the caller's decision, not implementation details. If two
  variants are always handled identically by callers, merge them.
- Foreign error types MUST NOT leak across a crate's public API. Convert them at the
  boundary and preserve the source chain with `#[source]`.
- Prefer positive invariants and split compound assertions:

  ```rust
  assert!(index < len);
  assert!(len <= capacity);
  ```

- Public error enums and public `*Options` / outcome structs SHOULD be `#[non_exhaustive]`.
- A non-`Result` value whose whole purpose is to be acted on MUST carry `#[must_use]`.

## 3. Determinism

- All non-determinism, including wall-clock time, randomness, ID generation, filesystem
  access, network access, and process execution, MUST enter through an injected trait or
  explicit boundary.
- Library code SHOULD NOT call ambient globals like `SystemTime::now()`, random number
  generators, or direct I/O APIs unless that crate owns the boundary. Prefer small traits
  and deterministic test implementations.
- Tests for deterministic systems SHOULD pin the seed, oracle, and failure condition so a
  degenerate no-op test cannot pass silently.

## 4. Module and Crate Structure

- A crate is defined by its public surface. `lib.rs` MUST expose only the names a caller
  needs, preferably via explicit `pub use`. Everything else MUST be `pub(crate)` or
  tighter.
- One responsibility per module. Split by responsibility when a module no longer fits in
  your head.
- Unit tests for pure logic MUST live in a sibling file attached with the path attribute:

  ```rust
  #[cfg(test)]
  #[path = "name_tests.rs"]
  mod tests;
  ```

- Introduce a trait boundary where you need substitutability or where one protocol is
  shared across families. Do not generalize speculatively; abstract on the second concrete
  case.
- Default to concrete signatures: borrowed parameters (`&str`, `&[u8]`, `&DomainType`)
  and owned returns. Reach for generic bounds only when a second caller shape exists.
- Keep control-plane code distinct from data-plane code.

## 5. Testing

- Tests MUST exercise behavior at the public interface wherever possible. If a test names a
  private type, it is a unit test and belongs in a sibling `#[path]` module. If it names
  only public items, it belongs in `tests/`.
- The majority of tests SHOULD happen at the interface/integration level.
- For stateful crates, prefer model-based testing: run the real system and a simple oracle
  in lockstep and assert they agree.
- Deterministic tests MUST state their method: the seed model, the oracle, and what would
  prove the test degenerate.
- Do not test what the type system already guarantees.
- Test names describe behavior in plain language.

## 6. Concurrency and Async

- Do not hold a lock across `.await` unless the lock is designed for it and the critical
  section is intentionally small.
- All fan-out MUST be bounded by a named constant.
- Make the linearization or commit point of a protocol explicit and single.
- Steps that may run more than once MUST be idempotent.
- Clone semantics are deliberate. Use `Arc::clone` to make shared ownership obvious.

## 7. Dependencies and Adapter Boundaries

- Wrap external dependencies in the narrow contract actually used rather than threading
  their types through the codebase.
- Foreign types from a dependency MUST NOT appear in a crate's public API unless that crate
  is explicitly an adapter for that dependency.
- Keep dependencies boring and justified. Prefer the standard library and existing
  workspace dependencies. A new dependency requires a reason why the existing toolbox is
  insufficient and what risk it carries.

## 8. Performance

- Do a back-of-the-envelope sketch before adding storage layouts, scans, caches, queues, or
  background work. Think in memory, CPU, I/O, network, latency, and bandwidth.
- Optimize the slowest constrained resource first.
- Batch work where APIs allow, but keep batches bounded.
- Make expensive operations obvious at the call site. Names should reveal scans, opens,
  network I/O, and persistence.
- Put bounds on all work: request bodies, scans, retries, queues, and background tasks have
  a documented or caller-imposed limit.

## 9. Naming and Comments

- Comments explain why, never what. Code shows what changed; comments and design docs
  preserve why.
- Include units and qualifiers as suffixes: `latency_ms_max`, `body_bytes_max`,
  `repo_count`.
- Do not abbreviate unless the abbreviation is standard in the domain.
- Avoid duplicate state that can drift. If state is cached, document its ownership,
  invalidation, and bounds.

## Mechanical Enforcement

Workspace lints enforce the baseline: unsafe code is denied, missing docs and public API
leaks are warned, `unwrap` is denied, and risky patterns such as integer `as` conversions,
indexing, bare panics, `todo!`, and wildcard imports are called out. Promote prose rules to
lints whenever the pattern is stable enough to enforce mechanically.
