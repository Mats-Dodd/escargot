# AGENTS.md

Instructions for coding agents working in this repository.

## Project Context

This is the `escargot` Rust workspace.

When researching or planning, provide clean context and relevant code snippets in chat so
humans and agents can get on the same page before implementation.

```markdown
When writing code these are the top 3 considerations

1. Make illegal states unrepresentable, not unrepresented. Lean heavily on domain modelling to parse, not validate.
2. Determinism is non-negotiable; everything non-deterministic is an injected trait.
3. Bug != failure; pick panic! or Result deliberately per error. Be Result-heavy with explicit expect calls only when system invariants are violated.
```

## Coding Style

`CODING_PRINCIPLES.md` is the canonical, mandatory description of how we write code here:
domain modelling, errors and panics, determinism, module and crate structure, testing,
concurrency, dependencies, performance, and naming. Read it before writing code and follow
it.

The top three considerations above are the north star; `CODING_PRINCIPLES.md` is the
working-out of them. Use TigerStyle as inspiration, not a literal transplant; the goals are
safety, performance, and developer experience, in that order.

## Tooling

- Use the `just` task runner for workspace commands, for example `just test`.
- Use `cargo nextest` for workspace test runs.
- Backward compatibility is not a concern.
