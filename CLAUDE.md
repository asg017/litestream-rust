# CLAUDE.md — Claude Code Project Instructions

## Project

Rust rewrite of Litestream (SQLite disaster recovery via WAL replication).

## Key Files
- `PLAN.md` — Full implementation plan with architecture details
- `TODO.md` — Tracked TODO list with checkboxes
- `AGENTS.md` — Coding standards for AI agents

## Commands

### Before every commit, run:
```sh
cargo fmt --all
cargo clippy --workspace -- -D warnings
cargo test --workspace
```

### Build
```sh
cargo build --workspace
```

### Test a specific crate
```sh
cargo test -p litestream-sqlite
```

## Architecture Notes

- Workspace root: `Cargo.toml` at repo root
- Crates live in `crates/`
- Reference Go code is in `litestream/` (gitignored, read-only reference)
- Reference Rust VFS code is in `litevfs/` (gitignored, read-only reference)
- Foundation crates (sqlite, wal, ltx) are sync-only, no tokio
- `litestream-sqlite` is `no_std` compatible
- All storage backends implement `ReplicaClient` trait
- Use `object_store::memory::InMemory` for test storage

## Style
- `thiserror` for library errors, `anyhow` for binaries
- `tracing` for logging
- `clap` derive for CLI
- No `unsafe` without `// SAFETY:` comments
- Imperative commit messages
