# Litestream Rust Rewrite — TODO

> Track progress here. Check boxes as work completes.

## Phase 1: Foundation Crates (No I/O, Pure Logic)

- [ ] **1.1 `litestream-sqlite`** — SQLite format constants & utilities
  - [ ] Constants: `HEADER_SIZE`, `WAL_HEADER_SIZE`, `WAL_FRAME_HEADER_SIZE`, `LOCK_PAGE_NUM`
  - [ ] `read_page_size(db_header: &[u8]) -> u32`
  - [ ] `wal_checksum()` — port from Go `wal_reader.go`
  - [ ] `is_lock_page()` helper
  - [ ] Unit tests against known checksums from Go test suite

- [ ] **1.2 `litestream-wal`** — SQLite WAL file parser
  - [ ] `WalHeader` struct + parsing
  - [ ] `WalFrame` struct + parsing
  - [ ] `WalReader<R>` with `read_frame()` iterator
  - [ ] `page_map()` — build page_no -> offset index
  - [ ] Checksum validation during frame reads
  - [ ] Unit tests parsing real WAL files

- [ ] **1.3 `litestream-ltx`** — LTX file format
  - [ ] `LtxHeader` and `LtxTrailer` structs
  - [ ] `LtxReader<R>` — streaming reader
  - [ ] `LtxWriter<W>` — streaming writer with CRC-64 ECMA
  - [ ] `LtxCompactor` — merge multiple LTX files
  - [ ] `FileInfo` and `LtxFileIterator` trait
  - [ ] Roundtrip tests (write -> read = identity)
  - [ ] Evaluate existing `litetx` crate for reuse

## Phase 2: Storage Layer

- [ ] **2.1 `litestream-storage`** — ReplicaClient trait + object_store adapter
  - [ ] `ReplicaClient` async trait definition
  - [ ] `ObjectStoreBackend` wrapping `object_store::ObjectStore`
  - [ ] Path layout: `{prefix}/ltx/{level:04x}/{min_txid:016x}-{max_txid:016x}.ltx`
  - [ ] `ltx_files()` — list with optional metadata
  - [ ] `open_ltx_file()` — range reads
  - [ ] `write_ltx_file()` — put with multipart support
  - [ ] `delete_ltx_files()` and `delete_all()`
  - [ ] Tests with `InMemory` backend

- [ ] **2.2 `litestream-sftp`** — SFTP backend
  - [ ] Implement `ReplicaClient` using `russh` + `russh-sftp`
  - [ ] Connection pooling / keepalive
  - [ ] Integration tests (feature-gated)

- [ ] **2.3 `litestream-nats`** — NATS JetStream backend
  - [ ] Implement `ReplicaClient` using `async-nats`
  - [ ] JetStream object store mapping
  - [ ] Integration tests (feature-gated)

## Phase 3: Core Library

- [ ] **3.1 `litestream-core`** — DB, Replica, Store, Compactor
  - [ ] `DB::open()` — open SQLite, detect page size, set up WAL monitoring
  - [ ] `DB::sync()` — read WAL, generate LTX, push to replica
  - [ ] `DB::checkpoint()` — 3-tier checkpoint strategy
  - [ ] `DB::restore()` — download LTX files, rebuild database
  - [ ] `Replica` — sync loop with exponential backoff
  - [ ] `Store` — manage multiple DBs
  - [ ] `Compactor` — level-based LTX compaction
  - [ ] `Config` — YAML config parsing (serde)
  - [ ] Graceful shutdown with `CancellationToken`
  - [ ] Full replication cycle integration test

## Phase 4: Server & CLI

- [ ] **4.1 `litestream-server`** — Unix socket HTTP API
  - [ ] Axum router with Unix socket listener
  - [ ] POST /register, /unregister, /start, /stop, /sync
  - [ ] GET /txid, /list, /info
  - [ ] Integration tests

- [ ] **4.2 `litestream-cli`** — Full CLI (1:1 Go parity)
  - [ ] `replicate` command with `-exec` subprocess management
  - [ ] `restore` command with `-f` follow mode
  - [ ] `sync`, `ltx`, `databases`, `reset`, `status`, `version`
  - [ ] Config file loading and env var expansion
  - [ ] Signal handling (SIGHUP reload, SIGINT/SIGTERM shutdown)

- [ ] **4.3 `litestream-local`** — Simple local-only CLI
  - [ ] Same commands, `file://` URLs only
  - [ ] Minimal dependency footprint

## Phase 5: VFS Extension

- [ ] **5.1 `litestream-vfs`** — SQLite VFS for read replicas
  - [ ] Adapt `litevfs/` pager for `ReplicaClient`
  - [ ] LTX page index for page-level lookups
  - [ ] LRU page cache (configurable, default 10MB)
  - [ ] Background polling for new LTX files
  - [ ] WAL mode support
  - [ ] Optional write support
  - [ ] Optional hydration (background full restore)

## Phase 6: Testing & Hardening

- [ ] Integration tests with real cloud backends (S3, GCS, Azure, SFTP)
- [ ] Fuzz targets: LTX parsing, WAL parsing, restore with corrupted data
- [ ] Stress tests: concurrent writer + 64 readers on VFS
- [ ] Property-based tests: LTX roundtrip, WAL checksums, compaction invariants
- [ ] Cross-compatibility: Go <-> Rust LTX file interchange
- [ ] Performance benchmarks: WAL parsing, LTX throughput, replication latency

## Infrastructure

- [x] Workspace Cargo.toml
- [x] `.gitignore` (ignore reference dirs)
- [x] `PLAN.md` — full implementation plan
- [x] `TODO.md` — this file
- [x] `AGENTS.md` — AI agent coding guidelines
- [x] `CLAUDE.md` — Claude Code project instructions
- [x] Pre-commit hooks (fmt + test)
- [ ] CI pipeline (GitHub Actions)
- [ ] Fuzz CI (scheduled)
- [ ] Release workflow
