# Litestream Rust Rewrite — TODO

> Track progress here. Check boxes as work completes.

## Phase 1: Foundation Crates (No I/O, Pure Logic)

- [x] **1.1 `ritestream-sqlite`** — SQLite format constants & utilities
  - [x] Constants: `HEADER_SIZE`, `WAL_HEADER_SIZE`, `WAL_FRAME_HEADER_SIZE`
  - [x] `read_page_size(db_header: &[u8]) -> u32`
  - [x] `wal_checksum()` — port from Go `wal_reader.go`
  - [x] `is_lock_page()` helper
  - [x] `is_native_endian()` helper
  - [x] Unit tests (11 tests)

- [x] **1.2 `ritestream-wal`** — SQLite WAL file parser
  - [x] `WalHeader` struct + parsing
  - [x] `WalFrame` struct + parsing
  - [x] `WalReader<R>` with `read_frame()` iterator
  - [x] `page_map()` — build page_no -> offset index
  - [x] Checksum validation during frame reads
  - [x] Unit tests (6 tests)

- [x] **1.3 `ritestream-ltx`** — LTX file format
  - [x] `LtxHeader` and `LtxTrailer` structs
  - [x] `LtxReader<R>` — streaming reader
  - [x] `LtxWriter<W>` — streaming writer with CRC-64 ECMA
  - [x] `compact()` — merge multiple LTX files (latest page wins, sorted output)
  - [x] `format_filename()` / `parse_filename()` / `format_level()` helpers
  - [x] `FileInfo` and `LtxFileIterator` trait
  - [x] Roundtrip tests, compaction tests, filename tests (15 tests)
  - [x] Evaluate existing `litetx` crate for reuse (ours is more feature-complete)

## Phase 2: Storage Layer

- [x] **2.1 `ritestream-storage`** — ReplicaClient trait + object_store adapter
  - [x] `ReplicaClient` async trait definition
  - [x] `ObjectStoreBackend` wrapping `object_store::ObjectStore`
  - [x] Path layout: `{prefix}/{level:04x}/{min_txid:016x}-{max_txid:016x}.ltx`
  - [x] `ltx_files()` — list with seek filter, sorted by min_txid
  - [x] `open_ltx_file()` — full read, range reads, offset reads
  - [x] `write_ltx_file()` — put with timestamp extraction from LTX header
  - [x] `delete_ltx_files()` and `delete_all()` (idempotent)
  - [x] Tests with `InMemory` backend (11 tests)

- [x] **2.2 `ritestream-sftp`** — SFTP backend
  - [x] Implement `ReplicaClient` using `russh` + `russh-sftp`
  - [x] SSH key and password auth
  - [x] Unit tests (4 tests)
  - [x] Connection pooling / keepalive
  - [x] Integration tests (feature-gated)

- [x] **2.3 `ritestream-nats`** — NATS JetStream backend
  - [x] Implement `ReplicaClient` using `async-nats`
  - [x] JetStream object store mapping
  - [x] Unit tests (5 tests)
  - [x] Integration tests (feature-gated)

## Phase 3: Core Library

- [x] **3.1 `ritestream-core`** — DB, Replica, Store, Compactor
  - [x] `Config` — YAML config parsing with Go-style duration strings (6 tests)
  - [x] `DB` struct with open/close, page size detection, config defaults (12 tests)
  - [x] `Replica` struct with exponential backoff, position tracking (5 tests)
  - [x] `Store` struct managing multiple DBs from config (3 tests)
  - [x] `Pos` type for replication position (2 tests)
  - [x] Graceful shutdown with `CancellationToken`
  - [x] `sync::generate_ltx_from_wal()` — WAL frames to LTX (3 tests)
  - [x] `sync::generate_ltx_from_db()` — full DB snapshot to LTX (2 tests)
  - [x] `sync::apply_ltx_to_db()` — apply LTX pages to rebuild DB (3 tests)
  - [x] `sync::restore_from_replica()` — download + apply all LTX files
  - [x] `DB::checkpoint()` — 3-tier checkpoint strategy (5 tests)
  - [x] WAL monitor background task (9 tests)
  - [x] `Compactor` — level-based LTX compaction (14 tests)
  - [x] Full replication cycle integration test (3 tests)

## Phase 4: Server & CLI

- [x] **4.1 `ritestream-server`** — Unix socket HTTP API
  - [x] Axum router with Unix socket listener
  - [x] POST /register, /unregister, /start, /stop, /sync
  - [x] GET /txid, /list, /info
  - [x] Handler tests (5 tests)

- [x] **4.2 `litestream-cli-compat`** — Full CLI (1:1 Go parity)
  - [x] `replicate` command with `--exec`, `--once`, `--force-snapshot`
  - [x] `restore` command with `-f`, `--if-db-not-exists`, `--if-replica-exists`
  - [x] `sync`, `ltx`, `databases`, `reset`, `status`, `version` commands
  - [x] Config file loading with `LITESTREAM_CONFIG` env var
  - [x] Signal handling (SIGINT/SIGTERM shutdown via ctrl_c)
  - [x] `-exec` subprocess management (spawn, wait, forward signals via libc)
  - [x] `-f` follow mode continuous restore with configurable polling interval
  - [x] SIGHUP config reload handler

- [x] **4.3 `ritestream-local`** — Simple local-only CLI
  - [x] `replicate`, `restore`, `sync`, `version` commands
  - [x] Local filesystem replicas only (no cloud deps)
  - [x] Minimal dependency footprint

## Phase 5: VFS Extension

- [x] **5.1 `ritestream-vfs`** — SQLite VFS for read replicas
  - [x] PageCache with LRU eviction (8 tests)
  - [x] ReplicaVfs with hydrate/poll/read_at API (10 tests)
  - [x] Multi-level hydration (levels 0-3)
  - [x] Background polling for new LTX files
  - [x] Database truncation support
  - [x] WAL mode support
  - [x] Optional write support
  - [x] sqlite-vfs FFI integration (using litevfs/crates/sqlite-vfs/)

- [x] **5.2 `ritestream-ext`** — Loadable SQLite extension (cdylib)
  - [x] `sqlite3_litestream_ext_init` entry point for `.load`
  - [x] `client_from_url()` — supports `s3://`, `file://`, bare paths
  - [x] Tokio runtime with background poller
  - [x] Error reporting via `pzErrMsg`
  - [x] `LITESTREAM_REPLICA_URL` env var configuration

## Phase 6: Testing & Hardening

- [x] Integration tests with real cloud backends (S3, GCS, Azure, SFTP)
- [x] Fuzz-like tests: malformed LTX data, malformed WAL data (no panics)
- [x] Fuzz targets (cargo-fuzz): LTX parsing, WAL parsing, restore with corrupted data
- [x] Stress tests: concurrent writer + 64 readers on VFS
- [x] Property-based tests: LTX roundtrip, WAL checksums, compaction invariants
- [x] VFS integration tests: full pipeline, SQLite headers, poller, LRU eviction
- [x] Cross-compatibility: Go <-> Rust LTX file interchange
- [x] Performance benchmarks: WAL parsing, LTX throughput, replication latency

## Phase 7: LTX Format Compatibility with Go

> Discovered via `tests/compat/run.sh`. Rust LTX files are not readable by Go litestream.

### LTX File Format

- [x] **Page header**: Go writes 6 bytes (pgno u32 + flags u16), Rust writes 4 bytes (pgno u32 only)
- [x] **End-of-pages marker**: Go writes 6 zero bytes (empty PageHeader), Rust writes 4 zero bytes
- [x] **LZ4 compression**: Go LZ4-compresses each page's data, Rust writes raw pages
- [x] **Page index**: Go appends varint-encoded page index + 8-byte size before trailer
- [x] **CRC-64 algorithm**: Go uses CRC-64/ISO, Rust uses CRC-64/ECMA
- [x] **Checksum flag**: Go ORs file checksum with `ChecksumFlag` (high bit), Rust does not

### Storage Path Layout

- [x] **Level directory**: Go uses `{root}/ltx/{level}/` (decimal), Rust uses `{root}/{level:04x}/` (hex)

### CLI Behavior

- [x] **`replicate --once`**: Rust is a no-op stub, Go runs a full sync cycle

## Phase 8: CLI Parity with Go

> Gaps between `litestream-cli-compat` and the Go `litestream` binary.

### Missing Commands

These commands talk to a running daemon via Unix socket (`-socket`, default `/var/run/litestream.sock`):

- [ ] **`register`** — Register a database for replication
  - [ ] `DB_PATH` positional arg
  - [ ] `-replica URL` (required)
  - [ ] `-socket PATH` (default `/var/run/litestream.sock`)
  - [ ] `-timeout SECONDS` (default 30)

- [ ] **`unregister`** — Unregister a database from replication
  - [ ] `DB_PATH` positional arg
  - [ ] `-socket PATH`
  - [ ] `-timeout SECONDS`

- [ ] **`start`** — Start replication for a database
  - [ ] `DB_PATH` positional arg
  - [ ] `-socket PATH`
  - [ ] `-timeout SECONDS`

- [ ] **`stop`** — Stop replication for a database (waits for final sync)
  - [ ] `DB_PATH` positional arg
  - [ ] `-socket PATH`
  - [ ] `-timeout SECONDS`

- [ ] **`info`** — Show daemon information from running instance
  - [ ] `-json` output mode
  - [ ] `-socket PATH`
  - [ ] `-timeout SECONDS`

- [ ] **`list`** — List all managed databases from running daemon
  - [ ] `-json` output mode
  - [ ] `-socket PATH`
  - [ ] `-timeout SECONDS`

### Missing Flags on Existing Commands

- [ ] **`replicate`**
  - [ ] `-log-level LEVEL` — override config log level (`trace`/`debug`/`info`/`warn`/`error`)
  - [ ] `-no-expand-env` — disable env var expansion in config file

- [ ] **`restore`**
  - [ ] `-no-expand-env`
  - [ ] `-parallelism NUM` — parallel WAL download (default 8)

- [ ] **`sync`** (currently standalone; Go version talks to daemon)
  - [ ] `-wait` — block until sync completes including remote replication
  - [ ] `-timeout SECONDS` (default 30)
  - [ ] `-socket PATH`

- [ ] **`ltx`**
  - [ ] `-no-expand-env`
  - [ ] `-replica NAME` — filter by specific replica name

- [ ] **`databases`**
  - [ ] `-no-expand-env`

- [ ] **`reset`**
  - [ ] `-no-expand-env`

- [ ] **`status`**
  - [ ] `-no-expand-env`
  - [ ] Optional `DB_PATH` positional arg to filter to a single database

## Infrastructure

- [x] Workspace Cargo.toml
- [x] `.gitignore` (ignore reference dirs)
- [x] `PLAN.md` — full implementation plan
- [x] `TODO.md` — this file
- [x] `AGENTS.md` — AI agent coding guidelines
- [x] `CLAUDE.md` — Claude Code project instructions
- [x] Pre-commit hooks (fmt + test)
- [x] CI pipeline (GitHub Actions: check, fmt, clippy, test on Linux + macOS)
- [x] Fuzz CI (scheduled)
- [x] Release workflow
