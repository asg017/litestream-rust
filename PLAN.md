# Litestream Rust Rewrite - Implementation Plan

## Context

Litestream is a disaster recovery tool for SQLite that continuously replicates databases to cloud storage by intercepting the WAL (Write-Ahead Log). The Go implementation (~15k LOC) has a clean layered architecture: CLI -> Core (Store/DB/Replica) -> ReplicaClient interface -> Storage backends (S3, GCS, Azure, SFTP, File, WebDAV, NATS, OSS).

This plan covers a complete Rust rewrite as a **multi-crate workspace**, enabling:
- A full-featured CLI (1:1 Go parity)
- A Rust library for embedding litestream operations in other Rust programs
- A simpler local-only CLI
- A VFS-based SQLite extension for read replicas
- Reuse of the existing `sqlite-vfs` and `litevfs` code already in the repo

### Key Architecture Decisions
- **`object_store` crate** unifies S3/GCS/Azure/local filesystem backends behind one trait (replaces ~4 separate Go implementations)
- **Tokio** async runtime for all I/O
- **LTX format** (not the older v0.3 snapshot/WAL format) as the sole replication format
- **External WAL monitoring** as primary approach (matching current Go litestream), with VFS as an optional extension

---

## Workspace Structure

```
litestream-rust/
├── Cargo.toml                    # Workspace root
├── crates/
│   ├── litestream-ltx/           # LTX file format parser/writer
│   ├── litestream-wal/           # SQLite WAL parser
│   ├── litestream-sqlite/        # SQLite page format, checksums, constants
│   ├── litestream-core/          # Core library (DB, Replica, Store, Compactor)
│   ├── litestream-storage/       # ReplicaClient trait + object_store adapter
│   ├── litestream-sftp/          # SFTP backend (russh + russh-sftp)
│   ├── litestream-nats/          # NATS JetStream backend (async-nats)
│   ├── litestream-vfs/           # SQLite VFS extension (adapted from litevfs/)
│   ├── litestream-server/        # Unix socket HTTP control server
│   ├── litestream-cli/           # Full CLI (1:1 Go parity)
│   └── litestream-local/         # Simple local-only CLI
├── tests/                        # Integration tests
└── fuzz/                         # Fuzz targets
```

---

## Phase 1: Foundation Crates (No I/O, Pure Logic)

### 1.1 `ritestream-sqlite` — SQLite Format Constants & Utilities

**Purpose**: Shared SQLite knowledge used by WAL parser, LTX, and VFS.

**Key types and functions**:
```rust
pub const HEADER_SIZE: usize = 100;
pub const WAL_HEADER_SIZE: usize = 32;
pub const WAL_FRAME_HEADER_SIZE: usize = 24;
pub const LOCK_PAGE_NUM: u32 = 0x40000000 / page_size; // ~1GB boundary

pub fn read_page_size(db_header: &[u8]) -> u32;
pub fn wal_checksum(data: &[u8], s0: u32, s1: u32, native_endian: bool) -> (u32, u32);
pub fn is_lock_page(page_no: u32, page_size: u32) -> bool;
```

**Dependencies**: None (pure `no_std` compatible)
**Source reference**: `litestream/wal_reader.go` (checksum algorithm), `litestream/litestream.go` (constants)

---

### 1.2 `ritestream-wal` — SQLite WAL File Parser

**Purpose**: Read and validate WAL files, extract frames with checksums.

**Key types**:
```rust
pub struct WalHeader {
    pub magic: u32,          // 0x377f0682 or 0x377f0683
    pub version: u32,        // 3007000
    pub page_size: u32,
    pub checkpoint_seq: u32,
    pub salt1: u32,
    pub salt2: u32,
    pub checksum: (u32, u32),
}

pub struct WalFrame {
    pub page_no: u32,
    pub commit: u32,         // non-zero = last frame in transaction
    pub salt1: u32,
    pub salt2: u32,
    pub checksum: (u32, u32),
    pub data: Vec<u8>,       // page_size bytes
}

pub struct WalReader<R: Read + Seek> { ... }

impl<R: Read + Seek> WalReader<R> {
    pub fn new(reader: R) -> Result<Self>;
    pub fn header(&self) -> &WalHeader;
    pub fn read_frame(&mut self) -> Result<Option<WalFrame>>;
    pub fn page_map(&mut self) -> Result<HashMap<u32, u64>>; // page_no -> offset
}
```

**Dependencies**: `ritestream-sqlite`
**Source reference**: `litestream/wal_reader.go`

---

### 1.3 `ritestream-ltx` — LTX File Format

**Purpose**: Read, write, and compact LTX files (litestream's replication unit).

**Key types**:
```rust
pub type TXID = u64;

pub struct LtxHeader {
    pub magic: [u8; 4],     // "LTX1"
    pub flags: u32,
    pub page_size: u32,
    pub commit: u32,
    pub min_txid: TXID,
    pub max_txid: TXID,
    pub timestamp: i64,      // ms since epoch
    pub pre_apply_checksum: u64,
    pub wal_offset: i64,
    pub wal_size: i64,
    pub wal_salt1: u32,
    pub wal_salt2: u32,
    pub node_id: u64,
}

pub struct LtxTrailer {
    pub post_apply_checksum: u64,
    pub file_checksum: u64,  // CRC-64 ECMA
}

pub struct PageFrame {
    pub page_no: u32,
    pub data: Vec<u8>,
}

pub struct LtxReader<R: Read> { ... }
pub struct LtxWriter<W: Write> { ... }
pub struct LtxCompactor { ... }  // Merges multiple LTX files

pub struct FileInfo {
    pub level: u8,
    pub min_txid: TXID,
    pub max_txid: TXID,
    pub size: u64,
    pub timestamp: i64,
}

// Iterator for streaming LTX files from storage
pub trait LtxFileIterator: Send {
    fn next(&mut self) -> Result<Option<FileInfo>>;
}
```

**Dependencies**: `ritestream-sqlite`, `crc` (for CRC-64 ECMA)
**Source reference**: `litestream/ltx/` (superfly/ltx Go package), `docs/LTX_FORMAT.md`

**Note**: There is already a `litetx` crate referenced in the existing litevfs code. We should evaluate it and either adopt or rewrite based on completeness.

---

## Phase 2: Storage Layer

### 2.1 `ritestream-storage` — ReplicaClient Trait + object_store Adapter

**Purpose**: Abstract storage backend interface + unified adapter wrapping `object_store`.

**Key types**:
```rust
/// Core trait matching Go's ReplicaClient interface
#[async_trait]
pub trait ReplicaClient: Send + Sync {
    fn client_type(&self) -> &str;
    async fn init(&self) -> Result<()>;

    async fn ltx_files(
        &self, level: u8, seek: TXID, use_metadata: bool,
    ) -> Result<Box<dyn LtxFileIterator>>;

    async fn open_ltx_file(
        &self, level: u8, min_txid: TXID, max_txid: TXID,
        offset: i64, size: i64,
    ) -> Result<Box<dyn AsyncRead + Unpin + Send>>;

    async fn write_ltx_file(
        &self, level: u8, min_txid: TXID, max_txid: TXID,
        reader: Box<dyn AsyncRead + Unpin + Send>,
    ) -> Result<FileInfo>;

    async fn delete_ltx_files(&self, files: &[FileInfo]) -> Result<()>;
    async fn delete_all(&self) -> Result<()>;
}

/// Wraps any `object_store::ObjectStore` into a `ReplicaClient`
pub struct ObjectStoreBackend {
    store: Arc<dyn ObjectStore>,
    prefix: object_store::path::Path,
}
```

**Path layout on storage**:
```
{prefix}/ltx/{level:04x}/{min_txid:016x}-{max_txid:016x}.ltx
```

**Dependencies**: `object_store` (with features: `aws`, `gcp`, `azure`, `http`), `ritestream-ltx`, `tokio`, `async-trait`

**Source reference**: `litestream/replica_client.go`, `litestream/s3/replica_client.go`, `litestream/file/replica_client.go`

**object_store mapping**:
| Go ReplicaClient method | object_store method |
|---|---|
| `LTXFiles()` | `store.list(prefix)` + optional `store.head()` for metadata |
| `OpenLTXFile(offset, size)` | `store.get_range(path, offset..offset+size)` |
| `WriteLTXFile()` | `store.put(path, payload)` or `store.put_multipart()` |
| `DeleteLTXFiles()` | `store.delete(path)` per file |
| `DeleteAll()` | `store.list()` then `store.delete_stream()` |

**Custom metadata handling**: Store `litestream-timestamp` via `PutOptions.attributes`. For S3, batch `head()` calls with configurable concurrency for timestamp retrieval on list.

### 2.2 `ritestream-sftp` — SFTP Backend

**Purpose**: SFTP storage backend using pure-Rust SSH.

**Dependencies**: `russh`, `russh-sftp`, `ritestream-storage` (for `ReplicaClient` trait)
**Source reference**: `litestream/sftp/replica_client.go`

### 2.3 `ritestream-nats` — NATS JetStream Backend

**Purpose**: NATS-based replication backend.

**Dependencies**: `async-nats`, `ritestream-storage`
**Source reference**: `litestream/nats/replica_client.go`

---

## Phase 3: Core Library

### 3.1 `ritestream-core` — The Heart of Litestream

**Purpose**: DB monitoring, replication, compaction, restore — the main library crate that other programs embed.

**Key modules and types**:

```rust
// --- db.rs ---
pub struct DB {
    path: PathBuf,
    meta_path: PathBuf,
    conn: rusqlite::Connection,     // Long-running read txn holder
    page_size: u32,
    replica: Option<Replica>,
    // Checkpoint config
    min_checkpoint_page_n: u32,     // default 1000
    truncate_page_n: u32,           // default 121359 (~500MB WAL)
    checkpoint_interval: Duration,  // default 1min
    monitor_interval: Duration,     // default 1s
}

impl DB {
    pub async fn open(path: &Path, config: DBConfig) -> Result<Self>;
    pub async fn close(&mut self) -> Result<()>;
    pub async fn sync(&self) -> Result<()>;
    pub fn pos(&self) -> Pos;
    pub async fn checkpoint(&self, mode: CheckpointMode) -> Result<()>;
    pub async fn restore(client: &dyn ReplicaClient, output: &Path, opts: RestoreOptions) -> Result<()>;
}

// --- replica.rs ---
pub struct Replica {
    client: Arc<dyn ReplicaClient>,
    pos: RwLock<Pos>,
    sync_interval: Duration,        // default 1s
}

impl Replica {
    pub async fn sync(&self, db: &DB) -> Result<()>;
    pub async fn start_monitor(&self, db: Arc<DB>, cancel: CancellationToken);
}

// --- store.rs ---
pub struct Store {
    dbs: Vec<Arc<DB>>,
    compaction_levels: Vec<CompactionLevel>,
    snapshot_interval: Duration,     // default 24h
    snapshot_retention: Duration,    // default 24h
}

impl Store {
    pub async fn open(config: Config) -> Result<Self>;
    pub async fn close(&mut self) -> Result<()>;
    pub fn db(&self, path: &Path) -> Option<&Arc<DB>>;
    pub async fn add_db(&mut self, config: DBConfig) -> Result<Arc<DB>>;
    pub async fn remove_db(&mut self, path: &Path) -> Result<()>;
}

// --- compactor.rs ---
pub struct Compactor {
    client: Arc<dyn ReplicaClient>,
    levels: Vec<CompactionLevel>,
    verify: bool,
    retention_enabled: bool,
}

impl Compactor {
    pub async fn compact_level(&self, level: u8) -> Result<()>;
    pub async fn enforce_retention(&self) -> Result<()>;
    pub async fn start_monitor(&self, cancel: CancellationToken);
}

// --- pos.rs ---
#[derive(Clone, Copy)]
pub struct Pos {
    pub txid: TXID,
}

// --- config.rs ---
pub struct Config { ... }  // serde(deserialize) from YAML
pub struct DBConfig { ... }
pub struct ReplicaConfig { ... }
```

**Concurrency model** (mirrors Go):
- Each DB gets its own `tokio::spawn` monitor task
- Replica sync is serialized per-DB via `Mutex`
- Compaction has one task per level
- `CancellationToken` for graceful shutdown (replaces Go's `context.Context`)
- `RwLock<Pos>` for read-heavy position access

**Checkpoint strategy** (3-tier, same as Go):
1. PASSIVE when WAL >= `min_checkpoint_page_n` (1000 pages)
2. PASSIVE on `checkpoint_interval` (1min)
3. TRUNCATE when WAL >= `truncate_page_n` (121,359 pages / ~500MB)

**Exponential backoff**: `sync_interval * 2^errors`, capped at 5 minutes.

**Dependencies**: `ritestream-ltx`, `ritestream-wal`, `ritestream-sqlite`, `ritestream-storage`, `rusqlite`, `tokio`, `serde`, `serde_yaml`, `tracing`

**Source reference**: `litestream/db.go`, `litestream/replica.go`, `litestream/store.go`, `litestream/compactor.go`

---

## Phase 4: Server & CLI

### 4.1 `ritestream-server` — Unix Socket HTTP API

**Purpose**: Runtime control server (register/unregister DBs, force sync, get status).

**Endpoints** (matching Go):
| Method | Path | Purpose |
|---|---|---|
| POST | /register | Add database at runtime |
| POST | /unregister | Remove database |
| GET | /txid | Get current TXID |
| GET | /list | List all databases |
| GET | /info | Server info |
| POST | /start | Start replication |
| POST | /stop | Stop replication |
| POST | /sync | Force sync |

**Dependencies**: `axum`, `hyper`, `tokio`, `ritestream-core`
**Source reference**: `litestream/server.go`

### 4.2 `litestream-cli-compat` — Full CLI (1:1 Go Parity)

**Purpose**: Complete CLI matching all Go litestream commands.

**Commands**:
```
litestream replicate [-config FILE] [DB_PATH REPLICA_URL]
    -exec CMD          # Run subprocess, stop replication when it exits
litestream restore [-o OUTPUT] [-timestamp TIME] [-txid TXID] [-f] REPLICA_URL
    -if-db-not-exists  # Skip if DB already exists
    -if-replica-exists # Skip if no replica data
    -f                 # Follow mode (continuous restore)
litestream sync DB_PATH
litestream ltx [-level N] REPLICA_URL
litestream databases [-config FILE]
litestream reset DB_PATH
litestream status
litestream version
```

**Dependencies**: `clap` (derive), `ritestream-core`, `ritestream-storage`, `ritestream-sftp`, `ritestream-nats`, `ritestream-server`, `tokio`, `tracing-subscriber`
**Source reference**: `litestream/cmd/litestream/`

### 4.3 `ritestream-local` — Simple Local-Only CLI

**Purpose**: Lightweight CLI for local filesystem replication only (no cloud deps).

**Commands**: Same as full CLI but only supports `file://` replica URLs.

**Dependencies**: `clap`, `ritestream-core`, `ritestream-storage` (no `aws`/`gcp`/`azure` features), `tokio`

**Binary size advantage**: No AWS SDK, no cloud auth — much smaller binary.

---

## Phase 5: VFS Extension

### 5.1 `ritestream-vfs` — SQLite VFS for Read Replicas

**Purpose**: SQLite VFS extension that reads pages on-demand from remote storage.

**Approach**: Adapt the existing `litevfs/` code (already in Rust) to work with litestream's `ReplicaClient` trait instead of LFSC.

**Key changes from existing litevfs**:
1. Replace LFSC client with `ReplicaClient` trait
2. Use LTX page index for page-level lookups
3. Add WAL mode support (litevfs currently uses rollback journal)
4. Maintain the existing `Pager` + LRU cache architecture
5. Keep the `sqlite-vfs` crate (already forked in repo)

**Features**:
- On-demand page fetching from remote LTX files
- LRU page cache (configurable, default 10MB)
- Background polling for new LTX files (default 1s)
- Optional write support with dirty page sync
- Optional hydration (background full restore)

**Dependencies**: `ritestream-ltx`, `ritestream-storage`, `sqlite-vfs` (from `litevfs/sqlite-vfs/`), `rusqlite`
**Source reference**: `litestream/vfs.go`, `litevfs/src/`

---

## Phase 6: Testing Strategy

### Unit Tests
- Each crate has `#[cfg(test)]` module tests
- Use `object_store::memory::InMemory` as the default test backend (free, no mocking needed)
- Port Go table-driven tests to Rust `#[test]` with parameterized test macros (`test-case` crate)
- Create a `ritestream-test-utils` internal crate with:
  ```rust
  pub fn temp_db(page_size: u32) -> (TempDir, PathBuf); // Creates SQLite DB in temp dir
  pub fn mock_replica_client() -> MockReplicaClient;     // Configurable mock
  pub fn write_test_data(conn: &Connection, rows: usize);
  pub fn wait_for_txid(db: &DB, txid: TXID, timeout: Duration);
  ```

### Integration Tests (`tests/` directory, feature-gated)
- `#[cfg(feature = "integration-s3")]` — Real S3 tests (env: `LITESTREAM_S3_*`)
- `#[cfg(feature = "integration-gcs")]` — Real GCS tests
- `#[cfg(feature = "integration-azure")]` — Real Azure tests
- `#[cfg(feature = "integration-sftp")]` — Real SFTP tests
- Local file tests run by default (no feature gate)

### Fuzz Tests
- `cargo fuzz` targets for LTX parsing (malformed headers, truncated files)
- WAL parser fuzzing
- Restore with corrupted data

### Stress Tests
- Concurrent writer (1 task) + readers (64 tasks) for VFS
- Configurable via `--features stress`
- Must pass with `RUSTFLAGS="-Z sanitizer=thread"`

### Property-Based Tests
- `proptest` for LTX roundtrip (write -> read = identity)
- WAL checksum verification against known-good SQLite WAL files
- Compaction invariants (page deduplication, TXID ordering)

---

## Dependency Summary

| Crate | Key Dependencies |
|---|---|
| `ritestream-sqlite` | (none — pure, no_std) |
| `ritestream-wal` | `ritestream-sqlite` |
| `ritestream-ltx` | `ritestream-sqlite`, `crc` |
| `ritestream-storage` | `object_store`, `ritestream-ltx`, `tokio`, `async-trait` |
| `ritestream-sftp` | `russh`, `russh-sftp`, `ritestream-storage` |
| `ritestream-nats` | `async-nats`, `ritestream-storage` |
| `ritestream-core` | `litestream-*`, `rusqlite`, `tokio`, `serde`, `serde_yaml`, `tracing` |
| `ritestream-server` | `axum`, `ritestream-core` |
| `litestream-cli-compat` | `clap`, all `litestream-*` crates |
| `ritestream-local` | `clap`, `ritestream-core`, `ritestream-storage` (no cloud features) |
| `ritestream-vfs` | `sqlite-vfs`, `ritestream-ltx`, `ritestream-storage`, `rusqlite` |

---

## Implementation Order

```
Phase 1 (Foundation — no I/O, pure logic):
  1. litestream-sqlite    ← constants, checksums
  2. litestream-wal       ← WAL parser
  3. litestream-ltx       ← LTX reader/writer/compactor

Phase 2 (Storage — async I/O):
  4. litestream-storage   ← ReplicaClient trait + object_store adapter
  5. litestream-sftp      ← SFTP backend (can parallel with 6)
  6. litestream-nats      ← NATS backend (can parallel with 5)

Phase 3 (Core — the main library):
  7. litestream-core      ← DB, Replica, Store, Compactor, Config

Phase 4 (User-facing):
  8. litestream-server    ← Unix socket HTTP API
  9. litestream-cli       ← Full CLI
  10. litestream-local    ← Local-only CLI

Phase 5 (VFS extension):
  11. litestream-vfs      ← Adapt litevfs for litestream backends

Phase 6 (Testing & hardening):
  12. Integration tests, fuzz targets, stress tests
```

Phases 1-3 are strictly sequential (each depends on prior). Within Phase 2, crates 5 and 6 can be developed in parallel. Phase 4 crates can also be parallelized. Phase 5 can start after Phase 2 is complete (needs storage layer but not core).

---

## Existing Code to Reuse

| Existing | Reuse Strategy |
|---|---|
| `litevfs/sqlite-vfs/` | Use as-is for VFS FFI layer |
| `litevfs/src/pager.rs` | Adapt page cache for `ritestream-vfs` |
| `litevfs/src/locks.rs` | Reuse SQLite locking protocol implementation |
| `litevfs/src/sqlite.rs` | Reuse SQLite page parsing for prefetch |
| `litetx` crate (if exists) | Evaluate and adopt or rewrite as `ritestream-ltx` |

---

## Verification Plan

### Per-crate verification:
1. **litestream-sqlite**: Unit tests for checksum algorithm against known WAL checksums from Go tests
2. **litestream-wal**: Parse real WAL files from Go test fixtures (`testdata/`)
3. **litestream-ltx**: Roundtrip tests (write->read=identity), compatibility with Go-generated LTX files
4. **litestream-storage**: Test with `InMemory` backend, then real S3 integration
5. **litestream-core**: Full replication cycle test: write to SQLite -> monitor detects -> syncs LTX -> restore from replica
6. **litestream-cli**: End-to-end: `replicate` a database, `restore` it, verify identical content

### Cross-compatibility testing:
- Generate LTX files with Go litestream, read with Rust
- Generate LTX files with Rust, read with Go litestream
- Replicate with Go litestream, restore with Rust (and vice versa)

### Performance benchmarks:
- WAL parsing throughput (MB/s)
- LTX write/read throughput
- Replication latency (write -> available on replica)
- VFS page fetch latency (cache hit vs miss)
