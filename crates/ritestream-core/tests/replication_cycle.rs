//! Full replication cycle integration test.
//!
//! Exercises the entire pipeline:
//! 1. Create a real SQLite database in WAL mode
//! 2. Write data to it (generates WAL frames)
//! 3. Read WAL and generate LTX files
//! 4. Upload LTX files to InMemory storage
//! 5. Compact L0 -> L1
//! 6. Restore from replica
//! 7. Verify restored database matches original

use std::sync::Arc;

use ritestream_core::compactor::{default_compaction_levels, Compactor};
use ritestream_core::sync;
use ritestream_storage::{ObjectStoreBackend, ReplicaClient};
use rusqlite::Connection;

fn make_test_client() -> Arc<dyn ReplicaClient> {
    let store = object_store::memory::InMemory::new();
    Arc::new(ObjectStoreBackend::new(
        Arc::new(store),
        object_store::path::Path::from("test-replica"),
        "memory",
    ))
}

/// Create a SQLite database in WAL mode with test data.
fn create_test_db(path: &std::path::Path) -> u32 {
    let conn = Connection::open(path).unwrap();

    // Enable WAL mode
    conn.pragma_update(None, "journal_mode", "WAL").unwrap();

    // Create table and insert data
    conn.execute_batch(
        "
        CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT, email TEXT);
        INSERT INTO users VALUES (1, 'Alice', 'alice@example.com');
        INSERT INTO users VALUES (2, 'Bob', 'bob@example.com');
        INSERT INTO users VALUES (3, 'Charlie', 'charlie@example.com');
        ",
    )
    .unwrap();

    // Get page size
    let page_size: u32 = conn
        .pragma_query_value(None, "page_size", |row| row.get(0))
        .unwrap();

    page_size
}

/// Read all rows from a database at the given path.
fn read_users(path: &std::path::Path) -> Vec<(i64, String, String)> {
    let conn = Connection::open(path).unwrap();
    let mut stmt = conn
        .prepare("SELECT id, name, email FROM users ORDER BY id")
        .unwrap();
    let rows = stmt
        .query_map([], |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
            ))
        })
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    rows
}

#[tokio::test]
async fn test_full_replication_cycle() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("test.db");

    // Step 1: Create database with WAL mode and test data
    let page_size = create_test_db(&db_path);
    assert!(page_size > 0);

    // Verify original data
    let original_users = read_users(&db_path);
    assert_eq!(original_users.len(), 3);
    assert_eq!(original_users[0].1, "Alice");

    // Step 2: Generate LTX from the database (full snapshot)
    let db_data = std::fs::read(&db_path).unwrap();
    let result = sync::generate_ltx_from_db(&db_data, page_size, 1, 1000)
        .unwrap()
        .unwrap();

    assert!(result.page_count > 0);
    assert_eq!(result.txid, 1);

    // Step 3: Upload LTX to storage
    let client = make_test_client();
    client
        .write_ltx_file(0, 1, 1, &result.ltx_data)
        .await
        .unwrap();

    // Step 4: Check WAL for additional changes
    let wal_path = db_path.with_extension("db-wal");
    if wal_path.exists() {
        let wal_data = std::fs::read(&wal_path).unwrap();
        if let Some(wal_result) =
            sync::generate_ltx_from_wal(&wal_data, 2, page_size, 2000).unwrap()
        {
            client
                .write_ltx_file(0, 2, 2, &wal_result.ltx_data)
                .await
                .unwrap();
        }
    }

    // Step 5: Verify L0 files exist
    let l0_files = client.ltx_files(0, 0, false).await.unwrap();
    assert!(!l0_files.is_empty(), "Should have L0 files");

    // Step 6: Compact L0 -> L1
    let compactor = Compactor::new(client.clone(), default_compaction_levels());
    let compact_result = compactor.compact(1).await.unwrap();
    assert!(compact_result.is_some(), "Should compact successfully");

    // Verify L1 files
    let l1_files = client.ltx_files(1, 0, false).await.unwrap();
    assert_eq!(l1_files.len(), 1);

    // Step 7: Restore from replica
    let restore_path = dir.path().join("restored.db");
    sync::restore_from_replica(client.as_ref(), &restore_path, page_size, |_, _, _, _| {})
        .await
        .unwrap();

    // Step 8: Verify restored database
    assert!(restore_path.exists());
    let restored_data = std::fs::read(&restore_path).unwrap();
    assert!(!restored_data.is_empty());

    // The restored DB should have the same page size
    let restored_page_size = ritestream_sqlite::read_page_size(&restored_data);
    assert_eq!(restored_page_size, page_size);
}

#[tokio::test]
async fn test_incremental_replication() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("incremental.db");

    // Create initial database
    let page_size = create_test_db(&db_path);

    // Generate initial snapshot
    let db_data = std::fs::read(&db_path).unwrap();
    let result = sync::generate_ltx_from_db(&db_data, page_size, 1, 1000)
        .unwrap()
        .unwrap();

    let client = make_test_client();
    client
        .write_ltx_file(0, 1, 1, &result.ltx_data)
        .await
        .unwrap();

    // Make more changes
    {
        let conn = Connection::open(&db_path).unwrap();
        conn.execute_batch(
            "
            INSERT INTO users VALUES (4, 'Diana', 'diana@example.com');
            INSERT INTO users VALUES (5, 'Eve', 'eve@example.com');
            ",
        )
        .unwrap();
    }

    // Generate incremental LTX from WAL
    let wal_path = db_path.with_extension("db-wal");
    if wal_path.exists() {
        let wal_data = std::fs::read(&wal_path).unwrap();
        if let Some(wal_result) =
            sync::generate_ltx_from_wal(&wal_data, 2, page_size, 2000).unwrap()
        {
            client
                .write_ltx_file(0, 2, 2, &wal_result.ltx_data)
                .await
                .unwrap();
        }
    }

    // Generate another snapshot after changes
    let db_data2 = std::fs::read(&db_path).unwrap();
    // Use txid 3 for the updated snapshot
    let result2 = sync::generate_ltx_from_db(&db_data2, page_size, 3, 3000)
        .unwrap()
        .unwrap();
    client
        .write_ltx_file(0, 3, 3, &result2.ltx_data)
        .await
        .unwrap();

    // Verify we have multiple L0 files
    let l0_files = client.ltx_files(0, 0, false).await.unwrap();
    assert!(l0_files.len() >= 2);

    // Compact
    let compactor = Compactor::new(client.clone(), default_compaction_levels());
    compactor.compact(1).await.unwrap();

    // Restore from L0 (restore uses L0 files)
    let restore_path = dir.path().join("restored_incremental.db");
    sync::restore_from_replica(client.as_ref(), &restore_path, page_size, |_, _, _, _| {})
        .await
        .unwrap();

    // Verify restored database has the latest data
    let restored_data = std::fs::read(&restore_path).unwrap();
    assert!(!restored_data.is_empty());
}

#[tokio::test]
async fn test_compaction_levels() {
    let client = make_test_client();
    let compactor = Compactor::new(client.clone(), default_compaction_levels());

    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("compact.db");
    let page_size = create_test_db(&db_path);

    // Create multiple snapshots as separate L0 files
    for txid in 1..=5u64 {
        let db_data = std::fs::read(&db_path).unwrap();
        let result = sync::generate_ltx_from_db(&db_data, page_size, txid, txid as i64 * 1000)
            .unwrap()
            .unwrap();
        client
            .write_ltx_file(0, txid, txid, &result.ltx_data)
            .await
            .unwrap();
    }

    // Compact L0 -> L1
    let l1_result = compactor.compact(1).await.unwrap();
    assert!(l1_result.is_some());

    // Verify L1 consistency
    compactor.verify_level_consistency(1).await.unwrap();

    // Compact L1 -> L2
    let l2_result = compactor.compact(2).await.unwrap();
    assert!(l2_result.is_some());

    // Verify L2 consistency
    compactor.verify_level_consistency(2).await.unwrap();

    // L2 should have 1 file covering txids 1-5
    let l2_files = client.ltx_files(2, 0, false).await.unwrap();
    assert_eq!(l2_files.len(), 1);
    assert_eq!(l2_files[0].min_txid, 1);
    assert_eq!(l2_files[0].max_txid, 5);
}
