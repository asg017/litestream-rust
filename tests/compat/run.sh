#!/usr/bin/env bash
# Compatibility test: compare LTX files produced by Go litestream vs Rust clone.
#
# Usage: ./tests/compat/run.sh
#
# Requires:
#   - litestream/bin/litestream (Go binary)
#   - cargo build -p litestream-cli (Rust binary)
#   - sqlite3

set -eo pipefail

REPO="$(cd "$(dirname "$0")/../.." && pwd)"
cd "$REPO"

GO_BIN="$REPO/litestream/bin/litestream"
RUST_BIN="$REPO/target/debug/litestream"
WORK="$REPO/target/compat-test"

# Colors
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[0;33m'
NC='\033[0m'

pass=0
fail=0

log_pass() { echo -e "${GREEN}PASS${NC}: $1"; pass=$((pass + 1)); }
log_fail() { echo -e "${RED}FAIL${NC}: $1"; fail=$((fail + 1)); }
log_info() { echo -e "${YELLOW}INFO${NC}: $1"; }

# --- Setup ---

if [ ! -f "$GO_BIN" ]; then
    echo "ERROR: Go litestream binary not found at $GO_BIN"
    exit 1
fi

cargo build -p litestream-cli --quiet 2>/dev/null || {
    echo "ERROR: Failed to build Rust litestream-cli"
    exit 1
}

rm -rf "$WORK"
mkdir -p "$WORK"/{go-replica,rust-replica,dbs}

# --- Create test database ---

DB="$WORK/dbs/test.db"
sqlite3 "$DB" <<'SQL' >/dev/null 2>&1
PRAGMA journal_mode=WAL;
CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT, email TEXT);
INSERT INTO users VALUES (1, 'Alice', 'alice@example.com');
INSERT INTO users VALUES (2, 'Bob', 'bob@example.com');
INSERT INTO users VALUES (3, 'Charlie', 'charlie@example.com');
PRAGMA wal_checkpoint(TRUNCATE);
SQL

DB_SIZE=$(wc -c < "$DB" | tr -d ' ')
PAGE_SIZE=$(sqlite3 "$DB" 'PRAGMA page_size;' 2>/dev/null | tr -d '[:space:]|─┌┐└┘├┤│')
log_info "Created test database: $DB_SIZE bytes"

# --- Replicate with Go litestream ---

log_info "Syncing with Go litestream..."
GO_CFG="$WORK/go.yml"
cat > "$GO_CFG" <<YAML
dbs:
  - path: $DB
    replica:
      url: "file://$WORK/go-replica"
YAML
"$GO_BIN" replicate -once -config "$GO_CFG" >"$WORK/go-sync.log" 2>&1 || true

# Reset DB state for Rust
rm -f "$DB-wal" "$DB-shm"
rm -rf "$WORK/dbs/.litestream"

# --- Replicate with Rust litestream ---

log_info "Syncing with Rust litestream..."
RUST_CFG="$WORK/rust.yml"
cat > "$RUST_CFG" <<YAML
dbs:
  - path: $DB
    replica:
      url: "file://$WORK/rust-replica"
YAML
"$RUST_BIN" sync -c "$RUST_CFG" "$DB" >"$WORK/rust-sync.log" 2>&1 || true

# --- Compare LTX files ---

echo ""
log_info "=== LTX File Comparison ==="

GO_FILES=$(find "$WORK/go-replica" -name '*.ltx' 2>/dev/null | sort) || true
RUST_FILES=$(find "$WORK/rust-replica" -name '*.ltx' 2>/dev/null | sort) || true

GO_COUNT=0
RUST_COUNT=0
[ -n "$GO_FILES" ] && GO_COUNT=$(echo "$GO_FILES" | wc -l | tr -d ' ')
[ -n "$RUST_FILES" ] && RUST_COUNT=$(echo "$RUST_FILES" | wc -l | tr -d ' ')

if [ "$GO_COUNT" -eq 0 ]; then
    log_fail "Go produced 0 LTX files"
    tail -5 "$WORK/go-sync.log"
else
    log_pass "Go produced $GO_COUNT LTX file(s)"
fi

if [ "$RUST_COUNT" -eq 0 ]; then
    log_fail "Rust produced 0 LTX files"
    tail -5 "$WORK/rust-sync.log"
else
    log_pass "Rust produced $RUST_COUNT LTX file(s)"
fi

# Show file sizes
echo ""
log_info "Go LTX files:"
for f in $GO_FILES; do
    rel=$(echo "$f" | sed "s|$WORK/go-replica/||")
    size=$(wc -c < "$f" | tr -d ' ')
    echo "  $rel ($size bytes)"
done

echo ""
log_info "Rust LTX files:"
for f in $RUST_FILES; do
    rel=$(echo "$f" | sed "s|$WORK/rust-replica/||")
    size=$(wc -c < "$f" | tr -d ' ')
    echo "  $rel ($size bytes)"
done

# --- Binary comparison of first LTX file ---

echo ""
log_info "=== Binary Comparison ==="

GO_FIRST=$(echo "$GO_FILES" | head -1)
RUST_FIRST=$(echo "$RUST_FILES" | head -1)

if [ -n "$GO_FIRST" ] && [ -n "$RUST_FIRST" ]; then
    GO_SIZE=$(wc -c < "$GO_FIRST" | tr -d ' ')
    RUST_SIZE=$(wc -c < "$RUST_FIRST" | tr -d ' ')

    if [ "$GO_SIZE" -eq "$RUST_SIZE" ]; then
        log_pass "File sizes match ($GO_SIZE bytes)"
    else
        log_fail "File sizes differ: Go=$GO_SIZE, Rust=$RUST_SIZE"
    fi

    # Compare header (first 100 bytes) — skip timestamp at bytes 56-63
    GO_HDR_PRE=$(xxd -l 56 "$GO_FIRST" | cut -c11-49)
    RUST_HDR_PRE=$(xxd -l 56 "$RUST_FIRST" | cut -c11-49)
    GO_HDR_POST=$(xxd -s 64 -l 36 "$GO_FIRST" | cut -c11-49)
    RUST_HDR_POST=$(xxd -s 64 -l 36 "$RUST_FIRST" | cut -c11-49)

    if [ "$GO_HDR_PRE" = "$RUST_HDR_PRE" ] && [ "$GO_HDR_POST" = "$RUST_HDR_POST" ]; then
        log_pass "Headers match (ignoring timestamp)"
    else
        log_fail "Headers differ (ignoring timestamp)"
        echo "  Go header:"
        xxd -l 100 "$GO_FIRST"
        echo "  Rust header:"
        xxd -l 100 "$RUST_FIRST"
    fi

    # Show tails
    echo ""
    log_info "Go file tail (last 64 bytes):"
    xxd -s -64 "$GO_FIRST"
    echo ""
    log_info "Rust file tail (last 64 bytes):"
    xxd -s -64 "$RUST_FIRST"

    # Full binary diff (excluding timestamp bytes 56-63)
    echo ""
    if cmp -s "$GO_FIRST" "$RUST_FIRST"; then
        log_pass "Files are byte-identical"
    else
        # Check if only timestamp differs
        GO_NO_TS=$(xxd "$GO_FIRST" | sed '4s/.\{25\}/XXXXXXXXXXXXXXXXXXXXXXXX/' )
        RUST_NO_TS=$(xxd "$RUST_FIRST" | sed '4s/.\{25\}/XXXXXXXXXXXXXXXXXXXXXXXX/')
        if [ "$GO_NO_TS" = "$RUST_NO_TS" ]; then
            log_pass "Files match (only timestamp differs)"
        else
            log_fail "Files differ beyond timestamp"
            log_info "Byte differences (offset, go, rust):"
            cmp -l "$GO_FIRST" "$RUST_FIRST" 2>/dev/null | head -20
        fi
    fi
else
    if [ -z "$GO_FIRST" ]; then
        log_info "(skipping binary comparison — no Go LTX file)"
    fi
    if [ -z "$RUST_FIRST" ]; then
        log_info "(skipping binary comparison — no Rust LTX file)"
    fi
fi

# --- Cross-read: Go restore from Rust replica ---

echo ""
log_info "=== Cross-Read Tests ==="

RESTORED_GO="$WORK/restored-by-go.db"
RESTORED_RUST="$WORK/restored-by-rust.db"

if [ -n "$RUST_FILES" ]; then
    log_info "Go restoring from Rust replica..."
    if "$GO_BIN" restore -o "$RESTORED_GO" "file://$WORK/rust-replica" 2>"$WORK/go-restore-err.log"; then
        ROWS=$(sqlite3 "$RESTORED_GO" "SELECT count(*) FROM users;" 2>/dev/null || echo "ERROR")
        if [ "$ROWS" = "3" ]; then
            log_pass "Go restored Rust replica correctly ($ROWS rows)"
        else
            log_fail "Go restored Rust replica but data wrong (got $ROWS rows)"
        fi
    else
        log_fail "Go failed to restore from Rust replica"
        tail -5 "$WORK/go-restore-err.log"
    fi
else
    log_info "(skipping Go restore — no Rust LTX files)"
fi

if [ -n "$GO_FILES" ]; then
    log_info "Rust restoring from Go replica..."
    if "$RUST_BIN" restore -o "$RESTORED_RUST" "file://$WORK/go-replica" 2>"$WORK/rust-restore-err.log"; then
        ROWS=$(sqlite3 "$RESTORED_RUST" "SELECT count(*) FROM users;" 2>/dev/null || echo "ERROR")
        if [ "$ROWS" = "3" ]; then
            log_pass "Rust restored Go replica correctly ($ROWS rows)"
        else
            log_fail "Rust restored Go replica but data wrong (got $ROWS rows)"
        fi
    else
        log_fail "Rust failed to restore from Go replica"
        tail -5 "$WORK/rust-restore-err.log"
    fi
else
    log_info "(skipping Rust restore — no Go LTX files)"
fi

# --- Cross-list: ltx command ---

echo ""
log_info "=== Cross-List Tests ==="

if [ -n "$RUST_FILES" ]; then
    log_info "Go listing Rust replica LTX files..."
    if "$GO_BIN" ltx "file://$WORK/rust-replica" 2>"$WORK/go-ltx-err.log"; then
        log_pass "Go can list Rust replica LTX files"
    else
        log_fail "Go cannot list Rust replica LTX files"
        tail -5 "$WORK/go-ltx-err.log"
    fi
fi

if [ -n "$GO_FILES" ]; then
    log_info "Rust listing Go replica LTX files..."
    if "$RUST_BIN" ltx "file://$WORK/go-replica" 2>"$WORK/rust-ltx-err.log"; then
        log_pass "Rust can list Go replica LTX files"
    else
        log_fail "Rust cannot list Go replica LTX files"
        tail -5 "$WORK/rust-ltx-err.log"
    fi
fi

# --- Summary ---

echo ""
echo "=============================="
echo -e "Results: ${GREEN}$pass passed${NC}, ${RED}$fail failed${NC}"
echo "=============================="
echo "Artifacts in: $WORK/"

[ "$fail" -eq 0 ] && exit 0 || exit 1
