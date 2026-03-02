SQLITE_DIR := ../sqlite
RUST_LIB := ../target/wasm32-unknown-emscripten/release/libritestream_wasm.a
DIST := dist

# Functions exported to JS via wasm.exports.ritestream_*()
EXTRA_EXPORTS := _ritestream_create _ritestream_apply_ltx _ritestream_destroy _ritestream_error_msg _ritestream_info

# Resolve tool paths. EMSDK must be sourced (source emsdk_env.sh) before running.
BIN_EMCC := $(shell which emcc 2>/dev/null)
BIN_BASH := $(shell which bash 2>/dev/null)
BIN_WASM_STRIP := $(shell which wasm-strip 2>/dev/null)
BIN_WASM_OPT := $(shell which wasm-opt 2>/dev/null)

.PHONY: all clean rust sqlite check-emsdk sqlite3c config-make

all: sqlite

# --- Preflight check ---
check-emsdk:
ifeq (,$(BIN_EMCC))
	$(error emcc not found. Install Emscripten SDK and run: source emsdk_env.sh)
endif

# --- Rust staticlib for wasm32-unknown-emscripten ---
rust: $(RUST_LIB)

$(RUST_LIB): $(shell find ../crates/ritestream-wasm/src -name '*.rs') \
             $(shell find ../crates/ritestream-ltx/src -name '*.rs') \
             $(shell find ../crates/ritestream-sqlite/src -name '*.rs')
	cargo build \
		--manifest-path ../crates/ritestream-wasm/Cargo.toml \
		--target-dir ../target \
		--target wasm32-unknown-emscripten \
		--release

# --- SQLite amalgamation ---
sqlite3c: $(SQLITE_DIR)/sqlite3.c

$(SQLITE_DIR)/sqlite3.c:
	cd $(SQLITE_DIR) && ./configure --enable-all && make sqlite3.c

# --- Generate config.make for the WASM build if missing ---
config-make: $(SQLITE_DIR)/ext/wasm/config.make

$(SQLITE_DIR)/ext/wasm/config.make: check-emsdk
	@echo "Generating config.make for SQLite WASM build..."
	@echo "bin.bash = $(BIN_BASH)" > $@
	@echo "bin.emcc = $(BIN_EMCC)" >> $@
	@echo "bin.wasm-strip = $(BIN_WASM_STRIP)" >> $@
	@echo "bin.wasm-opt = $(BIN_WASM_OPT)" >> $@
	@echo "SHELL = $(BIN_BASH)" >> $@

# --- Build SQLite WASM with ritestream linked in ---
# Build only 32-bit vanilla (.js) and ESM (.mjs) targets — skip 64-bit variants
# since our Rust lib is compiled for wasm32. Output lands in $(SQLITE_DIR)/ext/wasm/jswasm/
EXPORTS_FILE := $(SQLITE_DIR)/ext/wasm/bld/EXPORTED_FUNCTIONS.api

sqlite: $(RUST_LIB) $(SQLITE_DIR)/sqlite3.c $(SQLITE_DIR)/ext/wasm/config.make
	cd $(SQLITE_DIR)/ext/wasm && $(MAKE) \
		"sqlite3_wasm_extra_init.c=$(CURDIR)/$(RUST_LIB)" \
		"emcc.flags=-sALLOW_MEMORY_GROWTH=1" \
		bld/EXPORTED_FUNCTIONS.api
	@echo "Appending ritestream exports to EXPORTED_FUNCTIONS.api..."
	@chmod u+w $(EXPORTS_FILE)
	@for sym in $(EXTRA_EXPORTS); do \
		grep -qxF "$$sym" $(EXPORTS_FILE) || echo "$$sym" >> $(EXPORTS_FILE); \
	done
	@chmod u-w $(EXPORTS_FILE)
	cd $(SQLITE_DIR)/ext/wasm && $(MAKE) \
		"sqlite3_wasm_extra_init.c=$(CURDIR)/$(RUST_LIB)" \
		"emcc.flags=-sALLOW_MEMORY_GROWTH=1" \
		b-vanilla b-esm
	mkdir -p $(DIST)
	cp $(SQLITE_DIR)/ext/wasm/jswasm/sqlite3.js $(DIST)/
	cp $(SQLITE_DIR)/ext/wasm/jswasm/sqlite3.mjs $(DIST)/
	cp $(SQLITE_DIR)/ext/wasm/jswasm/sqlite3.wasm $(DIST)/
	@echo ""
	@echo "Build complete: $(DIST)/"
	@echo "Serve with: python3 -m http.server 8000 --directory ."
	@echo "Open: http://localhost:8000/index.html"

clean:
	rm -rf $(DIST)
	cargo clean --manifest-path ../crates/ritestream-wasm/Cargo.toml --target wasm32-unknown-emscripten

distclean: clean
	rm -f $(SQLITE_DIR)/ext/wasm/config.make
