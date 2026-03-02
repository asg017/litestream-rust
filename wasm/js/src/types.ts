/** Metadata about an LTX file in storage. */
export interface LtxFileInfo {
  level: number;
  minTxid: bigint;
  maxTxid: bigint;
  size: number;
}

/** Pluggable storage backend for fetching LTX files. */
export interface StorageClient {
  /** List LTX files at the given level, optionally seeking past a TXID. */
  listLtxFiles(level: number, seekTxid?: bigint): Promise<LtxFileInfo[]>;

  /** Fetch an LTX file's bytes. */
  fetchLtxFile(info: LtxFileInfo): Promise<ArrayBuffer>;
}

/** Options for creating a RitestreamDatabase. */
export interface RitestreamOptions {
  /** Database name (must match what's used in SQLite open). */
  name: string;
  /** Storage client for fetching LTX files. */
  storage: StorageClient;
  /** Maximum pages to cache in WASM memory (0 = unlimited). Default: 0. */
  maxPages?: number;
  /** Polling interval in milliseconds. Default: 1000. */
  pollInterval?: number;
}

/** Emscripten Module interface (subset of what we use). */
export interface EmscriptenModule {
  _malloc(size: number): number;
  _free(ptr: number): void;
  _ritestream_create(name: number, maxPages: number): number;
  _ritestream_apply_ltx(name: number, data: number, len: number): number;
  _ritestream_destroy(name: number): number;
  _ritestream_error_msg(): number;
  _ritestream_info(
    name: number,
    outPageSize: number,
    outDbSize: number,
    outMaxTxidLo: number,
    outMaxTxidHi: number,
  ): number;
  HEAPU8: Uint8Array;
  HEAPU32: Uint32Array;
  UTF8ToString(ptr: number): string;
  stringToUTF8(str: string, outPtr: number, maxBytes: number): void;
  lengthBytesUTF8(str: string): number;
}
