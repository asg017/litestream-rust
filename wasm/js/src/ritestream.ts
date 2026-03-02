import type { EmscriptenModule, RitestreamOptions } from "./types.js";
import { WasmMemory } from "./memory.js";

/** A ritestream read-only replica database backed by WASM SQLite. */
export class RitestreamDatabase {
  private mem: WasmMemory;
  private pollTimer: ReturnType<typeof setInterval> | null = null;
  private currentTxid = 0n;

  constructor(
    private opts: RitestreamOptions,
    private module: EmscriptenModule,
  ) {
    this.mem = new WasmMemory(module);
  }

  /** Initialize: register the database and perform initial hydration. */
  async init(): Promise<void> {
    const namePtr = this.mem.allocateString(this.opts.name);
    try {
      const rc = this.module._ritestream_create(
        namePtr,
        this.opts.maxPages ?? 0,
      );
      if (rc !== 0) {
        const errPtr = this.module._ritestream_error_msg();
        throw new Error(
          this.mem.readString(errPtr) ?? "ritestream_create failed",
        );
      }
    } finally {
      this.mem.free(namePtr);
    }

    await this.hydrate();
  }

  /** Download all LTX files and apply them (levels 3 down to 0). */
  private async hydrate(): Promise<void> {
    let maxTxid = 0n;

    for (let level = 3; level >= 0; level--) {
      const files = await this.opts.storage.listLtxFiles(level, 0n);
      for (const file of files) {
        if (file.maxTxid <= maxTxid) continue;
        const data = await this.opts.storage.fetchLtxFile(file);
        this.applyLtx(data);
        if (file.maxTxid > maxTxid) maxTxid = file.maxTxid;
      }
    }

    this.currentTxid = maxTxid;
  }

  /** Apply a single LTX file's bytes to the WASM page cache. */
  private applyLtx(data: ArrayBuffer): void {
    const { ptr: dataPtr, len } = this.mem.allocateBytes(data);
    const namePtr = this.mem.allocateString(this.opts.name);
    try {
      const rc = this.module._ritestream_apply_ltx(namePtr, dataPtr, len);
      if (rc !== 0) {
        const errPtr = this.module._ritestream_error_msg();
        throw new Error(
          this.mem.readString(errPtr) ?? "ritestream_apply_ltx failed",
        );
      }
    } finally {
      this.mem.free(dataPtr);
      this.mem.free(namePtr);
    }
  }

  /** Start polling for new LTX files at level 0. */
  startPolling(intervalMs?: number): void {
    if (this.pollTimer !== null) return;
    const interval = intervalMs ?? this.opts.pollInterval ?? 1000;
    this.pollTimer = setInterval(() => {
      this.poll().catch((e) => console.warn("ritestream poll error:", e));
    }, interval);
  }

  /** Poll once for new LTX files at level 0. */
  async poll(): Promise<boolean> {
    const files = await this.opts.storage.listLtxFiles(0, this.currentTxid);
    let changed = false;

    for (const file of files) {
      if (file.maxTxid <= this.currentTxid) continue;
      const data = await this.opts.storage.fetchLtxFile(file);
      this.applyLtx(data);
      if (file.maxTxid > this.currentTxid) {
        this.currentTxid = file.maxTxid;
      }
      changed = true;
    }

    return changed;
  }

  /** Stop polling. */
  stopPolling(): void {
    if (this.pollTimer !== null) {
      clearInterval(this.pollTimer);
      this.pollTimer = null;
    }
  }

  /** Get the current max TXID that has been applied. */
  get txid(): bigint {
    return this.currentTxid;
  }

  /** Destroy the database entry and free memory. */
  close(): void {
    this.stopPolling();
    const namePtr = this.mem.allocateString(this.opts.name);
    try {
      this.module._ritestream_destroy(namePtr);
    } finally {
      this.mem.free(namePtr);
    }
  }
}
