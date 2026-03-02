import type { LtxFileInfo, StorageClient } from "./types.js";

/**
 * HTTP storage client for fetching LTX files from a CDN or HTTP server.
 *
 * Expects LTX files served at:
 *   `{baseUrl}/{level:04x}/{minTxid:016x}-{maxTxid:016x}.ltx`
 *
 * Expects a manifest file at:
 *   `{baseUrl}/{level:04x}/manifest.json`
 *
 * Manifest format: `[{ "minTxid": "hex", "maxTxid": "hex", "size": number }, ...]`
 */
export class HttpStorage implements StorageClient {
  constructor(private baseUrl: string) {}

  async listLtxFiles(
    level: number,
    seekTxid?: bigint,
  ): Promise<LtxFileInfo[]> {
    const levelHex = level.toString(16).padStart(4, "0");
    const url = `${this.baseUrl}/${levelHex}/manifest.json`;

    const resp = await fetch(url);
    if (!resp.ok) {
      if (resp.status === 404) return [];
      throw new Error(`Failed to list LTX files: ${resp.status} ${url}`);
    }

    const entries: Array<{
      minTxid: string;
      maxTxid: string;
      size: number;
    }> = await resp.json();

    const files: LtxFileInfo[] = entries.map((e) => ({
      level,
      minTxid: BigInt("0x" + e.minTxid),
      maxTxid: BigInt("0x" + e.maxTxid),
      size: e.size,
    }));

    if (seekTxid !== undefined && seekTxid > 0n) {
      return files.filter((f) => f.maxTxid > seekTxid);
    }
    return files;
  }

  async fetchLtxFile(info: LtxFileInfo): Promise<ArrayBuffer> {
    const levelHex = info.level.toString(16).padStart(4, "0");
    const minHex = info.minTxid.toString(16).padStart(16, "0");
    const maxHex = info.maxTxid.toString(16).padStart(16, "0");
    const url = `${this.baseUrl}/${levelHex}/${minHex}-${maxHex}.ltx`;

    const resp = await fetch(url);
    if (!resp.ok) {
      throw new Error(`Failed to fetch LTX file: ${resp.status} ${url}`);
    }
    return resp.arrayBuffer();
  }
}

/**
 * S3-compatible storage client using presigned URLs.
 *
 * Provide a `presign` function that generates presigned URLs for a given
 * object key. The key format matches ritestream-storage:
 *   `{prefix}/{level:04x}/{minTxid:016x}-{maxTxid:016x}.ltx`
 */
export class S3Storage implements StorageClient {
  constructor(
    private prefix: string,
    private presign: (key: string) => Promise<string>,
    private listEndpoint?: string,
  ) {}

  async listLtxFiles(
    level: number,
    seekTxid?: bigint,
  ): Promise<LtxFileInfo[]> {
    if (!this.listEndpoint) {
      throw new Error(
        "S3Storage.listLtxFiles requires a listEndpoint or custom implementation",
      );
    }

    const levelHex = level.toString(16).padStart(4, "0");
    const params = new URLSearchParams({ level: levelHex });
    if (seekTxid !== undefined && seekTxid > 0n) {
      params.set("after", seekTxid.toString(16));
    }

    const resp = await fetch(`${this.listEndpoint}?${params}`);
    if (!resp.ok) {
      throw new Error(`Failed to list LTX files: ${resp.status}`);
    }

    const entries: Array<{
      minTxid: string;
      maxTxid: string;
      size: number;
    }> = await resp.json();

    return entries.map((e) => ({
      level,
      minTxid: BigInt("0x" + e.minTxid),
      maxTxid: BigInt("0x" + e.maxTxid),
      size: e.size,
    }));
  }

  async fetchLtxFile(info: LtxFileInfo): Promise<ArrayBuffer> {
    const levelHex = info.level.toString(16).padStart(4, "0");
    const minHex = info.minTxid.toString(16).padStart(16, "0");
    const maxHex = info.maxTxid.toString(16).padStart(16, "0");
    const key = `${this.prefix}/${levelHex}/${minHex}-${maxHex}.ltx`;

    const url = await this.presign(key);
    const resp = await fetch(url);
    if (!resp.ok) {
      throw new Error(`Failed to fetch LTX file: ${resp.status} ${key}`);
    }
    return resp.arrayBuffer();
  }
}
