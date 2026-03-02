import type { EmscriptenModule } from "./types.js";

/** Helper for passing data between JS and WASM linear memory. */
export class WasmMemory {
  constructor(private module: EmscriptenModule) {}

  /** Allocate WASM memory, copy JS data in, return pointer. Caller must free. */
  allocateBytes(data: ArrayBuffer): { ptr: number; len: number } {
    const bytes = new Uint8Array(data);
    const ptr = this.module._malloc(bytes.length);
    if (ptr === 0) throw new Error("WASM malloc failed");
    this.module.HEAPU8.set(bytes, ptr);
    return { ptr, len: bytes.length };
  }

  /** Free WASM memory. */
  free(ptr: number): void {
    this.module._free(ptr);
  }

  /** Allocate a null-terminated C string, return pointer. Caller must free. */
  allocateString(str: string): number {
    const len = this.module.lengthBytesUTF8(str) + 1;
    const ptr = this.module._malloc(len);
    if (ptr === 0) throw new Error("WASM malloc failed");
    this.module.stringToUTF8(str, ptr, len);
    return ptr;
  }

  /** Read a C string from WASM memory. Returns null if pointer is 0. */
  readString(ptr: number): string | null {
    if (ptr === 0) return null;
    return this.module.UTF8ToString(ptr);
  }

  /** Read a u32 from WASM memory at the given byte offset. */
  readU32(byteOffset: number): number {
    return this.module.HEAPU32[byteOffset >> 2];
  }
}
