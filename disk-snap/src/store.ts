// store.ts — optional "pack" storage that folds many small object files into a
// constant number of files, without changing the repository's commit protocol.
//
// Why this exists
// ---------------
// Retaining every version of a long fork chain keeps one file per page table
// per fork. That grows the file COUNT without bound even though most bytes are
// shared, and the storage bounds are about count. A pack keeps the same bytes
// in one append-only file plus a small index, so the whole repository is a
// constant handful of files however many versions are retained.
//
// Layout
// ------
//   objects/PACK.<gen>   append-only sequence of records
//   objects/PACK.index   header + fixed-size entries sorted by key
//
// Record (all integers big-endian):
//   magic "DSPK"(4) | kind(1) | tag(1) | key u64(8) | length u32(4)
//   | payload(length bytes) | sha256(payload) 32 raw bytes
//
//   tag 0: key is an object id      kind 1: object page (payload or table)
//   tag 1: key is a version id      kind 2: 64-byte version record
//
// Index:
//   magic "DSPI"(4) | format(1) | generation u64(8) | count u64(8)
//   then `count` entries sorted by (tag, key):
//   tag(1) | key u64(8) | offset u64(8) | length u32(4) | kind(1) | sha256(32)
//
// Crash safety
// ------------
// Pack bytes are fsynced BEFORE the index that references them is replaced;
// the index is published with the repository's atomic temp+rename primitive.
// A crash therefore leaves either the previous index (all its records still
// present in the pack) or the new one. Unreferenced pack bytes left by a crash
// are ignored and later reclaimed by gc, which rewrites a fresh generation.
//
// Concurrency and freshness
// -------------------------
// Several processes share the pack. Each mutating batch runs under the
// repository lock. The in-memory index is re-read whenever the on-disk index
// changes (tracked by size+mtime), so a long-lived instance never publishes an
// index derived from stale state and never misses a record another process
// packed. Reads also fall back to loose files, so a version committed before a
// crash stays readable even if consolidation never re-runs.
import { createHash } from "node:crypto";
import { Storage } from "./storage.ts";

const PACK_BASE = "PACK";
const REC_MAGIC = Buffer.from("DSPK");
const IDX_MAGIC = Buffer.from("DSPI");
const IDX_FORMAT = 1;
const REC_HEADER = 4 + 1 + 1 + 8 + 4; // magic, kind, tag, key, length
const HASH_BYTES = 32;
const IDX_HEADER = 4 + 1 + 8 + 8; // magic, format, generation, count
const ENTRY_SIZE = 1 + 8 + 8 + 4 + 1 + HASH_BYTES; // tag,key,offset,length,kind,hash
const U64_MASK = (1n << 64n) - 1n;

export const TAG_OBJECT = 0;
export const TAG_VERSION = 1;
export const KIND_OBJECT = 1;
export const KIND_VERSION = 2;

export interface PackEntry {
  key: bigint;
  offset: number;
  length: number;
  kind: number;
  hash: string;
}

export interface AppendRecord {
  key: bigint;
  kind: number;
  data: Buffer;
}

/** Pack key for a numeric object id (tag 0). */
export function keyOfObject(id: number): bigint {
  return BigInt(id);
}

/** Pack key for a 16-hex-character version id (tag 1). */
export function keyOfVersion(id: string): bigint {
  return (BigInt(TAG_VERSION) << 64n) | BigInt(`0x${id}`);
}

export function isVersionKey(key: bigint): boolean {
  return Number(key >> 64n) === TAG_VERSION;
}

export function versionIdOfKey(key: bigint): string {
  return (key & U64_MASK).toString(16).padStart(16, "0");
}

export function objectIdOfKey(key: bigint): number {
  return Number(key & U64_MASK);
}

export function keyTag(key: bigint): number {
  return Number(key >> 64n);
}

export class PackStore {
  private readonly storage: Storage;
  private readonly dir: string;
  private generation = 0;
  private entries: PackEntry[] = [];
  private byKey = new Map<bigint, PackEntry>();
  /** Signature (size:mtimeMs) of the index this in-memory state reflects. */
  private signature: string | null = null;

  constructor(storage: Storage, dir: string) {
    this.storage = storage;
    this.dir = dir;
  }

  private get indexPath(): string {
    return `${this.dir}/${PACK_BASE}.index`;
  }
  private genPath(gen: number): string {
    return `${this.dir}/${PACK_BASE}.${gen}`;
  }

  private currentSignature(): string | null {
    try {
      const st = this.storage.stat(this.indexPath);
      // inode changes on the atomic rename that publishes an index, so this
      // detects replacements even when size and mtime are unchanged.
      return `${st.ino}:${st.size}:${st.mtimeMs}`;
    } catch {
      return null;
    }
  }

  /** Re-read the index if it changed on disk (cheap stat, no byte read). */
  private refresh(): void {
    const sig = this.currentSignature();
    if (sig === this.signature) return;
    this.signature = sig;
    if (sig === null) {
      this.generation = 0;
      this.entries = [];
      this.byKey = new Map();
      return;
    }
    this.loadFromDisk();
  }

  private loadFromDisk(): void {
    let buf: Buffer;
    try {
      buf = this.storage.readFile(this.indexPath);
    } catch {
      this.generation = 0;
      this.entries = [];
      this.byKey = new Map();
      return;
    }
    this.generation = 0;
    this.entries = [];
    this.byKey = new Map();
    if (buf.length < IDX_HEADER || !buf.subarray(0, 4).equals(IDX_MAGIC)) return;
    if (buf.readUInt8(4) !== IDX_FORMAT) return;
    const gen = Number(buf.readBigUInt64BE(5));
    const count = Number(buf.readBigUInt64BE(13));
    if (IDX_HEADER + count * ENTRY_SIZE > buf.length) return;
    const entries: PackEntry[] = [];
    const byKey = new Map<bigint, PackEntry>();
    for (let i = 0; i < count; i++) {
      const at = IDX_HEADER + i * ENTRY_SIZE;
      const key = (BigInt(buf.readUInt8(at)) << 64n) | buf.readBigUInt64BE(at + 1);
      const e: PackEntry = {
        key,
        offset: Number(buf.readBigUInt64BE(at + 9)),
        length: buf.readUInt32BE(at + 17),
        kind: buf.readUInt8(at + 21),
        hash: buf.subarray(at + 22, at + 22 + HASH_BYTES).toString("hex"),
      };
      entries.push(e);
      byKey.set(key, e);
    }
    this.generation = gen;
    this.entries = entries;
    this.byKey = byKey;
  }

  lookup(key: bigint): PackEntry | undefined {
    this.refresh();
    return this.byKey.get(key);
  }

  /** All packed keys (versions and objects). */
  keys(): bigint[] {
    this.refresh();
    return this.entries.map((e) => e.key);
  }

  read(key: bigint): Buffer | undefined {
    this.refresh();
    const e = this.byKey.get(key);
    return e ? this.readEntry(e) : undefined;
  }

  /**
   * Like read(), but forces an index re-read and retries once. Callers use
   * this after a loose file vanished underneath them: a concurrent
   * consolidation may have published the pack entry and unlinked the loose
   * copy between this process's last index refresh and its fallback read.
   */
  readFresh(key: bigint): Buffer | undefined {
    this.signature = null;
    return this.read(key);
  }

  hasFresh(key: bigint): boolean {
    this.signature = null;
    return this.lookup(key) !== undefined;
  }

  private readEntry(e: PackEntry): Buffer | undefined {
    if (this.generation === 0) return undefined;
    let fd: number;
    try {
      fd = this.storage.openRead(this.genPath(this.generation));
    } catch {
      return undefined;
    }
    try {
      const header = this.storage.readRange(fd, e.offset, REC_HEADER);
      if (!header.subarray(0, 4).equals(REC_MAGIC)) return undefined;
      if (header.readUInt8(4) !== e.kind) return undefined;
      const tag = header.readUInt8(5);
      const value = header.readBigUInt64BE(6);
      if (((BigInt(tag) << 64n) | value) !== e.key) return undefined;
      if (header.readUInt32BE(14) !== e.length) return undefined;
      const dataOffset = e.offset + REC_HEADER;
      const data = this.storage.readRange(fd, dataOffset, e.length);
      const digest = this.storage.readRange(fd, dataOffset + e.length, HASH_BYTES);
      if (createHash("sha256").update(data).digest().compare(digest) !== 0) return undefined;
      return data;
    } catch {
      return undefined;
    } finally {
      this.storage.close(fd);
    }
  }

  /**
   * Append records and publish the merged index. Caller must hold the repo
   * lock. Returns the number of records written. The index rename is the
   * single commit point for the whole batch.
   */
  append(records: AppendRecord[]): number {
    this.refresh();
    if (records.length === 0) return 0;
    if (this.generation === 0) this.generation = this.freshGeneration();
    const path = this.genPath(this.generation);
    let start = 0;
    try {
      start = this.storage.stat(path).size;
    } catch {
      start = 0;
    }
    const fd = this.storage.openAppend(path);
    const added: PackEntry[] = [];
    let offset = start;
    try {
      for (const rec of records) {
        const digest = createHash("sha256").update(rec.data).digest();
        const header = Buffer.alloc(REC_HEADER);
        REC_MAGIC.copy(header, 0);
        header.writeUInt8(rec.kind, 4);
        header.writeUInt8(keyTag(rec.key), 5);
        header.writeBigUInt64BE(rec.key & U64_MASK, 6);
        header.writeUInt32BE(rec.data.length, 14);
        this.storage.append(fd, header);
        this.storage.append(fd, rec.data);
        this.storage.append(fd, digest);
        added.push({
          key: rec.key,
          offset,
          length: rec.data.length,
          kind: rec.kind,
          hash: digest.toString("hex"),
        });
        offset += REC_HEADER + rec.data.length + HASH_BYTES;
      }
      this.storage.fsync(fd);
    } finally {
      this.storage.close(fd);
    }
    const merged = this.merge(added);
    this.publishIndex(merged, this.generation);
    return added.length;
  }

  /** Drop index entries by key (pack bytes become reclaimable garbage). */
  removeKeys(keys: bigint[]): number {
    this.refresh();
    if (keys.length === 0) return 0;
    const drop = new Set(keys);
    const next = this.entries.filter((e) => !drop.has(e.key));
    if (next.length === this.entries.length) return 0;
    this.publishIndex(next, this.generation);
    return this.entries.length - next.length;
  }

  /**
   * Rewrite the pack keeping only entries accepted by `keep`, into a fresh
   * generation. Caller holds the repo lock. The new index is published before
   * the old generation is removed, so readers never see a missing file.
   */
  rewrite(keep: (entry: PackEntry) => boolean): { dropped: number; freedBytes: number } {
    this.refresh();
    if (this.generation === 0) return { dropped: 0, freedBytes: 0 };
    const survivors: Array<{ entry: PackEntry; data: Buffer }> = [];
    let freedBytes = 0;
    let dropped = 0;
    for (const e of this.entries) {
      if (!keep(e)) {
        freedBytes += e.length;
        dropped += 1;
        continue;
      }
      const data = this.readEntry(e);
      if (data === undefined) {
        // Unreadable but retained entry: keep it pointing at the old
        // generation by abandoning the rewrite (never lose live data).
        return { dropped: 0, freedBytes: 0 };
      }
      survivors.push({ entry: e, data });
    }
    if (dropped === 0) return { dropped: 0, freedBytes: 0 };
    const nextGen = this.freshGeneration();
    const path = this.genPath(nextGen);
    const fd = this.storage.openWrite(path);
    const next: PackEntry[] = [];
    let offset = 0;
    try {
      for (const { entry, data } of survivors) {
        const digest = Buffer.from(entry.hash, "hex");
        const header = Buffer.alloc(REC_HEADER);
        REC_MAGIC.copy(header, 0);
        header.writeUInt8(entry.kind, 4);
        header.writeUInt8(keyTag(entry.key), 5);
        header.writeBigUInt64BE(entry.key & U64_MASK, 6);
        header.writeUInt32BE(data.length, 14);
        this.storage.writeAt(fd, header, offset);
        this.storage.writeAt(fd, data, offset + REC_HEADER);
        this.storage.writeAt(fd, digest, offset + REC_HEADER + data.length);
        next.push({ ...entry, offset });
        offset += REC_HEADER + data.length + HASH_BYTES;
      }
      this.storage.fsync(fd);
    } finally {
      this.storage.close(fd);
    }
    const oldGen = this.generation;
    this.publishIndex(next, nextGen);
    this.generation = nextGen;
    this.cleanupGenerations(nextGen);
    try {
      if (oldGen !== nextGen) this.storage.remove(this.genPath(oldGen));
    } catch { /* already gone */ }
    return { dropped, freedBytes };
  }

  /** Merge newly appended entries with the current ones, sorted by key. */
  private merge(added: PackEntry[]): PackEntry[] {
    const map = new Map(this.entries.map((e) => [e.key, e]));
    for (const e of added) map.set(e.key, e);
    return [...map.values()].sort((a, b) => (a.key < b.key ? -1 : a.key > b.key ? 1 : 0));
  }

  private freshGeneration(): number {
    let max = this.generation;
    for (const name of this.storage.listObjects()) {
      const m = /^PACK\.(\d+)$/.exec(name);
      if (m) max = Math.max(max, Number(m[1]));
    }
    return max + 1;
  }

  private cleanupGenerations(keep: number): void {
    for (const name of this.storage.listObjects()) {
      const m = /^PACK\.(\d+)$/.exec(name);
      if (m && Number(m[1]) !== keep) {
        try { this.storage.remove(this.storage.joinObject(name)); } catch { /* gone */ }
      }
    }
  }

  private publishIndex(entries: PackEntry[], gen: number): void {
    const buf = Buffer.alloc(IDX_HEADER + entries.length * ENTRY_SIZE);
    IDX_MAGIC.copy(buf, 0);
    buf.writeUInt8(IDX_FORMAT, 4);
    buf.writeBigUInt64BE(BigInt(gen), 5);
    buf.writeBigUInt64BE(BigInt(entries.length), 13);
    let at = IDX_HEADER;
    for (const e of entries) {
      buf.writeUInt8(keyTag(e.key), at);
      buf.writeBigUInt64BE(e.key & U64_MASK, at + 1);
      buf.writeBigUInt64BE(BigInt(e.offset), at + 9);
      buf.writeUInt32BE(e.length, at + 17);
      buf.writeUInt8(e.kind, at + 21);
      Buffer.from(e.hash, "hex").copy(buf, at + 22);
      at += ENTRY_SIZE;
    }
    this.storage.atomicWrite(this.indexPath, buf);
    this.entries = entries;
    this.byKey = new Map(entries.map((e) => [e.key, e]));
    this.generation = gen;
    this.signature = this.currentSignature();
  }
}
