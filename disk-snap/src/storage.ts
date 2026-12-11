// storage.ts — thin file-system layer for the snapshot repository.
//
// All repository I/O goes through this class so that:
//   1. reads can be metered (the "bytes requested from the storage layer"
//      bound in the spec is measured here, regardless of OS cache hits);
//   2. writes use one crash-safe primitive (temp file + fsync + rename +
//      directory fsync);
//   3. no external service or native dependency is required.
import {
  closeSync,
  existsSync,
  fsyncSync,
  ftruncateSync,
  mkdirSync,
  openSync,
  readdirSync,
  readFileSync,
  readSync,
  renameSync,
  rmSync,
  statSync,
  writeSync,
} from "node:fs";
import { join, dirname } from "node:path";

export interface StorageOptions {
  // When false, skip per-file fsync (rename is still atomic). Used only to
  // keep the deliberately heavy test suite fast; production callers leave it
  // at the default (true) for full crash durability.
  durable?: boolean;
}

export class Storage {
  readonly root: string;
  readonly objectsDir: string;
  readonly versionsDir: string;
  readonly lockDir: string;
  readonly durable: boolean;
  // Total bytes handed back by readFile() since construction. Directory scans
  // and existence checks are metadata operations and are not counted.
  bytesRead = 0;
  private tmpSeq = 0;

  constructor(root: string, opts: StorageOptions = {}) {
    this.root = root;
    this.objectsDir = join(root, "objects");
    this.versionsDir = join(root, "versions");
    this.lockDir = join(root, "lock");
    this.durable = opts.durable ?? true;
    mkdirSync(this.objectsDir, { recursive: true });
    mkdirSync(this.versionsDir, { recursive: true });
  }

  objectPath(id: number): string {
    return join(this.objectsDir, `o${id}`);
  }
  hashPath(id: number): string {
    return join(this.objectsDir, `o${id}.sha256`);
  }
  versionPath(vid: string): string {
    return join(this.versionsDir, `${vid}.v`);
  }
  nextIdPath(): string {
    return join(this.objectsDir, "NEXT-ID");
  }
  packPath(name: string): string {
    return join(this.objectsDir, name);
  }
  joinObject(name: string): string {
    return join(this.objectsDir, name);
  }
  joinVersion(name: string): string {
    return join(this.versionsDir, name);
  }
  dirOf(path: string): string {
    return dirname(path) || ".";
  }

  // ---- reads (metered) ----------------------------------------------------

  readFile(path: string): Buffer {
    const buf = readFileSync(path);
    this.bytesRead += buf.length;
    return buf;
  }

  /** Read `length` bytes at `position` from an already-open file (metered). */
  readRange(fd: number, position: number, length: number): Buffer {
    const buf = Buffer.alloc(length);
    let off = 0;
    while (off < length) {
      const n = readSync(fd, buf, off, length - off, position + off);
      if (n <= 0) throw new Error(`short read at ${position} (wanted ${length})`);
      off += n;
    }
    this.bytesRead += length;
    return buf;
  }

  exists(path: string): boolean {
    return existsSync(path);
  }

  listObjects(): string[] {
    return readdirSync(this.objectsDir);
  }
  listVersions(): string[] {
    return readdirSync(this.versionsDir);
  }
  stat(path) {
    return statSync(path);
  }

  // ---- writes -------------------------------------------------------------

  openWrite(path: string): number {
    return openSync(path, "wx");
  }
  openRead(path: string): number {
    return openSync(path, "r");
  }
  /** Open a pack file for appending (creates it if absent). */
  openAppend(path: string): number {
    return openSync(path, "a");
  }
  append(fd: number, data: Buffer): void {
    let off = 0;
    while (off < data.length) {
      const n = writeSync(fd, data, off, data.length - off);
      if (n <= 0) throw new Error("short append");
      off += n;
    }
  }
  close(fd: number): void {
    closeSync(fd);
  }
  fsync(fd: number): void {
    fsyncSync(fd);
  }
  writeAt(fd: number, data: Buffer, position: number): void {
    let off = 0;
    while (off < data.length) {
      const n = writeSync(fd, data, off, data.length - off, position + off);
      if (n <= 0) throw new Error("short write");
      off += n;
    }
  }
  truncate(fd: number, length: number): void {
    ftruncateSync(fd, length);
  }
  rename(from: string, to: string): void {
    renameSync(from, to);
  }
  fsyncDir(path: string): void {
    const fd = openSync(path, "r");
    try {
      fsyncSync(fd);
    } finally {
      closeSync(fd);
    }
  }

  // Crash-safe publish: fully write `data` to a unique temp name, force it to
  // disk, then atomically rename over the target and fsync the directory so
  // the rename itself survives a power loss.
  atomicWrite(path: string, data: Buffer): void {
    const tmp = `${path}.tmp-${process.pid}-${(this.tmpSeq++).toString(36)}`;
    const fd = openSync(tmp, "wx");
    try {
      let off = 0;
      while (off < data.length) off += writeSync(fd, data, off);
      if (this.durable) fsyncSync(fd);
    } finally {
      closeSync(fd);
    }
    renameSync(tmp, path);
    if (this.durable) this.fsyncDir(this.dirOf(path));
  }

  remove(path: string): void {
    rmSync(path, { force: true });
    if (this.durable) this.fsyncDir(this.dirOf(path));
  }
}
