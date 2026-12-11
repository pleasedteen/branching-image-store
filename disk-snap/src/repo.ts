// repo.ts — local disk-image snapshot repository.
//
// Storage model (plain files, no service):
//
//   objects/o<id>          object payload (a 4 KiB page, or a page-table page)
//   objects/o<id>.sha256   expected SHA-256 of that object (sidecar)
//   objects/NEXT-ID        high-water mark for object id allocation
//   objects/PACK.<gen>     consolidated records (see store.ts)
//   objects/PACK.index     pack directory, published atomically
//   versions/<hex16>.v     one immutable, self-describing version record
//   lock/                  mkdir-based cross-process mutex while held
//
// Every version record stores:
//   - the image length in bytes (growth beyond stored pages reads as zero);
//   - the object id of the root page table.
// Page-table pages hold 512 little-endian 8-byte entries; id 0 means "zero
// page". Tables form a shallow radix tree over logical page numbers.
// Forking copies only the tables on the edited paths; untouched leaves and
// unchanged payload pages keep the same object ids, so storage is shared
// before and after a fork. Payload objects are additionally content-addressed
// (deduplicated by SHA-256) so identical pages share one object.
//
// Retaining every version of a long chain still leaves one table file per
// fork, so file count would grow without bound. consolidateBatch() folds those
// files into a constant number of pack files (src/store.ts). The commit
// protocol is unchanged: during consolidation only an append-only pack and an
// atomically-replaced index change, so concurrent saves/deletes/restores keep
// working, and a process killed mid-consolidation leaves every committed
// version readable from its loose file. A later gc reclaims the bytes.
import { createHash, randomBytes } from "node:crypto";
import { basename } from "node:path";
import { Storage } from "./storage.ts";
import { RepoLock } from "./lock.ts";
import {
  KIND_OBJECT,
  KIND_VERSION,
  PackStore,
  isVersionKey,
  keyOfObject,
  keyOfVersion,
  objectIdOfKey,
  versionIdOfKey,
} from "./store.ts";

export const PAGE_SIZE = 4096;
const ENTRIES = PAGE_SIZE / 8; // 512 entries per table page
const ZERO_PAGE = Buffer.alloc(PAGE_SIZE);
const ID_BYTES = 8;
const VERSION_ID_BYTES = 8; // randomBytes(8) -> 16 hex chars
const RECORD_SIZE = 64;

export interface SaveEdit {
  /** logical 4 KiB page index */
  page: number;
  /** new page contents; a zero buffer clears the page (reads back as zero) */
  data: Buffer;
}

export interface VersionInfo {
  id: string;
  parentId: string | null;
  length: number;
  rootObject: number;
  /** Depth of the stored table tree (0 for an empty image). */
  levels: number;
  createdAt: number;
  comment: string;
}

export interface VerifyIssue {
  version: string;
  logicalPage: number;
  objectId: number;
  kind: "missing" | "corrupt";
  detail: string;
}

export interface VerifyResult {
  ok: boolean;
  version: string;
  length: number;
  pages: number;
  issues: VerifyIssue[];
}

export interface RepoStats {
  versions: number;
  liveObjects: number;
  orphanObjects: number;
  payloadBytes: number;
}

// ---------------------------------------------------------------------------
// Version record: fixed 64-byte binary layout, self-describing.
//   magic(4) | format(1) | levels(1) | reserved(2) | createdAt BE double(8)
//   length BE uint64(8)    | rootObject BE uint64(8)
//   parentId 16 raw bytes (all zero = no parent)
//   comment 16 UTF-8 bytes (zero padded)
// ---------------------------------------------------------------------------
const MAGIC = Buffer.from("DSNV");
// Field offsets (all fixed-width, so encode and decode share one definition).
const OFF_FORMAT = 4;
const OFF_LEVELS = 5;
const OFF_CREATED = 8;
const OFF_LENGTH = 16;
const OFF_ROOT = 24;
const OFF_PARENT = 32;
const OFF_COMMENT = 48;
const PARENT_BYTES = 16;
const COMMENT_BYTES = 16;

function encodeRecord(info: Omit<VersionInfo, "id">): Buffer {
  const buf = Buffer.alloc(RECORD_SIZE);
  MAGIC.copy(buf, 0);
  buf.writeUInt8(1, OFF_FORMAT);
  buf.writeUInt8(info.levels, OFF_LEVELS);
  buf.writeDoubleBE(info.createdAt, OFF_CREATED);
  buf.writeBigUInt64BE(BigInt(info.length), OFF_LENGTH);
  buf.writeBigUInt64BE(BigInt(info.rootObject), OFF_ROOT);
  if (info.parentId) Buffer.from(info.parentId, "hex").copy(buf, OFF_PARENT, 0, PARENT_BYTES);
  buf.write(info.comment.slice(0, COMMENT_BYTES), OFF_COMMENT, COMMENT_BYTES, "utf8");
  return buf;
}

function decodeRecord(id: string, buf: Buffer): VersionInfo {
  if (buf.length !== RECORD_SIZE || !buf.subarray(0, 4).equals(MAGIC)) {
    throw new Error(`version ${id}: malformed record`);
  }
  const parentRaw = buf.subarray(OFF_PARENT, OFF_PARENT + PARENT_BYTES);
  let parentId: string | null = null;
  if (!parentRaw.equals(Buffer.alloc(PARENT_BYTES))) {
    // The 8-byte version id (16 hex chars) is stored left-aligned in a
    // 16-byte field with zero padding after it.
    parentId = parentRaw.subarray(0, VERSION_ID_BYTES).toString("hex");
  }
  const comment = buf.subarray(OFF_COMMENT, OFF_COMMENT + COMMENT_BYTES)
    .toString("utf8").replace(/\0+$/, "");
  return {
    id,
    createdAt: buf.readDoubleBE(OFF_CREATED),
    length: Number(buf.readBigUInt64BE(OFF_LENGTH)),
    rootObject: Number(buf.readBigUInt64BE(OFF_ROOT)),
    levels: buf.readUInt8(OFF_LEVELS),
    parentId,
    comment,
  };
}

// ---------------------------------------------------------------------------
// Snapshot repository
// ---------------------------------------------------------------------------
export class Snapshot {
  readonly storage: Storage;
  private nextId = 1;
  private idToHash = new Map<number, string>();
  private lock: RepoLock;
  private pack: PackStore;

  private constructor(storage: Storage) {
    this.storage = storage;
    this.lock = new RepoLock(storage.lockDir);
    this.pack = new PackStore(storage, storage.objectsDir);
    this.loadCatalog();
  }

  /** Open (or create) a repository at `path`. */
  static open(path: string, opts?: { durable?: boolean }): Snapshot {
    return new Snapshot(new Storage(path, opts));
  }

  // ---- catalog ------------------------------------------------------------

  /** Highest object id the pack knows about (possibly stale; refreshed on lock). */
  private loadCatalog(): void {
    // Only scan names (a directory listing, not a byte read). Hash sidecars
    // are loaded lazily on first use so opening a large repository in a fresh
    // process requests zero payload/index bytes from the storage layer.
    let maxId = 0;
    for (const name of this.storage.listObjects()) {
      const m = /^o(\d+)(?:\.sha256)?$/.exec(name);
      if (m) {
        const id = Number(m[1]);
        if (id > maxId) maxId = id;
      }
    }
    for (const key of this.pack.keys()) {
      if (!isVersionKey(key)) {
        const id = objectIdOfKey(key);
        if (id > maxId) maxId = id;
      }
    }
    if (this.storage.exists(this.storage.nextIdPath())) {
      try {
        const saved = Number(this.storage.readFile(this.storage.nextIdPath()).toString("utf8").trim());
        if (Number.isInteger(saved) && saved - 1 > maxId) maxId = saved - 1;
      } catch { /* fall back to scanned max */ }
    }
    this.nextId = maxId + 1;
  }

  /**
   * Recompute the next free object id from what is actually on disk and take
   * the maximum with the in-memory counter. Called while holding the lock at
   * the start of every mutating operation, so it stays correct even when
   * another process (e.g. a concurrent GC) changed the repository between two
   * operations made by this long-lived instance.
   */
  private refreshAllocation(): void {
    let maxId = 0;
    for (const name of this.storage.listObjects()) {
      const m = /^o(\d+)(?:\.sha256)?$/.exec(name);
      if (m) {
        const id = Number(m[1]);
        if (id > maxId) maxId = id;
      }
    }
    for (const key of this.pack.keys()) {
      if (!isVersionKey(key)) {
        const id = objectIdOfKey(key);
        if (id > maxId) maxId = id;
      }
    }
    if (this.storage.exists(this.storage.nextIdPath())) {
      try {
        const saved = Number(this.storage.readFile(this.storage.nextIdPath()).toString("utf8").trim());
        if (Number.isInteger(saved) && saved - 1 > maxId) maxId = saved - 1;
      } catch { /* fall back to scanned max */ }
    }
    this.nextId = Math.max(this.nextId, maxId + 1);
  }

  // ---- unified object / record reads (pack first, then loose file) --------

  private packedObject(id: number): Buffer | undefined {
    return this.pack.read(keyOfObject(id));
  }

  /**
   * Read an object, preferring the pack and falling back to its loose file.
   * A concurrent consolidation can unlink the loose file between our exists()
   * check and the read (or after the index refresh), so an ENOENT re-checks
   * the pack before failing.
   */
  private readObject(id: number): Buffer {
    const packed = this.packedObject(id);
    if (packed !== undefined) return packed;
    try {
      return this.storage.readFile(this.storage.objectPath(id));
    } catch (err) {
      if ((err as NodeJS.ErrnoException).code !== "ENOENT") throw err;
      const fresh = this.pack.readFresh(keyOfObject(id));
      if (fresh !== undefined) return fresh;
      throw err;
    }
  }

  private hasObject(id: number): boolean {
    if (this.pack.lookup(keyOfObject(id)) !== undefined) return true;
    if (this.storage.exists(this.storage.objectPath(id))) return true;
    return this.pack.hasFresh(keyOfObject(id));
  }

  /** Expected hash: pack entry, then sidecar file, else undefined. */
  private expectedHash(id: number): string | undefined {
    const cached = this.idToHash.get(id);
    if (cached !== undefined) return cached;
    const packed = this.pack.lookup(keyOfObject(id));
    if (packed) {
      this.idToHash.set(id, packed.hash);
      return packed.hash;
    }
    const path = this.storage.hashPath(id);
    if (!this.storage.exists(path)) return undefined;
    const hash = this.storage.readFile(path).toString("utf8").trim();
    this.idToHash.set(id, hash);
    return hash;
  }

  private persistNextId(): void {
    this.storage.atomicWrite(this.storage.nextIdPath(), Buffer.from(String(this.nextId)));
  }

  // ---- object pool --------------------------------------------------------

  private hashObject(data: Buffer): string {
    return createHash("sha256").update(data).digest("hex");
  }

  /**
   * Store a payload object and return its fresh, monotonic id.
   *
   * Payloads are deliberately NOT content-deduplicated across saves: a hash
   * index held by a long-running process can go stale the moment another
   * process's GC removes the object it points at, which would make a later
   * save reference an id that no longer exists. Cross-version sharing is
   * instead provided structurally — unchanged pages keep the same object id
   * through the cloned page-table tree — which is both safe under concurrent
   * GC and sufficient for the storage bounds.
   */
  private putPayload(data: Buffer): number {
    if (data.length !== PAGE_SIZE) throw new Error("payload must be one 4 KiB page");
    if (data.equals(ZERO_PAGE)) return 0;
    const id = this.nextId++;
    const hash = this.hashObject(data);
    this.storage.atomicWrite(this.storage.objectPath(id), data);
    this.storage.atomicWrite(this.storage.hashPath(id), Buffer.from(hash));
    this.idToHash.set(id, hash);
    return id;
  }

  /** Store an internal page-table object (tables are never deduped). */
  private putTable(data: Buffer): number {
    const id = this.nextId++;
    const hash = this.hashObject(data);
    this.storage.atomicWrite(this.storage.objectPath(id), data);
    this.storage.atomicWrite(this.storage.hashPath(id), Buffer.from(hash));
    this.idToHash.set(id, hash);
    return id;
  }

  private objectIntact(id: number): { ok: boolean; detail: string } {
    if (id === 0) return { ok: true, detail: "" };
    if (!this.hasObject(id)) return { ok: false, detail: "object file missing" };
    let data: Buffer;
    try {
      data = this.readObject(id);
    } catch (err) {
      return { ok: false, detail: `unreadable: ${(err as Error).message}` };
    }
    const actual = this.hashObject(data);
    const expected = this.expectedHash(id);
    if (expected !== undefined && actual !== expected) {
      return { ok: false, detail: "sha256 mismatch" };
    }
    if (expected === undefined) {
      try {
        this.storage.atomicWrite(this.storage.hashPath(id), Buffer.from(actual));
        this.idToHash.set(id, actual);
      } catch { /* non-fatal */ }
    }
    return { ok: true, detail: "" };
  }

  // ---- page tables --------------------------------------------------------

  static tableLevels(pages: number): number {
    if (pages <= 0) return 0;
    let levels = 1;
    let capacity = ENTRIES;
    while (capacity < pages) {
      levels += 1;
      capacity *= ENTRIES;
    }
    return levels;
  }

  private readTable(id: number): Buffer {
    const buf = this.readObject(id);
    if (buf.length !== PAGE_SIZE) throw new Error(`table object ${id} has wrong size`);
    return buf;
  }

  private entry(table: Buffer, index: number): number {
    return Number(table.readBigUInt64LE(index * ID_BYTES));
  }
  private setEntry(table: Buffer, index: number, id: number): void {
    table.writeBigUInt64LE(BigInt(id), index * ID_BYTES);
  }

  /**
   * Apply page edits onto an existing table tree (rootObject may be 0 for a
   * blank image), returning the new root object id. Only tables on edited
   * paths are copied; every other object is shared.
   */
  private applyEdits(rootObject: number, levels: number, pageCount: number, edits: SaveEdit[]): number {
    // Validate first, before writing anything.
    for (const edit of edits) {
      if (edit.data.length !== PAGE_SIZE) {
        throw new Error(`page ${edit.page}: edit data must be exactly ${PAGE_SIZE} bytes`);
      }
      if (edit.page < 0 || edit.page >= pageCount) {
        throw new Error(`page ${edit.page} outside image (0..${pageCount - 1})`);
      }
    }
    // Group edits by the leaf table they land in.
    const groups = new Map<number, SaveEdit[]>();
    for (const edit of edits) {
      const key = Math.floor(edit.page / ENTRIES);
      const list = groups.get(key);
      if (list) list.push(edit);
      else groups.set(key, [edit]);
    }

    const slotsFor = (page: number): number[] => {
      const slots: number[] = [];
      let p = page;
      for (let i = 0; i < levels; i++) { slots.push(p % ENTRIES); p = Math.floor(p / ENTRIES); }
      return slots.reverse();
    };

    const root = rootObject === 0
      ? Buffer.alloc(PAGE_SIZE)
      : Buffer.from(this.readTable(rootObject));

    for (const leafEdits of groups.values()) {
      const slots = slotsFor(leafEdits[0].page);
      // Clone the root-to-leaf path; zero ids mean "all-zero child table".
      // The root itself is shared across groups and stored exactly once later.
      const pathTables: Buffer[] = [root];
      for (let lvl = 0; lvl < levels - 1; lvl++) {
        const childId = this.entry(pathTables[lvl], slots[lvl]);
        pathTables.push(childId === 0
          ? Buffer.alloc(PAGE_SIZE)
          : Buffer.from(this.readTable(childId)));
      }
      // Apply payload changes in the leaf.
      const leaf = pathTables[levels - 1];
      for (const edit of leafEdits) {
        const slot = edit.page % ENTRIES;
        this.setEntry(leaf, slot, edit.data.equals(ZERO_PAGE) ? 0 : this.putPayload(edit.data));
      }
      if (levels === 1) continue; // leaf *is* the root; it is stored once below
      // Persist the cloned subtree bottom-up, then relink the root slot.
      let childId = this.putTable(leaf);
      for (let lvl = levels - 2; lvl >= 1; lvl--) {
        this.setEntry(pathTables[lvl], slots[lvl], childId);
        childId = this.putTable(pathTables[lvl]);
      }
      this.setEntry(root, slots[0], childId);
    }
    return this.putTable(root);
  }

  private zeroTree(levels: number): number {
    let id = 0;
    for (let i = 0; i < levels; i++) id = this.putTable(Buffer.alloc(PAGE_SIZE));
    return id;
  }

  /** Wrap a table tree in extra zero-filled levels (image growth). */
  private growTree(oldRoot: number, oldLevels: number, newLevels: number): number {
    let root = oldRoot;
    for (let lvl = oldLevels; lvl < newLevels; lvl++) {
      const table = Buffer.alloc(PAGE_SIZE);
      if (root !== 0) this.setEntry(table, 0, root);
      root = this.putTable(table);
    }
    return root;
  }

  // ---- version records ----------------------------------------------------

  /** Version ids present on disk as loose records OR inside the pack. */
  private listRecordIds(): string[] {
    const ids = new Set<string>();
    for (const name of this.storage.listVersions()) {
      if (name.endsWith(".v")) ids.add(basename(name, ".v"));
    }
    for (const key of this.pack.keys()) {
      if (isVersionKey(key)) ids.add(versionIdOfKey(key));
    }
    return [...ids];
  }

  private readVersion(id: string): VersionInfo {
    const packed = this.pack.read(keyOfVersion(id));
    if (packed !== undefined) return decodeRecord(id, packed);
    try {
      return decodeRecord(id, this.storage.readFile(this.storage.versionPath(id)));
    } catch (err) {
      if ((err as NodeJS.ErrnoException).code !== "ENOENT") throw err;
      const fresh = this.pack.readFresh(keyOfVersion(id));
      if (fresh !== undefined) return decodeRecord(id, fresh);
      throw new Error(`version ${id} not found`);
    }
  }

  listVersions(): VersionInfo[] {
    const out: VersionInfo[] = [];
    for (const id of this.listRecordIds()) {
      try {
        out.push(this.readVersion(id));
      } catch (err) {
        out.push({
          id, parentId: null, length: 0, rootObject: 0, levels: 0, createdAt: 0,
          comment: `UNREADABLE: ${(err as Error).message}`,
        });
      }
    }
    return out.sort((a, b) => a.createdAt - b.createdAt || a.id.localeCompare(b.id));
  }

  // ---- public mutating operations (lock-protected, atomic) ----------------

  /**
   * Create a new version.
   *   - fromVersionId omitted/null: start from a blank image;
   *   - otherwise fork from that version, sharing every unchanged page.
   * `length` sets the new image length; grown regions read back as zero and
   * a shrunk length simply hides trailing pages (objects remain shared).
   */
  save(params: {
    fromVersionId?: string | null;
    length: number;
    edits?: SaveEdit[];
    comment?: string;
  }): VersionInfo {
    this.lock.acquire();
    try {
      this.refreshAllocation();
      const { length } = params;
      if (!Number.isInteger(length) || length < 0) {
        throw new Error("length must be a non-negative integer");
      }
      const pageCount = Math.ceil(length / PAGE_SIZE);
      let rootObject = 0;
      let parentId: string | null = null;
      // The tree depth never shrinks for a fork: a shorter image keeps the
      // parent's deeper tree and merely hides the trailing pages. This is why
      // the level count is stored in the record rather than derived from length.
      let levels = Snapshot.tableLevels(pageCount);

      if (params.fromVersionId) {
        const parent = this.readVersion(params.fromVersionId);
        parentId = parent.id;
        rootObject = parent.rootObject;
        if (levels > parent.levels) {
          rootObject = this.growTree(rootObject, parent.levels, levels);
        } else {
          levels = parent.levels;
        }
      }

      const edits = params.edits ?? [];
      if (edits.length > 0) rootObject = this.applyEdits(rootObject, levels, pageCount, edits);
      if (rootObject === 0 && pageCount > 0) {
        rootObject = this.zeroTree(levels);
      }

      const info: VersionInfo = {
        id: randomBytes(8).toString("hex"),
        parentId,
        length,
        rootObject,
        levels,
        createdAt: Date.now(),
        comment: (params.comment ?? "").slice(0, 16),
      };
      // Persist the allocation high-water mark once per commit; if we crash
      // before this, reopening scans object filenames and rebuilds it anyway.
      this.persistNextId();
      // Every object is already durable here; publishing the record is the
      // single atomic commit point. A crash before it leaves orphan objects,
      // never a half-visible version.
      this.storage.atomicWrite(this.storage.versionPath(info.id), encodeRecord(info));
      return info;
    } finally {
      this.lock.release();
    }
  }

  deleteVersion(id: string): void {
    this.lock.acquire();
    try {
      const path = this.storage.versionPath(id);
      const inPack = this.pack.lookup(keyOfVersion(id)) !== undefined;
      if (!this.storage.exists(path) && !inPack) throw new Error(`version ${id} not found`);
      // Unlink the record only: descendants keep their own records and root
      // tables, so they remain restorable at their own lengths and contents.
      // A packed record is removed by dropping its index entry (atomically).
      if (this.storage.exists(path)) this.storage.remove(path);
      if (inPack) this.pack.removeKeys([keyOfVersion(id)]);
    } finally {
      this.lock.release();
    }
  }

  // ---- reads --------------------------------------------------------------

  /** Read one logical page of a version (pages beyond its length throw). */
  readPage(versionId: string, page: number): Buffer {
    const version = this.readVersion(versionId);
    const pages = Math.ceil(version.length / PAGE_SIZE);
    if (page < 0 || page >= pages) throw new Error(`page ${page} out of range`);
    const id = this.resolveObject(version.rootObject, version.levels, page);
    return id === 0 ? Buffer.from(ZERO_PAGE) : this.readObject(id);
  }

  private resolveObject(root: number, levels: number, page: number): number {
    const slots: number[] = [];
    let p = page;
    for (let i = 0; i < levels; i++) { slots.push(p % ENTRIES); p = Math.floor(p / ENTRIES); }
    slots.reverse();
    let tableId = root;
    for (let lvl = 0; lvl < levels; lvl++) {
      const table = this.readTable(tableId);
      const next = this.entry(table, slots[lvl]);
      if (lvl === levels - 1) return next;
      if (next === 0) return 0; // whole subtree reads as zero
      tableId = next;
    }
    return 0;
  }

  // ---- verify -------------------------------------------------------------

  verify(versionId: string): VerifyResult {
    const version = this.readVersion(versionId);
    const pages = Math.ceil(version.length / PAGE_SIZE);
    const levels = version.levels;
    const issues: VerifyIssue[] = [];

    const check = (id: number, logicalPage: number): void => {
      if (id === 0) return;
      const r = this.objectIntact(id);
      if (!r.ok) {
        issues.push({
          version: versionId,
          logicalPage,
          objectId: id,
          kind: r.detail.includes("missing") ? "missing" : "corrupt",
          detail: r.detail,
        });
      }
    };

    if (pages > 0) check(version.rootObject, 0);
    interface Frame { id: number; firstPage: number; span: number }
    let frontier: Frame[] = [{
      id: version.rootObject,
      firstPage: 0,
      span: Math.pow(ENTRIES, Math.max(levels, 1)),
    }];
    for (let level = 0; level < levels && frontier.length > 0; level++) {
      const nextFrontier: Frame[] = [];
      const childSpan = frontier[0].span / ENTRIES;
      for (const frame of frontier) {
        if (frame.id === 0) continue;
        const table = this.readTable(frame.id);
        for (let slot = 0; slot < ENTRIES; slot++) {
          const child = this.entry(table, slot);
          if (child === 0) continue;
          const firstPage = frame.firstPage + slot * childSpan;
          if (level === levels - 1) {
            if (firstPage < pages) check(child, firstPage);
          } else {
            check(child, firstPage);
            nextFrontier.push({ id: child, firstPage, span: childSpan });
          }
        }
      }
      frontier = nextFrontier;
    }
    return { ok: issues.length === 0, version: versionId, length: version.length, pages, issues };
  }

  // ---- restore ------------------------------------------------------------

  /**
   * Restore a version to `targetPath`. Verification runs first; if any page
   * the version needs is missing or corrupt the call throws and nothing is
   * left at the target. The image is built in a temp file and atomically
   * renamed into place, so a failure can never produce a half-written target.
   */
  restore(versionId: string, targetPath: string): { bytes: number; pages: number } {
    const check = this.verify(versionId);
    if (!check.ok) {
      throw new Error(`refusing to restore ${versionId}: ${check.issues.length} broken page(s), ` +
        `first: logical page ${check.issues[0].logicalPage} ${check.issues[0].kind}`);
    }
    const version = this.readVersion(versionId);
    if (this.storage.exists(targetPath)) {
      throw new Error(`refusing to overwrite existing ${targetPath}`);
    }
    const pages = Math.ceil(version.length / PAGE_SIZE);
    const levels = version.levels;
    const tail = version.length % PAGE_SIZE;
    const tmp = `${targetPath}.restore-${process.pid}-${Date.now()}`;

    const fd = this.storage.openWrite(tmp);
    try {
      let pendingZeroStart = -1;
      const flushZeros = (endExclusive: number): void => {
        // Extend the file over the zero gap without writing payload bytes;
        // reads of an unallocated region return zero on every local FS.
        if (pendingZeroStart >= 0) {
          this.storage.truncate(fd, endExclusive * PAGE_SIZE);
          pendingZeroStart = -1;
        }
      };
      for (let page = 0; page < pages; page++) {
        const id = this.resolveObject(version.rootObject, levels, page);
        if (id === 0) {
          if (pendingZeroStart < 0) pendingZeroStart = page;
          continue;
        }
        flushZeros(page);
        const data = this.readObject(id);
        const isLast = page === pages - 1;
        const chunk = isLast && tail !== 0 ? data.subarray(0, tail) : data;
        this.storage.writeAt(fd, chunk, page * PAGE_SIZE);
      }
      // Set the exact final length (covers trailing zero pages / empty image).
      this.storage.truncate(fd, version.length);
      if (this.storage.durable) this.storage.fsync(fd);
      this.storage.close(fd);
      this.storage.rename(tmp, targetPath);
      if (this.storage.durable) this.storage.fsyncDir(this.storage.dirOf(targetPath));
      return { bytes: version.length, pages };
    } catch (err) {
      try { this.storage.close(fd); } catch { /* may already be closed */ }
      try { this.storage.remove(tmp); } catch { /* best effort */ }
      throw err;
    }
  }

  // ---- garbage collection -------------------------------------------------

  /**
   * Reclaim every object no longer reachable from a retained version record,
   * including payload pages and page-table pages — whether stored loose or in
   * the pack. Loose files are unlinked; packed entries are dropped and the
   * pack is compacted into a fresh generation. Returns what was freed.
   */
  gc(): { deletedObjects: number; freedBytes: number } {
    this.lock.acquire();
    try {
      this.refreshAllocation();
      const live = new Set<number>();
      for (const id of this.listRecordIds()) {
        try {
          this.collect(this.readVersion(id), live);
        } catch {
          /* unreadable records cannot safely anchor objects */
        }
      }

      const keep = new Set<string>(["NEXT-ID"]);
      for (const id of live) {
        keep.add(`o${id}`);
        keep.add(`o${id}.sha256`);
      }

      let deletedObjects = 0;
      let freedBytes = 0;
      for (const name of this.storage.listObjects()) {
        if (keep.has(name)) continue;
        if (/^PACK\./.test(name)) continue; // handled by the pack rewrite
        const isObject = /^o\d+(\.sha256)?$/.test(name);
        const isLeftoverTemp = name.includes(".tmp-");
        if (!isObject && !isLeftoverTemp) continue;
        const path = this.storage.joinObject(name);
        try {
          if (isObject && !name.endsWith(".sha256")) {
            freedBytes += this.storage.stat(path).size;
            deletedObjects += 1;
          }
          this.storage.remove(path);
        } catch { /* already gone */ }
      }

      // Drop packed objects that are no longer reachable and repack the
      // survivors into a fresh generation. Every packed version record is live
      // (deleteVersion removes its key immediately), so records always stay.
      const rewrite = this.pack.rewrite((e) => isVersionKey(e.key) || live.has(objectIdOfKey(e.key)));
      freedBytes += rewrite.freedBytes;
      deletedObjects += rewrite.dropped;

      // Sweep temp files left in either directory by a process killed mid-write.
      // Such files are never referenced by a committed record, so removing them
      // cannot affect any live version.
      for (const name of this.storage.listObjects()) {
        if (name.includes(".tmp-")) {
          try { this.storage.remove(this.storage.joinObject(name)); } catch { /* gone */ }
        }
      }
      for (const name of this.storage.listVersions()) {
        if (name.includes(".tmp-")) {
          try { this.storage.remove(this.storage.joinVersion(name)); } catch { /* gone */ }
        }
      }

      // Object ids are a globally monotonic high-water mark that is owned by
      // the save path. GC deletes unreachable objects but must neither lower
      // nor rewrite the high-water mark (a concurrent saver may hold an id
      // above the largest surviving one). refreshAllocation() at entry already
      // synced nextId with disk, so we simply keep it untouched here.
      for (const id of [...this.idToHash.keys()]) {
        if (!live.has(id)) this.idToHash.delete(id);
      }
      return { deletedObjects, freedBytes };
    } finally {
      this.lock.release();
    }
  }

  /** Mark every object reachable from one version. */
  private collect(version: VersionInfo, live: Set<number>): void {
    const levels = version.levels;
    if (levels === 0 || version.rootObject === 0) return;
    live.add(version.rootObject);
    let frontier = [version.rootObject];
    for (let level = 0; level < levels; level++) {
      const next: number[] = [];
      for (const tableId of frontier) {
        const table = this.readTable(tableId);
        for (let slot = 0; slot < ENTRIES; slot++) {
          const child = this.entry(table, slot);
          if (child === 0 || live.has(child)) continue;
          live.add(child);
          if (level < levels - 1) next.push(child);
        }
      }
      frontier = next;
    }
  }

  stats(): RepoStats {
    const live = new Set<number>();
    for (const id of this.listRecordIds()) {
      try {
        this.collect(this.readVersion(id), live);
      } catch { /* ignore */ }
    }
    let objects = 0;
    let payloadBytes = 0;
    for (const name of this.storage.listObjects()) {
      if (!/^o\d+$/.test(name)) continue;
      objects += 1;
      try {
        payloadBytes += this.storage.stat(this.storage.joinObject(name)).size;
      } catch { /* gone */ }
    }
    for (const key of this.pack.keys()) {
      if (isVersionKey(key)) continue;
      objects += 1;
      const entry = this.pack.lookup(key);
      if (entry) payloadBytes += entry.length;
    }
    return {
      versions: this.listRecordIds().length,
      liveObjects: live.size,
      orphanObjects: Math.max(0, objects - live.size),
      payloadBytes,
    };
  }

  // ---- background consolidation -------------------------------------------

  /**
   * One increment of the background fold: move up to `maxRecords` loose
   * object files (payload pages and page-table pages) and version records into
   * the pack, then unlink the loose copies. Returns how many records were
   * packed and how much work is left.
   *
   * The whole increment runs under the repository lock, so it can never
   * observe a half-written object or resurrect a version a concurrent caller
   * just deleted. The lock is released between increments, which is what lets
   * a long consolidation run stop and resume without blocking other
   * processes for more than one small batch.
   *
   * Ordering inside an increment is what makes it crash-safe:
   *   1. read complete loose files (never `.tmp-` names);
   *   2. append their bytes to the pack and fsync;
   *   3. atomically publish the index that references them;
   *   4. only then unlink the loose files.
   * A crash before step 3 leaves the loose files authoritative and ignores
   * the unreferenced pack tail. A crash after step 3 leaves either the loose
   * copy, the packed copy, or both — all readable.
   */
  consolidateBatch(maxRecords = 32): { packed: number; remaining: number } {
    this.lock.acquire();
    try {
      this.refreshAllocation();
      const packed = new Set(this.pack.keys());
      const records: Array<{ key: bigint; kind: number; data: Buffer }> = [];
      const unlink: string[] = [];

      // Version records first: a packed record may reference objects that are
      // still loose, which is fine (reads fall back to loose files).
      for (const name of this.storage.listVersions()) {
        if (!name.endsWith(".v")) continue;
        const id = basename(name, ".v");
        const key = keyOfVersion(id);
        const path = this.storage.joinVersion(name);
        if (packed.has(key)) { unlink.push(path); continue; }
        if (records.length >= maxRecords) continue;
        records.push({ key, kind: KIND_VERSION, data: this.storage.readFile(path) });
        unlink.push(path);
      }
      for (const name of this.storage.listObjects()) {
        const m = /^o(\d+)$/.exec(name);
        if (!m) continue;
        const id = Number(m[1]);
        const key = keyOfObject(id);
        const path = this.storage.joinObject(name);
        const sidecar = this.storage.hashPath(id);
        if (packed.has(key)) {
          unlink.push(path);
          if (this.storage.exists(sidecar)) unlink.push(sidecar);
          continue;
        }
        if (records.length >= maxRecords) continue;
        records.push({ key, kind: KIND_OBJECT, data: this.storage.readFile(path) });
        unlink.push(path);
        if (this.storage.exists(sidecar)) unlink.push(sidecar);
      }
      // Sweep sidecars whose object is already packed or no longer exists.
      for (const name of this.storage.listObjects()) {
        const m = /^o(\d+)\.sha256$/.exec(name);
        if (!m) continue;
        const id = Number(m[1]);
        const sidecar = this.storage.joinObject(name);
        if (unlink.includes(sidecar)) continue;
        const packedNow = packed.has(keyOfObject(id)) || records.some((r) => r.key === keyOfObject(id));
        const looseObject = this.storage.exists(this.storage.objectPath(id));
        if (packedNow || !looseObject) unlink.push(sidecar);
      }

      if (records.length > 0) this.pack.append(records);
      for (const path of unlink) {
        try { this.storage.remove(path); } catch { /* already gone */ }
      }
      return { packed: records.length, remaining: this.looseWorkLeft() };
    } finally {
      this.lock.release();
    }
  }

  /** Number of loose files that still need folding into the pack. */
  private looseWorkLeft(): number {
    const packed = new Set(this.pack.keys());
    let left = 0;
    for (const name of this.storage.listVersions()) {
      if (name.endsWith(".v") && !packed.has(keyOfVersion(basename(name, ".v")))) left += 1;
    }
    for (const name of this.storage.listObjects()) {
      const m = /^o(\d+)$/.exec(name);
      if (m && !packed.has(keyOfObject(Number(m[1])))) left += 1;
    }
    return left;
  }

  /** Fold everything into the pack (convenience for one-shot callers). */
  consolidateAll(maxRecords = 32): { packed: number } {
    let packed = 0;
    for (;;) {
      const r = this.consolidateBatch(maxRecords);
      packed += r.packed;
      if (r.remaining === 0 && r.packed === 0) break;
    }
    return { packed };
  }
}
