// dr.ts — incremental disaster recovery for the disk-snap repository.
//
// The DR story has exactly two durable ingredients:
//
//   1. A FIXED base copy ("底份"):  dr-base/base.img (raw image bytes) plus
//      dr-base/base.meta.json (the exact base version identity and hash).
//      It is frozen once and never rewritten.
//   2. An APPEND-ONLY change journal: dr-log/log.bin, a stream of self
//      delimited, CRC-protected frames. Every successful save/delete appends
//      exactly one frame and returns a recoverable Position { seq, offset }.
//
// Replaying the fixed base plus a prefix of the journal into an EMPTY
// disk-snap repository reconstructs, at every confirmed position, the original
// version numbers (16-hex ids), parent/child edges and image bytes.
//
// Wire format (all integers little-endian):
//
//   frame := header(22) + payload(payloadLen)
//   header:
//     magic      4 bytes  "DSDR"
//     format     1 byte    = 1
//     type       1 byte    1 = save, 2 = delete
//     seq        8 bytes  uint64, 1-based, contiguous in append order
//     payloadLen  4 bytes  uint32
//     crc32       4 bytes  CRC-32 of header[0..18) concatenated with payload
//
// SAVE payload:
//   versionId      8 raw bytes (the repository's randomBytes(8) id)
//   parentId      8 raw bytes (all zero = no parent)
//   length         8 bytes uint64 (image length in bytes)
//   levels         1 byte  (radix-tree depth stored by the version record)
//   createdAt      8 bytes uint64 (epoch milliseconds)
//   commentLen     2 bytes uint16 + comment UTF-8 bytes
//   editCount      2 bytes uint16
//   edits[]        each: page index uint32 + exactly 4096 payload bytes
//
// DELETE payload: versionId 8 raw bytes.
//
// A receiver feeds arbitrary byte segments into FrameParser: a frame is only
// emitted (and therefore only published) once its full length and CRC validate.
// A half-received frame stays in the parser buffer and the durable checkpoint
// remains at the previous complete position. Re-delivery from an earlier
// position is idempotent because every version is published under its fixed
// 16-hex id (the version record path is versions/<id>.v).
import {
  existsSync,
  mkdirSync,
  openSync,
  readFileSync,
  readSync,
  closeSync,
  writeSync,
  fsyncSync,
  truncateSync,
  statSync,
  renameSync,
} from "node:fs";
import { join, dirname } from "node:path";
import { createHash } from "node:crypto";
import { Snapshot, PAGE_SIZE, type SaveEdit } from "./repo.ts";
import { RepoLock } from "./lock.ts";

export const DR_MAGIC = Buffer.from("DSDR");
export const DR_FORMAT = 1;
export const DR_TYPE_SAVE = 1;
export const DR_TYPE_DELETE = 2;
export const DR_HEADER_LEN = 22;
export const ID_RAW_BYTES = 8;
export const MAX_PAYLOAD = 64 * 1024 * 1024;

/** A recoverable position in the append log. `offset` is the byte offset of
 *  the first byte AFTER this frame (i.e. the durable log prefix length). */
export interface Position {
  seq: number;
  offset: number;
}

export interface DrSaveRecord {
  kind: "save";
  seq: number;
  offset: number;
  /** Original disk-snap version id (16 lowercase hex chars). */
  id: string;
  parentId: string | null;
  length: number;
  levels: number;
  createdAt: number;
  comment: string;
  edits: SaveEdit[];
}

export interface DrDeleteRecord {
  kind: "delete";
  seq: number;
  offset: number;
  id: string;
}

export type DrRecord = DrSaveRecord | DrDeleteRecord;

/** Record content supplied by a producer (seq/offset are assigned by the log). */
export type DrSaveInput = Omit<DrSaveRecord, "kind" | "seq" | "offset">;

// ---------------------------------------------------------------------------
// CRC-32 (IEEE 802.3), dependency free.
// ---------------------------------------------------------------------------
const CRC_TABLE: Uint32Array = (() => {
  const table = new Uint32Array(256);
  for (let n = 0; n < 256; n++) {
    let c = n;
    for (let k = 0; k < 8; k++) c = c & 1 ? 0xedb88320 ^ (c >>> 1) : c >>> 1;
    table[n] = c >>> 0;
  }
  return table;
})();

export function crc32(buf: Buffer): number {
  let c = 0xffffffff;
  for (let i = 0; i < buf.length; i++) {
    c = CRC_TABLE[(c ^ buf[i]) & 0xff] ^ (c >>> 8);
  }
  return (c ^ 0xffffffff) >>> 0;
}

// ---------------------------------------------------------------------------
// Compact binary payload codec.
// ---------------------------------------------------------------------------
class Writer {
  private chunks: Buffer[] = [];
  private len = 0;
  u8(v: number): this {
    const b = Buffer.alloc(1);
    b.writeUInt8(v & 0xff, 0);
    this.push(b);
    return this;
  }
  u16(v: number): this {
    const b = Buffer.alloc(2);
    b.writeUInt16LE(v & 0xffff, 0);
    this.push(b);
    return this;
  }
  u32(v: number): this {
    const b = Buffer.alloc(4);
    b.writeUInt32LE(v >>> 0, 0);
    this.push(b);
    return this;
  }
  u64(v: number | bigint): this {
    const b = Buffer.alloc(8);
    b.writeBigUInt64LE(typeof v === "bigint" ? v : BigInt(Math.trunc(v)));
    this.push(b);
    return this;
  }
  raw(b: Buffer): this {
    this.push(b);
    return this;
  }
  private push(b: Buffer): void {
    this.chunks.push(b);
    this.len += b.length;
  }
  buffer(): Buffer {
    return Buffer.concat(this.chunks, this.len);
  }
}

class Reader {
  private pos = 0;
  private readonly buf: Buffer;
  constructor(buf: Buffer) {
    this.buf = buf;
  }
  remaining(): number {
    return this.buf.length - this.pos;
  }
  u8(): number {
    const v = this.buf.readUInt8(this.pos);
    this.pos += 1;
    return v;
  }
  u16(): number {
    const v = this.buf.readUInt16LE(this.pos);
    this.pos += 2;
    return v;
  }
  u32(): number {
    const v = this.buf.readUInt32LE(this.pos);
    this.pos += 4;
    return v;
  }
  u64(): number {
    const v = Number(this.buf.readBigUInt64LE(this.pos));
    this.pos += 8;
    return v;
  }
  raw(n: number): Buffer {
    const out = Buffer.from(this.buf.subarray(this.pos, this.pos + n));
    this.pos += n;
    return out;
  }
}

export function idToRaw(id: string): Buffer {
  if (!/^[0-9a-f]{16}$/.test(id)) {
    throw new Error(`invalid version id ${JSON.stringify(id)}: expected 16 hex chars`);
  }
  return Buffer.from(id, "hex");
}

export function rawToId(raw: Buffer): string | null {
  if (raw.length !== ID_RAW_BYTES || raw.equals(Buffer.alloc(ID_RAW_BYTES))) return null;
  return raw.toString("hex");
}

export function encodeSavePayload(input: DrSaveInput): Buffer {
  if (input.edits.length > 0xffff) throw new Error("too many edits in one DR record");
  for (const e of input.edits) {
    if (e.data.length !== PAGE_SIZE) {
      throw new Error(`edit page ${e.page}: payload must be exactly ${PAGE_SIZE} bytes`);
    }
  }
  const comment = Buffer.from(input.comment ?? "", "utf8");
  if (comment.length > 0xffff) throw new Error("comment too long");
  const w = new Writer();
  w.raw(idToRaw(input.id));
  w.raw(input.parentId ? idToRaw(input.parentId) : Buffer.alloc(ID_RAW_BYTES));
  w.u64(input.length);
  w.u8(input.levels & 0xff);
  w.u64(input.createdAt);
  w.u16(comment.length);
  w.raw(comment);
  w.u16(input.edits.length);
  for (const e of input.edits) {
    w.u32(e.page >>> 0);
    w.raw(e.data);
  }
  return w.buffer();
}

export function encodeDeletePayload(id: string): Buffer {
  return new Writer().raw(idToRaw(id)).buffer();
}

function decodeSavePayload(seq: number, offset: number, payload: Buffer): DrSaveRecord {
  const r = new Reader(payload);
  const id = rawToId(r.raw(ID_RAW_BYTES));
  if (!id) throw new Error(`save frame seq ${seq}: missing version id`);
  const parentId = rawToId(r.raw(ID_RAW_BYTES));
  const length = r.u64();
  const levels = r.u8();
  const createdAt = r.u64();
  const commentLen = r.u16();
  const comment = r.raw(commentLen).toString("utf8");
  const editCount = r.u16();
  const edits: SaveEdit[] = [];
  for (let i = 0; i < editCount; i++) {
    const page = r.u32();
    const data = r.raw(PAGE_SIZE);
    edits.push({ page, data });
  }
  if (r.remaining() !== 0) throw new Error(`save frame seq ${seq}: ${r.remaining()} trailing payload bytes`);
  return { kind: "save", seq, offset, id, parentId, length, levels, createdAt, comment, edits };
}

function decodeDeletePayload(seq: number, offset: number, payload: Buffer): DrDeleteRecord {
  if (payload.length !== ID_RAW_BYTES) {
    throw new Error(`delete frame seq ${seq}: bad payload length ${payload.length}`);
  }
  const id = rawToId(payload);
  if (!id) throw new Error(`delete frame seq ${seq}: missing version id`);
  return { kind: "delete", seq, offset, id };
}

/** Encode one complete framed record (seq is assigned by the journal). */
export function encodeFrame(seq: number, type: number, payload: Buffer): Buffer {
  const header = Buffer.alloc(DR_HEADER_LEN);
  DR_MAGIC.copy(header, 0);
  header.writeUInt8(DR_FORMAT, 4);
  header.writeUInt8(type, 5);
  header.writeBigUInt64LE(BigInt(seq), 6);
  header.writeUInt32LE(payload.length >>> 0, 14);
  const crc = crc32(Buffer.concat([header.subarray(0, 18), payload]));
  header.writeUInt32LE(crc, 18);
  return Buffer.concat([header, payload]);
}

// ---------------------------------------------------------------------------
// Frame reading / streaming parser.
// ---------------------------------------------------------------------------
export interface RawFrame {
  seq: number;
  type: number;
  /** Absolute start offset within the journal buffer/file. */
  start: number;
  /** Absolute end offset (exclusive). */
  end: number;
  payload: Buffer;
}

export type FrameRead =
  | { status: "partial"; have: number; need: number; seq: number | null }
  | { status: "bad"; reason: string }
  | { status: "ok"; record: DrRecord; frame: RawFrame };

/**
 * Read the frame at `off` in a contiguous buffer. Returns "partial" when the
 * header or declared payload has not fully arrived yet (the half-change state),
 * "bad" on framing/CRC failure, or "ok" with the decoded record.
 */
export function readFrameAt(buf: Buffer, off: number): FrameRead {
  if (buf.length - off < DR_HEADER_LEN) {
    return { status: "partial", have: Math.max(0, buf.length - off), need: DR_HEADER_LEN, seq: null };
  }
  if (!buf.subarray(off, off + 4).equals(DR_MAGIC)) {
    return { status: "bad", reason: `bad magic at offset ${off}` };
  }
  const format = buf.readUInt8(off + 4);
  if (format !== DR_FORMAT) return { status: "bad", reason: `unsupported DR format ${format}` };
  const type = buf.readUInt8(off + 5);
  if (type !== DR_TYPE_SAVE && type !== DR_TYPE_DELETE) {
    return { status: "bad", reason: `unknown frame type ${type}` };
  }
  const seq = Number(buf.readBigUInt64LE(off + 6));
  const payloadLen = buf.readUInt32LE(off + 14);
  if (payloadLen > MAX_PAYLOAD) {
    return { status: "bad", reason: `frame seq ${seq}: implausible payload length ${payloadLen}` };
  }
  const total = DR_HEADER_LEN + payloadLen;
  if (buf.length - off < total) {
    return { status: "partial", have: buf.length - off, need: total, seq };
  }
  const storedCrc = buf.readUInt32LE(off + 18);
  const payload = buf.subarray(off + DR_HEADER_LEN, off + total);
  const calcCrc = crc32(Buffer.concat([buf.subarray(off, off + 18), payload]));
  if (calcCrc !== storedCrc) {
    return { status: "bad", reason: `frame seq ${seq}: CRC mismatch` };
  }
  const end = off + total;
  let record: DrRecord;
  try {
    record = type === DR_TYPE_SAVE
      ? decodeSavePayload(seq, end, Buffer.from(payload))
      : decodeDeletePayload(seq, end, Buffer.from(payload));
  } catch (err) {
    return { status: "bad", reason: (err as Error).message };
  }
  return {
    status: "ok",
    record,
    frame: { seq, type, start: off, end, payload: Buffer.from(payload) },
  };
}

/** Walk a complete journal buffer; throws on a truncated or corrupt frame. */
export function parseJournalBuffer(buf: Buffer): RawFrame[] {
  const frames: RawFrame[] = [];
  let off = 0;
  while (off < buf.length) {
    const r = readFrameAt(buf, off);
    if (r.status !== "ok") {
      throw new Error(`journal parse failure at offset ${off}: ${r.status === "bad" ? r.reason : "truncated frame"}`);
    }
    frames.push(r.frame);
    off = r.frame.end;
  }
  return frames;
}

export type FrameParserRead =
  | { status: "need-more"; seq: number | null; have: number; need: number }
  | { status: "bad"; reason: string }
  | { status: "ok"; record: DrRecord; frame: RawFrame };

/**
 * Incremental frame parser for segmented receivers. Feed arbitrary byte
 * segments (even one byte at a time) with feed(); call next() repeatedly.
 * A frame is returned "ok" only once its declared length is complete and its
 * CRC validates — the sole point at which the change may be published.
 */
export class FrameParser {
  private buf: Buffer = Buffer.alloc(0);
  /** Total absolute bytes consumed (== end offset of the last consumed frame
   *  in the underlying journal file). Initialized to the segment source's
   *  start offset so resumed runs still record file-absolute positions. */
  streamOffset: number;

  constructor(baseOffset = 0) {
    this.streamOffset = baseOffset;
  }

  feed(chunk: Buffer): void {
    if (chunk.length === 0) return;
    this.buf = this.buf.length === 0 ? Buffer.from(chunk) : Buffer.concat([this.buf, chunk]);
  }

  get bufferedBytes(): number {
    return this.buf.length;
  }

  next(): FrameParserRead {
    const r = readFrameAt(this.buf, 0);
    if (r.status === "partial") {
      return { status: "need-more", seq: r.seq, have: r.have, need: r.need };
    }
    if (r.status === "bad") return r;
    const len = r.frame.end - r.frame.start; // start is 0 inside this buffer
    this.buf = this.buf.subarray(len);
    const start = this.streamOffset;
    this.streamOffset += len;
    // Re-base the record/frame offsets to the absolute journal position.
    r.frame.start = start;
    r.frame.end = this.streamOffset;
    r.record.offset = this.streamOffset;
    return r;
  }
}

/** Absolute file offset where the first frame with seq >= `seq` starts. */
export function findFrameStartOffset(logPath: string, seq: number): number {
  if (!existsSync(logPath)) return 0;
  const buf = readFileSync(logPath);
  for (const f of parseJournalBuffer(buf)) {
    if (f.seq >= seq) return f.start;
  }
  return buf.length;
}

// ---------------------------------------------------------------------------
// Journal: the append-only change log with cross-process serialization.
// ---------------------------------------------------------------------------
export class DrJournal {
  readonly dir: string;
  readonly logPath: string;
  readonly durable: boolean;
  private readonly lock: RepoLock;

  constructor(dir: string, opts: { durable?: boolean } = {}) {
    this.dir = dir;
    this.logPath = join(dir, "log.bin");
    this.durable = opts.durable ?? true;
    mkdirSync(dir, { recursive: true });
    this.lock = new RepoLock(join(dir, "lock"));
  }

  /** All complete frames on disk, in append (== seq) order. */
  frames(): RawFrame[] {
    if (!existsSync(this.logPath)) return [];
    return parseJournalBuffer(readFileSync(this.logPath));
  }

  /** All decoded records on disk. */
  records(): DrRecord[] {
    return readRecordsFromPath(this.logPath);
  }

  size(): number {
    return existsSync(this.logPath) ? statSync(this.logPath).size : 0;
  }

  /** Start offset of the first frame whose seq is >= `seq` (resend point). */
  findStartOffset(seq: number): number {
    for (const f of this.frames()) {
      if (f.seq >= seq) return f.start;
    }
    return this.size();
  }

  /** Append a save record; returns the recoverable position. */
  appendSave(input: DrSaveInput): Position {
    return this.append(DR_TYPE_SAVE, encodeSavePayload(input));
  }

  appendDelete(id: string): Position {
    return this.append(DR_TYPE_DELETE, encodeDeletePayload(id));
  }

  private append(type: number, payload: Buffer): Position {
    this.lock.acquire();
    try {
      this.recoverTailLocked();
      const existing = this.frames();
      const seq = existing.length === 0 ? 1 : existing[existing.length - 1].seq + 1;
      const frame = encodeFrame(seq, type, payload);
      this.writeAll(frame);
      return { seq, offset: statSync(this.logPath).size };
    } finally {
      this.lock.release();
    }
  }

  /** Truncate a trailing partial/corrupt frame left by a producer killed
   *  mid-append. Only the torn tail is removed; committed frames are untouched.
   *  Called while holding the journal lock. */
  private recoverTailLocked(): void {
    if (!existsSync(this.logPath)) return;
    const buf = readFileSync(this.logPath);
    let good = 0;
    let off = 0;
    while (off < buf.length) {
      const r = readFrameAt(buf, off);
      if (r.status !== "ok") break;
      good = r.frame.end;
      off = r.frame.end;
    }
    if (good < buf.length) {
      truncateSync(this.logPath, good);
      if (this.durable) {
        const fd = openSync(this.logPath, "r+");
        try { fsyncSync(fd); } finally { closeSync(fd); }
        this.fsyncDir();
      }
    }
  }

  private writeAll(frame: Buffer): void {
    const fd = openSync(this.logPath, "a");
    try {
      let off = 0;
      while (off < frame.length) {
        const n = writeSync(fd, frame, off, frame.length - off);
        if (n <= 0) throw new Error("short write to DR journal");
        off += n;
      }
      if (this.durable) fsyncSync(fd);
    } finally {
      closeSync(fd);
    }
    if (this.durable) this.fsyncDir();
  }

  private fsyncDir(): void {
    const fd = openSync(this.dir, "r");
    try { fsyncSync(fd); } finally { closeSync(fd); }
  }
}

export function readRecordsFromPath(logPath: string): DrRecord[] {
  if (!existsSync(logPath)) return [];
  const frames = parseJournalBuffer(readFileSync(logPath));
  return frames.map((f) => (
    f.type === DR_TYPE_SAVE
      ? decodeSavePayload(f.seq, f.end, f.payload)
      : decodeDeletePayload(f.seq, f.end, f.payload)
  ));
}

// ---------------------------------------------------------------------------
// Fixed base copy ("底份").
// ---------------------------------------------------------------------------
export const BASE_IMAGE_NAME = "base.img";
export const BASE_META_NAME = "base.meta.json";

export interface BaseManifest {
  format: "disk-snap-dr-base";
  manifestVersion: 1;
  /** Exact version id of the frozen base version in the source repository. */
  versionId: string;
  length: number;
  pageSize: number;
  pages: number;
  levels: number;
  createdAt: number;
  comment: string;
  sha256: string;
}

export class DrBase {
  readonly dir: string;
  readonly imagePath: string;
  readonly metaPath: string;

  constructor(dir: string) {
    this.dir = dir;
    this.imagePath = join(dir, BASE_IMAGE_NAME);
    this.metaPath = join(dir, BASE_META_NAME);
  }

  /** Freeze the given source version as the one fixed base copy: raw image
   *  plus a self-describing manifest carrying the original version identity. */
  static freezeFromVersion(repo: Snapshot, versionId: string, baseDir: string): BaseManifest {
    const base = new DrBase(baseDir);
    mkdirSync(baseDir, { recursive: true });
    const version = repo.getVersion(versionId);
    const pages = Math.ceil(version.length / PAGE_SIZE);
    const image = Buffer.alloc(version.length);
    for (let p = 0; p < pages; p++) {
      const page = repo.readPage(versionId, p);
      const start = p * PAGE_SIZE;
      const copyLen = Math.min(PAGE_SIZE, version.length - start);
      page.copy(image, start, 0, copyLen);
    }
    const manifest: BaseManifest = {
      format: "disk-snap-dr-base",
      manifestVersion: 1,
      versionId: version.id,
      length: version.length,
      pageSize: PAGE_SIZE,
      pages,
      levels: version.levels,
      createdAt: version.createdAt,
      comment: version.comment,
      sha256: createHash("sha256").update(image).digest("hex"),
    };
    atomicWriteBuffer(base.imagePath, image);
    atomicWriteBuffer(base.metaPath, Buffer.from(JSON.stringify(manifest, null, 2) + "\n", "utf8"));
    return manifest;
  }

  static load(baseDir: string): { manifest: BaseManifest; image: Buffer } {
    const base = new DrBase(baseDir);
    if (!existsSync(base.metaPath)) throw new Error(`base manifest missing: ${base.metaPath}`);
    const manifest = JSON.parse(readFileSync(base.metaPath, "utf8")) as BaseManifest;
    if (manifest.format !== "disk-snap-dr-base" || manifest.manifestVersion !== 1) {
      throw new Error(`unsupported base manifest in ${baseDir}`);
    }
    const image = readFileSync(base.imagePath);
    if (image.length !== manifest.length) {
      throw new Error(`base image length ${image.length} != manifest ${manifest.length}`);
    }
    const hash = createHash("sha256").update(image).digest("hex");
    if (hash !== manifest.sha256) throw new Error(`base image SHA-256 mismatch in ${baseDir}`);
    return { manifest, image };
  }

  /** Materialize the fixed base into a snapshot repository using the ORIGINAL
   *  base version id, so the first journal fork's parentId resolves. */
  static materialize(repo: Snapshot, baseDir: string): DrSaveRecord {
    const { manifest, image } = DrBase.load(baseDir);
    const edits: SaveEdit[] = [];
    for (let p = 0; p < manifest.pages; p++) {
      const start = p * PAGE_SIZE;
      // The last page may be short for a non-page-multiple image; pad with
      // zeros because SaveEdit payloads are fixed 4 KiB (restore truncates).
      const data = Buffer.alloc(PAGE_SIZE);
      const copyLen = Math.min(PAGE_SIZE, image.length - start);
      image.copy(data, 0, start, start + copyLen);
      edits.push({ page: p, data });
    }
    const info = repo.save({
      fixedId: manifest.versionId,
      createdAt: manifest.createdAt,
      length: manifest.length,
      edits,
      comment: manifest.comment,
    });
    return {
      kind: "save", seq: 0, offset: 0,
      id: info.id, parentId: info.parentId, length: info.length,
      levels: info.levels, createdAt: info.createdAt, comment: info.comment, edits,
    };
  }
}

// ---------------------------------------------------------------------------
// Applying records and replaying into an empty repository.
// ---------------------------------------------------------------------------

/** Apply one journal record to a snapshot repository. Save records reuse the
 *  original version id/timestamp; delete records are idempotent so re-delivery
 *  from an earlier confirmed position can never duplicate a version. */
export function applyRecord(repo: Snapshot, rec: DrRecord): void {
  if (rec.kind === "save") {
    repo.save({
      fixedId: rec.id,
      createdAt: rec.createdAt,
      fromVersionId: rec.parentId ?? null,
      length: rec.length,
      edits: rec.edits.map((e) => ({ page: e.page, data: e.data })),
      comment: rec.comment,
    });
    return;
  }
  const recordPath = repo.storage.versionPath(rec.id);
  if (repo.storage.exists(recordPath)) {
    repo.deleteVersion(rec.id);
  }
}

export interface ReplayOptions {
  baseDir: string;
  logPath: string;
  /** Target repository directory; must contain no versions yet ("空仓库"). */
  outRepoDir: string;
  /** Replay records with seq <= this value; omitted => whole log. Position 0
   *  means "fixed base only". */
  seq?: number;
  durable?: boolean;
}

export interface ReplayResult {
  repo: Snapshot;
  base: BaseManifest;
  /** Records actually applied (seq <= requested bound). */
  applied: DrRecord[];
  /** Highest applied seq (0 for base-only). */
  stopSeq: number;
}

/** Rebuild any confirmed position from ONLY the fixed base and append log into
 *  a fresh empty disk-snap repository. */
export function replayHistory(opts: ReplayOptions): ReplayResult {
  const repo = Snapshot.open(opts.outRepoDir, { durable: opts.durable ?? false });
  const existing = repo.listVersions();
  if (existing.length > 0) {
    throw new Error(`refusing to replay into non-empty repository ${opts.outRepoDir} ` +
      `(${existing.length} version(s)); an empty target is required`);
  }
  const { manifest } = DrBase.load(opts.baseDir);
  DrBase.materialize(repo, opts.baseDir);

  const all = readRecordsFromPath(opts.logPath);
  const bound = opts.seq ?? Number.MAX_SAFE_INTEGER;
  const applied: DrRecord[] = [];
  for (const rec of all) {
    if (rec.seq > bound) break;
    applyRecord(repo, rec);
    applied.push(rec);
  }
  return { repo, base: manifest, applied, stopSeq: applied.length ? applied[applied.length - 1].seq : 0 };
}

// ---------------------------------------------------------------------------
// Receiver checkpoint (the last fully published position).
// ---------------------------------------------------------------------------
export interface ReceiverCheckpoint {
  seq: number;
  offset: number;
  updatedAt: number;
}

export function receiverStatePath(replicaDir: string): string {
  return join(replicaDir, "dr-receiver-state.json");
}

export function loadCheckpoint(replicaDir: string): ReceiverCheckpoint | null {
  const p = receiverStatePath(replicaDir);
  if (!existsSync(p)) return null;
  try {
    return JSON.parse(readFileSync(p, "utf8")) as ReceiverCheckpoint;
  } catch {
    return null;
  }
}

export function saveCheckpoint(replicaDir: string, cp: ReceiverCheckpoint): void {
  atomicWriteBuffer(receiverStatePath(replicaDir), Buffer.from(JSON.stringify(cp) + "\n", "utf8"));
}

// ---------------------------------------------------------------------------
// Segmented source: reads the log in arbitrary-sized segments, modeling a
// receiver pulling data in chunks over a transport.
// ---------------------------------------------------------------------------
export interface SegmentSource {
  readSegment(maxBytes: number): Buffer | null;
  close?(): void;
}

export class FileSegmentSource implements SegmentSource {
  private fd: number;
  private pos: number;
  readonly path: string;
  readonly segmentSize: number;
  constructor(path: string, segmentSize: number, startOffset = 0) {
    this.path = path;
    this.segmentSize = segmentSize;
    this.fd = openSync(path, "r");
    this.pos = startOffset;
  }
  readSegment(maxBytes: number = this.segmentSize): Buffer | null {
    const size = Math.max(1, Math.min(maxBytes, 1 << 20));
    const buf = Buffer.alloc(size);
    let n = 0;
    while (n < size) {
      const r = readSync(this.fd, buf, n, size - n, this.pos + n);
      if (r <= 0) break;
      n += r;
    }
    if (n === 0) return null;
    this.pos += n;
    return Buffer.from(buf.subarray(0, n));
  }
  close(): void {
    try { closeSync(this.fd); } catch { /* already closed */ }
  }
}

// ---------------------------------------------------------------------------
// Small crash-safe buffer write (temp + rename).
// ---------------------------------------------------------------------------
export function atomicWriteBuffer(path: string, data: Buffer, durable = false): void {
  const tmp = `${path}.tmp-${process.pid}-${Math.random().toString(36).slice(2, 8)}`;
  const fd = openSync(tmp, "wx");
  try {
    let off = 0;
    while (off < data.length) {
      const n = writeSync(fd, data, off, data.length - off);
      if (n <= 0) throw new Error("short write");
      off += n;
    }
    if (durable) fsyncSync(fd);
  } finally {
    closeSync(fd);
  }
  renameSync(tmp, path);
  if (durable) {
    const dfd = openSync(dirname(path), "r");
    try { fsyncSync(dfd); } finally { closeSync(dfd); }
  }
}

/** Producer facade: a Snapshot plus its DR journal. A save/delete both commits
 *  in the source repository and appends exactly one recoverable log position. */
export class DrProducer {
  readonly journal: DrJournal;
  readonly drDir: string;
  readonly repo: Snapshot;
  constructor(drDir: string, repo: Snapshot, opts: { durable?: boolean } = {}) {
    this.drDir = drDir;
    this.repo = repo;
    this.journal = new DrJournal(drDir, { durable: opts.durable ?? false });
  }

  save(params: Parameters<Snapshot["save"]>[0]): { info: ReturnType<Snapshot["save"]>; position: Position } {
    const info = this.repo.save(params);
    const position = this.journal.appendSave({
      id: info.id,
      parentId: info.parentId,
      length: info.length,
      levels: info.levels,
      createdAt: info.createdAt,
      comment: info.comment,
      edits: params.edits ?? [],
    });
    return { info, position };
  }

  /** Delete a version in the source repo (idempotent: a concurrent branch may
   *  already have removed the shared base record) and append the delete frame. */
  delete(id: string): Position {
    const p = this.repo.storage.versionPath(id);
    if (this.repo.storage.exists(p)) {
      try {
        this.repo.deleteVersion(id);
      } catch (err) {
        if ((err as NodeJS.ErrnoException).code !== "ENOENT") throw err;
      }
    }
    return this.journal.appendDelete(id);
  }
}
