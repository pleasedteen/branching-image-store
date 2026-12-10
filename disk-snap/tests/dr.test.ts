// dr.test.ts — incremental disaster recovery contract.
//
// Covers:
//   - binary framing, CRC and byte-segmented FrameParser (half-frame state);
//   - journal seq/position assignment and torn-tail recovery;
//   - the canonical history: 1024 distinct non-zero base pages, two processes
//     x 32 concurrent fork+delete steps, log <= 1 MiB;
//   - replay from ONLY base + log into empty repos at many confirmed positions
//     (version ids, parent edges, changed pages, full branch images);
//   - source-repository reclamation;
//   - segmented receiver SIGKILL mid-frame + restart resend, no loss/dup.
import { test, describe, before, after } from "node:test";
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { mkdtempSync, rmSync, existsSync, openSync, writeSync, closeSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, dirname } from "node:path";
import { fileURLToPath } from "node:url";
import { PAGE_SIZE } from "../src/repo.ts";
import {
  FrameParser, DrJournal, encodeFrame, encodeSavePayload, encodeDeletePayload,
  readFrameAt, DR_TYPE_SAVE, DR_TYPE_DELETE, type DrRecord,
} from "../src/dr.ts";
import { makePage } from "./helpers.ts";
import {
  DR_BASE_PAGES, DR_FORKS, DR_LOG_LIMIT, BRANCHES,
  createDrWorld, runBranchWorkers, inspectJournal, assertCanonicalPageUniqueness,
  replayProbe, verifyFinalImages, runCrashResume, drCli,
  type DrWorld, type JournalContract,
} from "./helpers-dr.ts";

const here = dirname(fileURLToPath(import.meta.url));

function parseWithChunkSizes(stream: Buffer, chunkSize: number): DrRecord[] {
  const parser = new FrameParser();
  const out: DrRecord[] = [];
  let off = 0;
  for (;;) {
    const peek = parser.next();
    if (peek.status === "ok") { out.push(peek.record); continue; }
    if (peek.status === "bad") throw new Error(`unexpected bad frame: ${peek.reason}`);
    if (off >= stream.length) break;
    const n = Math.min(chunkSize, stream.length - off);
    parser.feed(stream.subarray(off, off + n));
    off += n;
  }
  return out;
}

describe("DR wire format and segmented parser", () => {
  const saveInput = {
    id: "0123456789abcdef",
    parentId: null as string | null,
    length: 4 * PAGE_SIZE,
    levels: 1,
    createdAt: 1700000000000,
    comment: "z",
    edits: [
      { page: 0, data: makePage(1) },
      { page: 3, data: makePage(2) },
    ],
  };
  const fSave = encodeFrame(1, DR_TYPE_SAVE, encodeSavePayload(saveInput));
  const fDelete = encodeFrame(2, DR_TYPE_DELETE, encodeDeletePayload("fedcba9876543210"));
  const stream = Buffer.concat([fSave, fDelete]);

  test("frames round-trip under every chunk size including one byte at a time", () => {
    for (const chunkSize of [1, 2, 3, 7, 64, 257, 4096, stream.length]) {
      const records = parseWithChunkSizes(stream, chunkSize);
      assert.equal(records.length, 2, `chunk=${chunkSize}`);
      const [s, d] = records;
      assert.equal(s.kind, "save");
      if (s.kind !== "save") throw new Error("narrow");
      assert.equal(s.seq, 1);
      assert.equal(s.id, "0123456789abcdef");
      assert.equal(s.parentId, null);
      assert.equal(s.length, 4 * PAGE_SIZE);
      assert.equal(s.levels, 1);
      assert.equal(s.createdAt, 1700000000000);
      assert.equal(s.comment, "z");
      assert.equal(s.edits.length, 2);
      assert.equal(s.edits[0].page, 0);
      assert.deepEqual(s.edits[0].data, makePage(1));
      assert.equal(s.edits[1].page, 3);
      assert.deepEqual(s.edits[1].data, makePage(2));
      assert.equal(d.kind, "delete");
      if (d.kind !== "delete") throw new Error("narrow");
      assert.equal(d.seq, 2);
      assert.equal(d.id, "fedcba9876543210");
    }
  });

  test("a half-received frame reports need-more with its seq and is not consumable", () => {
    const parser = new FrameParser();
    parser.feed(fSave.subarray(0, 30)); // header + 8 payload bytes of ~4.2 KiB
    const peek = parser.next();
    assert.equal(peek.status, "need-more");
    if (peek.status !== "need-more") throw new Error("expected partial");
    assert.equal(peek.seq, 1);
    assert.ok(peek.have < peek.need);
    assert.equal(peek.need, fSave.length);
    // Completing the segment stream yields the record.
    parser.feed(fSave.subarray(30));
    const done = parser.next();
    assert.equal(done.status, "ok");
  });

  test("CRC corruption is detected as a bad frame", () => {
    const bad = Buffer.from(fSave);
    bad[100] ^= 0xff;
    const r = readFrameAt(bad, 0);
    assert.equal(r.status, "bad");
    if (r.status === "bad") assert.match(r.reason, /CRC/);
  });

  test("journal assigns contiguous seqs across handles and repairs a torn tail", () => {
    const dir = mkdtempSync(join(tmpdir(), "dr-journal-"));
    try {
      const j1 = new DrJournal(dir, { durable: false });
      const p1 = j1.appendSave({
        id: "1111111111111111", parentId: null, length: PAGE_SIZE, levels: 1,
        createdAt: 1, comment: "a", edits: [{ page: 0, data: makePage(11) }],
      });
      assert.equal(p1.seq, 1);
      const j2 = new DrJournal(dir, { durable: false });
      const p2 = j2.appendDelete("2222222222222222");
      assert.equal(p2.seq, 2);
      assert.ok(p2.offset > p1.offset);

      // Simulate a producer killed while appending a non-frame tail.
      const fd = openSync(join(dir, "log.bin"), "a");
      writeSync(fd, Buffer.alloc(50, 0xab));
      closeSync(fd);

      const j3 = new DrJournal(dir, { durable: false });
      const p3 = j3.appendDelete("3333333333333333");
      assert.equal(p3.seq, 3, "torn tail must be truncated and seq continue");
      const recs = j3.records();
      assert.deepEqual(recs.map((r) => r.seq), [1, 2, 3]);
      assert.equal(j3.size(), p3.offset, "log size equals last returned position");
      // The lock directory is released.
      assert.equal(existsSync(join(dir, "lock")), false);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
});

describe("canonical history: 1024 base pages + two branches x 32 forks", () => {
  let w: DrWorld;
  let contract: JournalContract;
  let dir: string;

  before(async () => {
    dir = mkdtempSync(join(tmpdir(), "dr-canon-"));
    w = createDrWorld(dir);
    const events = await runBranchWorkers(w, DR_FORKS);
    contract = inspectJournal(w, events);
    assertCanonicalPageUniqueness(w, contract.records);
    console.log(`[dr-test] log=${contract.logBytes} B (${(contract.logBytes / 1024).toFixed(1)} KiB), ` +
      `frames=${contract.frames.length}, workdir=${dir}`);
  });

  after(() => {
    rmSync(dir, { recursive: true, force: true });
  });

  test("log stays within 1 MiB and every returned position matches a frame boundary", () => {
    assert.equal(contract.frames.length, BRANCHES.length * DR_FORKS * 2);
    assert.ok(contract.logBytes <= DR_LOG_LIMIT);
    // Wide margin check for the specified encoding.
    assert.ok(contract.logBytes < DR_LOG_LIMIT / 2, "log should be comfortably under 1 MiB");
  });

  test("empty-repo replay at many confirmed positions restores ids/parents/pages", () => {
    const positions = [0, 1, 31, 32, 33, 64, 96, 128];
    for (const seq of positions) {
      replayProbe(w, seq, `t${seq}`);
    }
    verifyFinalImages(w, join(w.root, "replay-t128"), contract.records);
  });

  test("the DR CLI replay command rebuilds the final position in an empty repo", () => {
    const out = join(w.root, "cli-test");
    rmSync(out, { recursive: true, force: true });
    const run = spawnSync(process.execPath, [
      drCli, "replay", "--base", w.baseDir, "--log", w.logPath, "--out", out,
    ], { encoding: "utf8" });
    assert.equal(run.status, 0, run.stderr);
    const parsed = JSON.parse(run.stdout) as { stopSeq: number; versions: { id: string }[] };
    assert.equal(parsed.stopSeq, 128);
    assert.equal(parsed.versions.length, BRANCHES.length);
  });

  test("after the source repository is reclaimed, base+log still recover everything", () => {
    rmSync(w.sourceRepo, { recursive: true, force: true });
    assert.equal(existsSync(w.sourceRepo), false);
    replayProbe(w, 128, "after-reclaim");
    verifyFinalImages(w, join(w.root, "replay-after-reclaim"), contract.records);
  });

  test("segmented receiver killed mid-frame restarts from an earlier position with no loss/dup", async () => {
    const crash = await runCrashResume(w);
    assert.equal(crash.finalIds.length, BRANCHES.length);
    assert.ok(crash.targetSeq > 0);
    assert.equal(crash.checkpointAfterCrash?.seq, crash.targetSeq - 1);
  });
});
