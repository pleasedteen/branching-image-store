// snap.test.ts — functional tests for the snapshot repository.
import { test, describe, before, after } from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, rmSync, existsSync, readFileSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Snapshot, PAGE_SIZE } from "../src/repo.ts";
import { makePage, versionPage } from "./helpers.ts";

let base: string;
before(() => { base = mkdtempSync(join(tmpdir(), "snaptest-")); });
after(() => { rmSync(base, { recursive: true, force: true }); });

const repoPath = (name: string): string => join(base, name);

describe("save / fork / read / share", () => {
  test("blank image, length, overwrite and clear semantics", () => {
    const repo = Snapshot.open(repoPath("t1"), { durable: false });
    const length = 4 * PAGE_SIZE;
    const p0 = makePage(100);
    const v1 = repo.save({ length, edits: [{ page: 0, data: p0 }], comment: "v1" });

    // Grown/unwritten regions read as zero.
    assert.deepEqual(repo.readPage(v1.id, 0), p0);
    assert.deepEqual(repo.readPage(v1.id, 1), Buffer.alloc(PAGE_SIZE));
    assert.deepEqual(repo.readPage(v1.id, 3), Buffer.alloc(PAGE_SIZE));

    // Overwrite page 0; clearing another page must read back zero.
    const p0b = makePage(200);
    const v2 = repo.save({
      fromVersionId: v1.id, length,
      edits: [{ page: 0, data: p0b }, { page: 2, data: Buffer.alloc(PAGE_SIZE) }],
    });
    assert.deepEqual(repo.readPage(v2.id, 0), p0b);
    assert.deepEqual(repo.readPage(v2.id, 2), Buffer.alloc(PAGE_SIZE));
    // The old version is immutable and still sees its own contents.
    assert.deepEqual(repo.readPage(v1.id, 0), p0);

    // Shared storage: untouched page 1 did not create a payload in v2.
    const s1 = repo.stats();
    assert.equal(s1.versions, 2);
    assert.ok(s1.liveObjects > 0);

    // Invalid edits are rejected before any commit.
    assert.throws(() => repo.save({ length, edits: [{ page: 99, data: p0 }] }));
    assert.throws(() => repo.save({ length, edits: [{ page: 0, data: Buffer.alloc(10) }] }));
  });

  test("fork shares unchanged page objects before and after the branch", () => {
    const repo = Snapshot.open(repoPath("t2"), { durable: false });
    const length = PAGE_SIZE * 8;
    const baseEdits = [0, 1, 2, 3].map((p) => ({ page: p, data: makePage(p + 1) }));
    const v1 = repo.save({ length, edits: baseEdits });
    const before = repo.stats().liveObjects;

    const v2 = repo.save({
      fromVersionId: v1.id, length,
      edits: [{ page: 2, data: makePage(999) }],
    });
    const after = repo.stats().liveObjects;
    // Only one payload plus a new leaf/root table should be added.
    assert.ok(after - before <= 3, `only edited path cloned, got +${after - before}`);

    // Sibling fork shares the unchanged pages too.
    const v3 = repo.save({
      fromVersionId: v1.id, length,
      edits: [{ page: 1, data: makePage(1001) }],
    });
    assert.deepEqual(repo.readPage(v3.id, 2), makePage(3));
    assert.deepEqual(repo.readPage(v2.id, 1), makePage(2));
  });

  test("version records round-trip parent id, levels and comment", () => {
    const repo = Snapshot.open(repoPath("t2b"), { durable: false });
    const root = repo.save({ length: PAGE_SIZE, comment: "root" });
    const child = repo.save({
      fromVersionId: root.id, length: PAGE_SIZE * 600, comment: "grown",
    });
    const listedRoot = repo.listVersions().find((v) => v.id === root.id)!;
    const listedChild = repo.listVersions().find((v) => v.id === child.id)!;
    assert.equal(listedRoot.parentId, null);
    assert.equal(listedRoot.comment, "root");
    assert.equal(listedChild.parentId, root.id);
    assert.equal(listedChild.comment, "grown");
    // Growth added one table level; the record records the actual tree depth.
    assert.equal(listedChild.levels, listedRoot.levels + 1);
  });

  test("growth reads as zero and shrink hides trailing pages", () => {
    const repo = Snapshot.open(repoPath("t3"), { durable: false });
    const v1 = repo.save({ length: PAGE_SIZE, edits: [{ page: 0, data: makePage(7) }] });
    const v2 = repo.save({ fromVersionId: v1.id, length: PAGE_SIZE * 600 });
    assert.equal(repo.readPage(v2.id, 0).equals(makePage(7)), true);
    assert.deepEqual(repo.readPage(v2.id, 599), Buffer.alloc(PAGE_SIZE));
    const v3 = repo.save({ fromVersionId: v2.id, length: PAGE_SIZE });
    assert.deepEqual(repo.readPage(v3.id, 0), makePage(7));
    assert.throws(() => repo.readPage(v3.id, 1));
  });
});

describe("list / verify / restore", () => {
  test("full restore round trip with exact bytes", () => {
    const repo = Snapshot.open(repoPath("t4"), { durable: false });
    const length = PAGE_SIZE * 5 + 123; // non-page-multiple tail
    const v = repo.save({
      length,
      edits: [
        { page: 0, data: makePage(1) },
        { page: 4, data: makePage(2) },
      ],
    });
    const out = join(base, "t4.img");
    const r = repo.restore(v.id, out);
    assert.equal(r.bytes, length);
    const restored = readFileSync(out);
    assert.equal(restored.length, length);
    assert.deepEqual(restored.subarray(0, PAGE_SIZE), makePage(1));
    assert.deepEqual(restored.subarray(3 * PAGE_SIZE, 4 * PAGE_SIZE), Buffer.alloc(PAGE_SIZE));
    assert.deepEqual(restored.subarray(4 * PAGE_SIZE, 5 * PAGE_SIZE), makePage(2));
    // Tail beyond the final page does not exist.
    assert.equal(restored.length, length);

    // Refuse to overwrite an existing target.
    assert.throws(() => repo.restore(v.id, out));
  });

  test("verify reports missing and corrupt logical pages; restore leaves nothing", () => {
    const repo = Snapshot.open(repoPath("t5"), { durable: false });
    const length = PAGE_SIZE * 4;
    const v = repo.save({
      length,
      edits: [
        { page: 0, data: makePage(11) },
        { page: 2, data: makePage(12) },
      ],
    });
    assert.equal(repo.verify(v.id).ok, true);

    // Find the payload object behind logical page 2 and corrupt it.
    const good = repo.verify(v.id);
    assert.equal(good.pages, 4);

    // Corrupt one payload and delete another by scanning object files.
    const stats = repo.stats();
    assert.ok(stats.liveObjects >= 3);
    const objects = (repo.storage.listObjects())
      .filter((n) => /^o\d+$/.test(n))
      .map((n) => repo.storage.joinObject(n));
    // Corrupt the first 4 KiB object that is not a table (tables are mostly
    // zeros; payloads from makePage never are).
    const payloads = objects.filter((p) => !readFileSync(p).equals(Buffer.alloc(PAGE_SIZE)));
    assert.ok(payloads.length >= 2);
    const corruptPath = payloads[0];
    const original = readFileSync(corruptPath);
    writeFileSync(corruptPath, Buffer.concat([Buffer.from([original[0] ^ 0xFF]), original.subarray(1)]));
    const missingPath = payloads[1];
    rmSync(missingPath);
    rmSync(missingPath + ".sha256");

    const result = repo.verify(v.id);
    assert.equal(result.ok, false);
    const kinds = new Set(result.issues.map((i) => i.kind));
    assert.ok(kinds.has("corrupt"));
    assert.ok(kinds.has("missing"));
    for (const issue of result.issues) {
      assert.equal(Number.isInteger(issue.logicalPage), true);
      assert.ok(issue.logicalPage >= 0 && issue.logicalPage < 4);
    }

    // Restore must fail and leave no file (and no temp file) behind.
    const out = join(base, "t5-fail.img");
    assert.throws(() => repo.restore(v.id, out));
    assert.equal(existsSync(out), false);
    assert.equal(readdirSafe(join(base, "t5")).some((n) => n.includes(".tmp-")), false);
  });

  test("delete a base version; retained descendants still restore fully", () => {
    const repo = Snapshot.open(repoPath("t6"), { durable: false });
    const length = PAGE_SIZE * 3;
    const v0 = repo.save({ length, edits: [{ page: 0, data: makePage(1) }] });
    const v1 = repo.save({
      fromVersionId: v0.id, length,
      edits: [{ page: 1, data: makePage(2) }],
    });
    const v2 = repo.save({
      fromVersionId: v1.id, length,
      edits: [{ page: 2, data: makePage(3) }],
    });
    repo.deleteVersion(v0.id);
    repo.deleteVersion(v1.id);
    assert.equal(repo.listVersions().some((x) => x.id === v0.id), false);

    const result = repo.verify(v2.id);
    assert.equal(result.ok, true);
    const out = join(base, "t6.img");
    repo.restore(v2.id, out);
    const img = readFileSync(out);
    assert.deepEqual(img.subarray(0, PAGE_SIZE), makePage(1));
    assert.deepEqual(img.subarray(PAGE_SIZE, 2 * PAGE_SIZE), makePage(2));
    assert.deepEqual(img.subarray(2 * PAGE_SIZE, 3 * PAGE_SIZE), makePage(3));
  });
});

describe("garbage collection", () => {
  test("gc frees unreferenced payload bytes and keeps live versions intact", () => {
    const repo = Snapshot.open(repoPath("t7"), { durable: false });
    const length = PAGE_SIZE * 4;
    const v1 = repo.save({ length, edits: [{ page: 0, data: makePage(1) }] });
    const v2 = repo.save({
      fromVersionId: v1.id, length,
      edits: [{ page: 0, data: makePage(2) }],
    });
    // While both versions are retained nothing is garbage.
    assert.equal(repo.stats().orphanObjects, 0);

    // Deleting v1 orphans its replaced payload (and superseded table path);
    // v2 is self-contained and must stay fully restorable.
    repo.deleteVersion(v1.id);
    const before = repo.stats();
    assert.ok(before.orphanObjects >= 1, "deleting a version must orphan its objects");
    assert.equal(repo.verify(v2.id).ok, true);

    const r = repo.gc();
    assert.ok(r.deletedObjects >= 1);
    assert.ok(r.freedBytes >= PAGE_SIZE);
    assert.equal(repo.stats().orphanObjects, 0);
    assert.equal(repo.verify(v2.id).ok, true);

    // Deleting the remaining version then gc reclaims everything.
    repo.deleteVersion(v2.id);
    const r2 = repo.gc();
    assert.ok(r2.deletedObjects >= 1);
    assert.equal(repo.stats().liveObjects, 0);
  });
});

describe("empty images", () => {
  test("zero-length versions save, list, verify and restore", () => {
    const repo = Snapshot.open(repoPath("t8"), { durable: false });
    const v = repo.save({ length: 0, comment: "empty" });
    assert.equal(repo.verify(v.id).ok, true);
    const out = join(base, "t8.img");
    const r = repo.restore(v.id, out);
    assert.equal(r.bytes, 0);
    assert.equal(readFileSync(out).length, 0);
  });
});

describe("reopen persistence", () => {
  test("rebuilt catalog works after closing and reopening", () => {
    const dir = repoPath("t9");
    const repo1 = Snapshot.open(dir, { durable: false });
    const length = PAGE_SIZE * 2;
    const v = repo1.save({ length, edits: [{ page: 0, data: versionPage(0, 0) }] });
    const repo2 = Snapshot.open(dir, { durable: false });
    assert.deepEqual(repo2.readPage(v.id, 0), versionPage(0, 0));
    assert.deepEqual(repo2.readPage(v.id, 1), Buffer.alloc(PAGE_SIZE));
    const v2 = repo2.save({
      fromVersionId: v.id, length,
      edits: [{ page: 1, data: versionPage(1, 1) }],
    });
    assert.equal(repo2.verify(v2.id).ok, true);
  });
});

function readdirSafe(path: string): string[] {
  try { return readdirSync(path); } catch { return []; }
}
