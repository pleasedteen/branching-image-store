// gc-reclaim.test.ts — the explicit reclamation contract.
//
// With reclaimable payloads and no other writer, the repository is CLOSED on
// both sides of the garbage collection; the sum of the allocated bytes of the
// repository files must be strictly lower afterwards.
import { test, describe, before, after } from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, rmSync, statSync, writeFileSync, readdirSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Snapshot, PAGE_SIZE } from "../src/repo.ts";
import { makePage, repoLogicalBytes } from "./helpers.ts";

let base: string;
before(() => { base = mkdtempSync(join(tmpdir(), "snapgc-")); });
after(() => { rmSync(base, { recursive: true, force: true }); });

describe("reclamation frees allocated bytes across a close/gc/close cycle", () => {
  test("allocated byte total drops after gc with the repository closed each time", () => {
    const dir = join(base, "repo");
    const length = PAGE_SIZE * 16;

    // Build a chain of versions, then delete all but the last so a large
    // amount of payload becomes unreferenced. Each save uses a fresh open to
    // prove persistence across close/reopen as well.
    let parent: string | null = null;
    let kept = "";
    const ids: string[] = [];
    for (let v = 0; v < 6; v++) {
      const edits = [];
      for (let p = 0; p < 16; p++) edits.push({ page: p, data: makePage(v * 64 + p) });
      const info = Snapshot.open(dir, { durable: false }).save({
        fromVersionId: parent, length, edits, comment: `v${v}`,
      });
      ids.push(info.id);
      parent = info.id;
      kept = info.id;
    }

    const deleter = Snapshot.open(dir, { durable: false });
    for (const id of ids) if (id !== kept) deleter.deleteVersion(id);
    assert.ok(deleter.stats().orphanObjects > 0);

    // Closed before measuring/collecting (handles are dropped).
    const beforeBytes = repoLogicalBytes(dir);
    assert.ok(beforeBytes > 0);

    // Reopen solely to collect, then drop the handle (close) before measuring.
    const reclaimed = Snapshot.open(dir, { durable: false }).gc();
    assert.ok(reclaimed.freedBytes > 0);

    const afterBytes = repoLogicalBytes(dir);
    console.log(`\n[gc] allocated bytes before=${beforeBytes}, ` +
      `after=${afterBytes}, freed=${reclaimed.freedBytes}, ` +
      `objectsRemoved=${reclaimed.deletedObjects}`);
    assert.ok(afterBytes < beforeBytes,
      `allocated bytes must drop: ${afterBytes} !< ${beforeBytes}`);

    // The surviving version is still intact and restores fully.
    const check = Snapshot.open(dir, { durable: false });
    assert.equal(check.verify(kept).ok, true);
    const out = join(base, "kept.img");
    check.restore(kept, out);
    assert.equal(statSync(out).size, length);
  });

  test("gc removes temp leftovers from both directories", () => {
    const dir = join(base, "repo-tmp");
    const repo = Snapshot.open(dir, { durable: false });
    const v = repo.save({ length: PAGE_SIZE, edits: [{ page: 0, data: makePage(3) }] });

    // Simulate a process killed mid atomicWrite in each directory.
    writeFileSync(join(dir, "objects", "o999.tmp-1"), Buffer.alloc(PAGE_SIZE, 1));
    writeFileSync(join(dir, "versions", "deadbeef.v.tmp-2"), Buffer.alloc(64));
    repo.gc();

    const leftoverObjects = readdirSync(join(dir, "objects")).filter((n) => n.includes(".tmp-"));
    const leftoverVersions = readdirSync(join(dir, "versions")).filter((n) => n.includes(".tmp-"));
    assert.equal(leftoverObjects.length, 0);
    assert.equal(leftoverVersions.length, 0);
    // Committed data is untouched.
    assert.equal(repo.verify(v.id).ok, true);
  });
});
