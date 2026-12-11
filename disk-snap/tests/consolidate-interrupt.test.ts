// consolidate-interrupt.test.ts — a killed consolidation never costs a version.
//
// Flow:
//   1. Build the 1024-fork chain (2-page base, one replaced page per fork).
//   2. Start a background consolidator and stop it after it has published only
//      part of its work (partial pack + unlinked loose copies + remaining loose
//      files). While it is paused, prove other processes can still save, delete
//      and restore.
//   3. SIGKILL it — no cleanup, no release beyond what the OS does.
//   4. Reopen WITHOUT running consolidation first. Every retained (confirmed,
//      not-deleted) version must restore byte-for-byte under its original id.
//      The deleted version must not come back.
//   5. Run consolidation again to completion; the file count must then be at
//      most 64 and the surviving versions must still restore exactly.
import { test, describe, before, after } from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, rmSync, readFileSync, readdirSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Snapshot, PAGE_SIZE } from "../src/repo.ts";
import { makePage } from "./helpers.ts";
import {
  BASE_PAGES, FORKS, FILE_CAP, buildChain, countEntries, expectedImages,
  spawnConsolidator,
} from "./consolidate-helpers.ts";

let base: string;
before(() => { base = mkdtempSync(join(tmpdir(), "snap-consolidate-crash-")); });
after(() => { rmSync(base, { recursive: true, force: true }); });

function sleep(ms: number): Promise<void> {
  return new Promise((res) => setTimeout(res, ms));
}

describe("consolidation interrupted by SIGKILL", () => {
  test("partial work pauses; others proceed; reopen restores without re-running; rerun caps files", async () => {
    const repoDir = join(base, "repo");
    const { ids } = buildChain(repoDir);

    // --- 2. partial consolidation, then pause ---------------------------------
    const worker = spawnConsolidator(repoDir, { batch: 5, pauseAfter: 2 });
    await worker.paused;

    // The pack index now exists, so some work was published.
    const objects = readdirSync(join(repoDir, "objects"));
    assert.ok(objects.some((n) => n === "PACK.index"), "consolidation published an index");
    const partial = countEntries(repoDir);
    assert.ok(partial.files > 3, "partially consolidated: loose files remain");
    assert.ok(partial.files < 5128, "partially consolidated: some files were folded");

    // --- other processes still save / delete / restore while paused ----------
    const writer = Snapshot.open(repoDir, { durable: false });
    const deletedId = ids[100];
    writer.deleteVersion(deletedId);

    // Fork the current tip and commit a new page (save must not block).
    const tipId = ids[ids.length - 1];
    const extra = writer.save({
      fromVersionId: tipId,
      length: BASE_PAGES * PAGE_SIZE,
      edits: [{ page: 1, data: makePage(2_000_000) }],
      comment: "extra",
    });
    assert.equal(writer.verify(extra.id).ok, true);

    // Restore an old retained version from a fresh process, mid-consolidation.
    const probes = [ids[0], ids[500], ids[900], extra.id];
    for (const id of probes) {
      const p = Snapshot.open(repoDir, { durable: false });
      const target = join(base, `probe-${id}.img`);
      p.restore(id, target);
      assert.equal(readFileSync(target).length, BASE_PAGES * PAGE_SIZE);
      rmSync(target);
    }

    // --- 3. SIGKILL the consolidator -----------------------------------------
    worker.child.kill("SIGKILL");
    await new Promise<void>((res) => worker.child.on("exit", () => res()));
    await sleep(20);

    // --- 4. reopen without consolidating; everything confirmed restores ------
    const want = expectedImages(ids.length);

    // The deleted version must NOT be restorable by its original id.
    const afterCrash = Snapshot.open(repoDir, { durable: false });
    assert.equal(afterCrash.listVersions().some((v) => v.id === deletedId), false,
      "deleted version must not reappear after the crash");
    assert.throws(() => {
      const p = Snapshot.open(repoDir, { durable: false });
      p.restore(deletedId, join(base, "deleted.img"));
    }, /not found|ENOENT|malformed/);

    // Every retained version restores byte-exactly by original id.
    let checked = 0;
    for (let i = 0; i < ids.length; i++) {
      const id = ids[i];
      if (id === deletedId) continue;
      const p = Snapshot.open(repoDir, { durable: false });
      assert.equal(p.verify(id).ok, true, `verify failed after crash: version ${i} (${id})`);
      const target = join(base, `post-crash-${i}.img`);
      p.restore(id, target);
      assert.deepEqual(readFileSync(target), want[i], `byte mismatch after crash at version ${i}`);
      rmSync(target);
      checked++;
    }
    // Plus the version saved while paused.
    {
      const p = Snapshot.open(repoDir, { durable: false });
      const target = join(base, "extra.img");
      p.restore(extra.id, target);
      const img = readFileSync(target);
      // Page 1 is the freshly written page; page 0 is whatever the tip held.
      assert.deepEqual(img.subarray(PAGE_SIZE, 2 * PAGE_SIZE), makePage(2_000_000));
      const tipImage = expectedImages(ids.length)[ids.length - 1];
      assert.deepEqual(img.subarray(0, PAGE_SIZE), tipImage.subarray(0, PAGE_SIZE));
      rmSync(target);
    }
    assert.ok(checked >= ids.length - 1);

    // --- 5. rerun consolidation to completion; cap + exact bytes -------------
    const rerun = spawnConsolidator(repoDir, { batch: 17 });
    await rerun.done;
    const final = countEntries(repoDir);
    console.log(`\n[interrupt] partial=${partial.files} files, final=${final.files} ` +
      `(cap ${FILE_CAP}), versions restored before rerun=${checked}`);
    assert.ok(final.files <= FILE_CAP, `files=${final.files} exceeds cap ${FILE_CAP}`);

    for (let i = 0; i < ids.length; i++) {
      if (ids[i] === deletedId) continue;
      const p = Snapshot.open(repoDir, { durable: false });
      const target = join(base, `final-${i}.img`);
      p.restore(ids[i], target);
      assert.deepEqual(readFileSync(target), want[i], `byte mismatch after rerun at ${i}`);
      rmSync(target);
    }
    // And the deleted id is still gone.
    assert.equal(Snapshot.open(repoDir, { durable: false })
      .listVersions().some((v) => v.id === deletedId), false);
  });
});
