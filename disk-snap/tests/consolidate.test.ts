// consolidate.test.ts — the file-count bound after background consolidation.
//
// Workload: a 2-page bottom sheet forked 1024 times, each fork replacing one
// page, retaining every version. Consolidation folds the per-object files into
// a constant number of pack files. After it finishes, a full recursive count
// from the repository root must be at most 64 files (directories do not
// count). Every retained version must still restore byte-for-byte.
import { test, describe, before, after } from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, rmSync, readFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Snapshot } from "../src/repo.ts";
import {
  FORKS, FILE_CAP, buildChain, countEntries, expectedImages,
  spawnConsolidator,
} from "./consolidate-helpers.ts";

let base: string;
before(() => { base = mkdtempSync(join(tmpdir(), "snap-consolidate-")); });
after(() => { rmSync(base, { recursive: true, force: true }); });

describe("1024 single-page forks, retain all versions", () => {
  test("background consolidation caps file count at 64 and preserves exact bytes", async () => {
    const repoDir = join(base, "repo");
    const { ids, lastId } = buildChain(repoDir);
    assert.equal(ids.length, FORKS + 1);

    // Before consolidation there is necessarily more than one file per table
    // on the edited path, so the count is far above the cap.
    const before = countEntries(repoDir);
    assert.ok(before.files > FILE_CAP, `pre-consolidation files=${before.files}`);

    // Background process, small batches; wait for it to publish everything.
    const worker = spawnConsolidator(repoDir, { batch: 17 });
    await worker.done;

    const after = countEntries(repoDir);
    console.log(`\n[consolidate] files before=${before.files} after=${after.files} ` +
      `(cap ${FILE_CAP}, dirs=${after.dirs})`);
    assert.ok(after.files <= FILE_CAP, `files=${after.files} exceeds cap ${FILE_CAP}`);

    // Every version, by its original id, restores to its exact bytes — from a
    // brand-new process that reads only the consolidated repository.
    const want = expectedImages(ids.length);
    const out = join(base, "out-normal.img");
    for (let i = 0; i < ids.length; i++) {
      const id = ids[i];
      const repo = Snapshot.open(repoDir, { durable: false });
      assert.equal(repo.verify(id).ok, true, `verify failed for version ${i} (${id})`);
      const target = `${out}.${i}`;
      repo.restore(id, target);
      assert.deepEqual(readFileSync(target), want[i], `byte mismatch at version ${i}`);
      rmSync(target);
    }
    assert.equal(lastId, ids[ids.length - 1]);

    // The consolidated form still lists every original id.
    const listed = new Set(Snapshot.open(repoDir, { durable: false }).listVersions().map((v) => v.id));
    for (const id of ids) assert.ok(listed.has(id), `missing version ${id}`);
  });
});
