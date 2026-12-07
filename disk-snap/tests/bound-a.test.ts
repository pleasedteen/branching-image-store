// bound-a.test.ts — upper bound 1: storage growth under a long fork chain.
//
// Deterministic data: an 8192-page base image, every initial page distinct
// and non-zero. Then 128 versions, each forking the previous one and replacing
// exactly ONE page; every replacement page is also distinct and non-zero, and
// distinct from all initial pages. All versions are retained.
//
// Requirement: after closing the repository, the sum of the LOGICAL lengths
// of all repository files (index, payloads, sidecars, NEXT-ID, version
// records) may grow by at most 2 MiB beyond the base image's footprint.
import { test, describe, before, after } from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Snapshot, PAGE_SIZE } from "../src/repo.ts";
import { makePage, repoLogicalBytes, MIB } from "./helpers.ts";

const BASE_PAGES = 8192;
const FORKS = 128;
const LIMIT = 2 * MIB;

let dir: string;
before(() => { dir = mkdtempSync(join(tmpdir(), "snap-bound-a-")); });
after(() => { rmSync(dir, { recursive: true, force: true }); });

describe("bound A: 8192-page base + 128 single-page forks <= 2 MiB growth", () => {
  test("logical repo size net growth stays within the cap", () => {
    const repo = Snapshot.open(join(dir, "repo"), { durable: false });
    const length = BASE_PAGES * PAGE_SIZE;

    // Distinct, non-zero base pages (seeds 0..8191).
    const baseEdits = [];
    for (let p = 0; p < BASE_PAGES; p++) {
      baseEdits.push({ page: p, data: makePage(p) });
    }
    const v0 = repo.save({ length, edits: baseEdits, comment: "base" });
    const baseBytes = repoLogicalBytes(join(dir, "repo"));

    let parent = v0.id;
    const seen = new Set<number>();
    for (let i = 1; i <= FORKS; i++) {
      // Replacement pages use a disjoint seed range (1_000_000+) so they can
      // never collide with base pages or each other.
      const seed = 1_000_000 + i;
      assert.equal(seen.has(seed), false);
      seen.add(seed);
      const page = (i * 37) % BASE_PAGES;
      const v = repo.save({
        fromVersionId: parent,
        length,
        edits: [{ page, data: makePage(seed) }],
        comment: `fork${i}`,
      });
      parent = v.id;
    }

    // Close-equivalent: drop the handle; reopen and measure from disk only.
    const versions = Snapshot.open(join(dir, "repo"), { durable: false }).listVersions();
    assert.equal(versions.length, FORKS + 1);

    const finalBytes = repoLogicalBytes(join(dir, "repo"));
    const growth = finalBytes - baseBytes;

    // Every retained version must still verify, proving sharing kept them live.
    const check = Snapshot.open(join(dir, "repo"), { durable: false });
    for (const v of check.listVersions()) {
      const r = check.verify(v.id);
      assert.equal(r.ok, true, r.issues.map((x) => x.detail).join("; "));
    }

    console.log(`\n[bound A] base repo=${(baseBytes / MIB).toFixed(2)} MiB, ` +
      `final=${(finalBytes / MIB).toFixed(2)} MiB, growth=${growth} B ` +
      `(${(growth / MIB).toFixed(3)} MiB), cap=${LIMIT} B`);
    assert.ok(growth <= LIMIT,
      `growth ${growth} exceeds cap ${LIMIT}`);
  });
});
