// bound-b.test.ts — upper bound 2: read amplification on restore.
//
// Deterministic data: a 2-page base image, then 4096 versions, each forking
// the previous one and replacing exactly ONE page. Initial and replacement
// pages are all distinct and non-zero; every version is retained.
//
// Requirement: measured from the moment a NEW process opens the repository
// until it finishes restoring the final version, the total number of bytes
// requested from the storage layer (index, payload and side files; cache hits
// counted identically to misses) must be at most 64 KiB.
import { test, describe, before, after } from "node:test";
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { mkdtempSync, rmSync, readFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, dirname } from "node:path";
import { fileURLToPath } from "node:url";
import { Snapshot, PAGE_SIZE } from "../src/repo.ts";
import { makePage } from "./helpers.ts";

const BASE_PAGES = 2;
const FORKS = 4096;
const LIMIT = 64 * 1024;

const here = dirname(fileURLToPath(import.meta.url));
const meterWorker = join(here, "workers", "worker-restore-meter.ts");

let dir: string;
before(() => { dir = mkdtempSync(join(tmpdir(), "snap-bound-b-")); });
after(() => { rmSync(dir, { recursive: true, force: true }); });

describe("bound B: 2-page base + 4096 forks, fresh-process restore <= 64 KiB read", () => {
  test("metered read bytes stay within the cap", () => {
    const repoDir = join(dir, "repo");
    const repo = Snapshot.open(repoDir, { durable: false });
    const length = BASE_PAGES * PAGE_SIZE;

    const v0 = repo.save({
      length,
      edits: [
        { page: 0, data: makePage(0) },
        { page: 1, data: makePage(1) },
      ],
      comment: "base",
    });

    let parent = v0.id;
    let lastId = v0.id;
    for (let i = 1; i <= FORKS; i++) {
      const seed = 1_000_000 + i; // disjoint from base seeds, pairwise unique
      const page = i % BASE_PAGES;
      const v = repo.save({
        fromVersionId: parent,
        length,
        edits: [{ page, data: makePage(seed) }],
        comment: `fork${i}`,
      });
      parent = v.id;
      lastId = v.id;
    }

    // Sanity: all versions retained.
    assert.equal(repo.listVersions().length, FORKS + 1);

    // Fresh process: open -> verify -> restore, metered inside the worker.
    const out = join(dir, "restored.img");
    const run = spawnSync(process.execPath, [meterWorker, repoDir, lastId, out], {
      encoding: "utf8",
    });
    assert.equal(run.status, 0, run.stderr);
    const report = JSON.parse(run.stdout.trim()) as { bytesRead: number; restoredPath: string };

    // Independently confirm the restored image has the exact final contents.
    const image = readFileSync(out);
    assert.equal(image.length, length);
    const finalSeed = 1_000_000 + FORKS;
    const finalPage = FORKS % BASE_PAGES;
    assert.deepEqual(image.subarray(finalPage * PAGE_SIZE, (finalPage + 1) * PAGE_SIZE),
      makePage(finalSeed));
    // The other page holds its most recent replacement: forks with i % 2 == 0
    // touch page 0, odd i touch page 1. For FORKS=4096 (even) the last odd
    // fork index is FORKS-1.
    const otherPage = (finalPage + 1) % BASE_PAGES;
    const otherLastFork = FORKS - 1;
    const otherSeed = 1_000_000 + otherLastFork;
    assert.deepEqual(image.subarray(otherPage * PAGE_SIZE, (otherPage + 1) * PAGE_SIZE),
      makePage(otherSeed));

    console.log(`\n[bound B] fresh-process verify+restore requested ${report.bytesRead} B ` +
      `(${(report.bytesRead / 1024).toFixed(1)} KiB), cap=${LIMIT} B (64 KiB)`);
    assert.ok(report.bytesRead <= LIMIT,
      `metered reads ${report.bytesRead} exceed cap ${LIMIT}`);
  });
});
