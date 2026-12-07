// multi-process.test.ts — cross-process concurrency and forced-kill recovery.
import { test, describe, before, after } from "node:test";
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { mkdtempSync, rmSync, existsSync, readdirSync, readFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, dirname } from "node:path";
import { fileURLToPath } from "node:url";
import { Snapshot } from "../src/repo.ts";
import { makePage } from "./helpers.ts";

const here = dirname(fileURLToPath(import.meta.url));
const workerConcurrent = join(here, "workers", "worker-concurrent.ts");
const workerCrash = join(here, "workers", "worker-crash.ts");

let base: string;
before(() => { base = mkdtempSync(join(tmpdir(), "snapmp-")); });
after(() => { rmSync(base, { recursive: true, force: true }); });

function exitCode(child: ReturnType<typeof spawn>): Promise<number> {
  return new Promise((resolve, reject) => {
    let stderr = "";
    child.stderr.on("data", (d) => { stderr += d.toString(); });
    child.on("error", reject);
    child.on("exit", (code) => {
      if (code === 0) resolve(code ?? -1);
      else reject(new Error(`child exited ${code}: ${stderr}`));
    });
  });
}

function sleep(ms: number): Promise<void> {
  return new Promise((res) => setTimeout(res, ms));
}

describe("concurrent save and gc from separate processes", () => {
  test("all processes succeed; final versions verify and restore", async () => {
    const dir = join(base, "concurrent");
    // Seed one version so every worker has a parent to fork from.
    const seed = Snapshot.open(dir, { durable: false });
    const root = seed.save({
      length: 8 * 4096,
      edits: [{ page: 0, data: makePage(0) }],
    });

    const children = [
      spawn(process.execPath, [workerConcurrent, dir, "save", "12"]),
      spawn(process.execPath, [workerConcurrent, dir, "save", "12"]),
      spawn(process.execPath, [workerConcurrent, dir, "gc", "8"]),
      spawn(process.execPath, [workerConcurrent, dir, "gc", "8"]),
    ];
    await Promise.all(children.map(exitCode));

    const repo = Snapshot.open(dir, { durable: false });
    const versions = repo.listVersions();
    // Seed + 24 saves, none deleted.
    assert.equal(versions.length, 25);
    for (const v of versions) assert.equal(repo.verify(v.id).ok, true);

    // The newest version restores at exactly its own length.
    const newest = versions[versions.length - 1];
    const out = join(base, "concurrent.img");
    repo.restore(newest.id, out);
    assert.equal(readFileSync(out).length, newest.length);

    // Gc after the storm must succeed and leave every retained version intact.
    repo.gc();
    for (const v of repo.listVersions()) assert.equal(repo.verify(v.id).ok, true);
    assert.equal(repo.verify(root.id).ok, true);
  });
});

describe("forced process termination", () => {
  test("killed save leaves the repo usable; versions are all-or-nothing", async () => {
    const dir = join(base, "crash");
    // Seed one confirmed version up front, so the assertion below never
    // depends on a SIGKILL landing after the worker's first commit.
    const seed = Snapshot.open(dir, { durable: false }).save({
      length: 4 * 4096,
      edits: [{ page: 0, data: makePage(1) }],
      comment: "seed",
    });

    for (let round = 0; round < 4; round++) {
      const child = spawn(process.execPath, [workerCrash, dir, "false"]);
      // Let it make some progress, then SIGKILL (no cleanup, no atexit).
      await sleep(30 + round * 20);
      child.kill("SIGKILL");
      await new Promise((res) => child.on("exit", res));
    }

    // The stale lock is detected via the dead owner pid and stolen on open.
    const repo = Snapshot.open(dir, { durable: false });
    const versions = repo.listVersions();
    assert.ok(versions.length >= 1, "at least one committed version survived");
    assert.ok(versions.some((v) => v.id === seed.id), "the seeded version survived");
    for (const v of versions) {
      // Every visible record is a complete, verifiable version.
      assert.equal(repo.verify(v.id).ok, true, `version ${v.id} should verify`);
    }
    // Saving and collecting still work after the crashes.
    const more = repo.save({
      fromVersionId: versions[versions.length - 1].id,
      length: 4 * 4096,
      edits: [{ page: 0, data: makePage(909090) }],
    });
    assert.equal(repo.verify(more.id).ok, true);
    repo.gc();
    // Gc clears every orphan, including any temp leftovers.
    const after = readdirSync(join(dir, "objects")).filter((n) => n.includes(".tmp-"));
    assert.equal(after.length, 0);

    const out = join(base, "crash.img");
    repo.restore(more.id, out);
    assert.equal(existsSync(out), true);
    assert.equal(readFileSync(out).length, more.length);
  });

  test("durable mode survives an immediate reopen (fsync path smoke)", () => {
    const dir = join(base, "crash-durable");
    const repo = Snapshot.open(dir, { durable: true });
    const v = repo.save({
      length: 4096,
      edits: [{ page: 0, data: makePage(55) }],
    });
    const reopened = Snapshot.open(dir, { durable: true });
    assert.equal(reopened.verify(v.id).ok, true);
    assert.deepEqual(reopened.readPage(v.id, 0), makePage(55));
  });
});
