// consolidate-helpers.ts — shared fixtures for the two consolidation tests.
//
// A "bottom sheet" is a 2-page image. We fork it 1024 times, each fork
// replacing exactly one page with a fresh, distinct, non-zero page, and we
// retain every version. That is the workload from the storage-count bound.
import { spawn, spawnSync } from "node:child_process";
import { readdirSync, readFileSync, statSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { Snapshot, PAGE_SIZE } from "../src/repo.ts";
import { makePage } from "./helpers.ts";

export const BASE_PAGES = 2;
export const FORKS = 1024;
export const FILE_CAP = 64;

const here = dirname(fileURLToPath(import.meta.url));
export const workerConsolidate = join(here, "workers", "worker-consolidate.ts");

/** Deterministic page used by fork `i` (distinct from every other fork). */
export function forkPage(i: number): Buffer {
  return makePage(1_000_000 + i);
}

/** Create a fresh repository, then the base version plus `forks` forks. */
export function buildChain(repoDir: string): { ids: string[]; lastId: string } {
  const repo = Snapshot.open(repoDir, { durable: false });
  const length = BASE_PAGES * PAGE_SIZE;
  const base = repo.save({
    length,
    edits: [
      { page: 0, data: makePage(0) },
      { page: 1, data: makePage(1) },
    ],
    comment: "base",
  });
  const ids = [base.id];
  let parent = base.id;
  for (let i = 1; i <= FORKS; i++) {
    const v = repo.save({
      fromVersionId: parent,
      length,
      edits: [{ page: i % BASE_PAGES, data: forkPage(i) }],
      comment: `f${i}`,
    });
    ids.push(v.id);
    parent = v.id;
  }
  return { ids, lastId: parent };
}

/**
 * Recursively count every file entry under `root` (each symlink counts as one
 * item; directories themselves are not counted). This is the exact counting
 * rule of the file-count bound.
 */
export function countEntries(root: string): { files: number; dirs: number } {
  let files = 0;
  let dirs = 0;
  const walk = (dir: string): void => {
    for (const name of readdirSync(dir)) {
      const p = join(dir, name);
      const st = statSync(p);
      if (st.isDirectory()) {
        dirs += 1;
        walk(p);
      } else {
        files += 1;
      }
    }
  };
  walk(root);
  return { files, dirs };
}

/**
 * Expected images for every version in the chain, built incrementally so the
 * whole run costs O(FORKS) page generations instead of O(FORKS^2).
 * Index 0 is the base; index i applies fork i.
 */
export function expectedImages(count = FORKS + 1): Buffer[] {
  const length = BASE_PAGES * PAGE_SIZE;
  const current = Buffer.alloc(length);
  makePage(0).copy(current, 0);
  makePage(1).copy(current, PAGE_SIZE);
  const out: Buffer[] = [Buffer.from(current)];
  for (let j = 1; j < count; j++) {
    forkPage(j).copy(current, (j % BASE_PAGES) * PAGE_SIZE);
    out.push(Buffer.from(current));
  }
  return out;
}

/** Exact expected bytes of version index `i` in the chain. */
export function expectedImage(i: number): Buffer {
  return expectedImages(i + 1)[i];
}

/** Run a CLI subcommand synchronously and return its parsed JSON-free stdout. */
export function runCli(repoDir: string, args: string[]): string {
  const cli = join(here, "..", "src", "cli.ts");
  const r = spawnSync(process.execPath, [cli, repoDir, ...args], { encoding: "utf8" });
  if (r.status !== 0) throw new Error(`cli ${args.join(" ")} failed: ${r.stderr}`);
  return r.stdout.trim();
}

export interface Spawned {
  child: ReturnType<typeof spawn>;
  paused: Promise<void>;
  done: Promise<void>;
}

/**
 * Start the consolidation worker. With pauseAfter>0 the returned `paused`
 * resolves once it has published partial work and is blocking; `done`
 * resolves when it finishes normally.
 */
export function spawnConsolidator(
  repoDir: string,
  opts: { batch: number; pauseAfter?: number },
): Spawned {
  const pauseAfter = opts.pauseAfter ?? 0;
  const child = spawn(process.execPath,
    [workerConsolidate, repoDir, String(opts.batch), String(pauseAfter), "false"],
    { stdio: ["ignore", "pipe", "pipe"] });

  let pausedResolve!: () => void;
  let doneResolve!: () => void;
  const paused = new Promise<void>((res) => { pausedResolve = res; });
  const done = new Promise<void>((res) => { doneResolve = res; });
  let buf = "";
  child.stdout!.on("data", (d) => {
    buf += d.toString();
    if (buf.includes("PAUSED")) pausedResolve();
    if (buf.includes("DONE")) doneResolve();
  });
  child.on("exit", () => { pausedResolve(); doneResolve(); });
  return { child, paused, done };
}

/** Restore a version via the CLI from a brand-new process; returns its bytes. */
export function restoreViaCli(repoDir: string, versionId: string, outPath: string): Buffer {
  runCli(repoDir, ["restore", "--version", versionId, "--out", outPath]);
  return readFileSync(outPath);
}
