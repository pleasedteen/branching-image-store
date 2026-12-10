// helpers-dr.ts — shared scaffolding for the incremental-DR contract and the
// single acceptance command (tests/acceptance-dr.ts) and tests/dr.test.ts.
//
// The canonical history (matching the task statement exactly):
//   - fixed base draft: 1024 pairwise-distinct non-zero 4 KiB pages;
//   - two processes (branches A and B) run concurrently;
//   - each branch forks 32 times from the fixed base; every step replaces
//     exactly one page with a fresh distinct non-zero page and deletes the
//     branch's previous tip (round 1 deletes the shared base record);
//   - the complete append log must stay at or below 1 MiB.
import { spawn, type ChildProcess } from "node:child_process";
import {
  mkdtempSync, mkdirSync, rmSync, statSync, existsSync, readFileSync, writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join, dirname } from "node:path";
import { fileURLToPath } from "node:url";
import assert from "node:assert/strict";
import { Snapshot, PAGE_SIZE } from "../src/repo.ts";
import {
  DrBase, DrJournal, readRecordsFromPath, replayHistory, loadCheckpoint,
  type DrRecord, type RawFrame, type BaseManifest, type ReplayResult,
} from "../src/dr.ts";
import { makePage } from "./helpers.ts";

const here = dirname(fileURLToPath(import.meta.url));
export const workersDir = join(here, "workers");
export const branchWorker = join(workersDir, "worker-dr-branch.ts");
export const receiveWorker = join(workersDir, "worker-dr-receive.ts");
export const drCli = join(here, "..", "src", "dr-cli.ts");

export const DR_BASE_PAGES = 1024;
export const DR_FORKS = 32;
export const DR_LOG_LIMIT = 1024 * 1024; // 1 MiB
export const DR_ACCEPT_TIME_LIMIT_MS = 80_000;
export type Branch = "A" | "B";
export const BRANCHES: Branch[] = ["A", "B"];

// ---------------------------------------------------------------------------
// Deterministic page / slot scheme (all seeds disjoint -> all pages distinct
// and non-zero by makePage's construction).
// ---------------------------------------------------------------------------
export function baseSeed(page: number): number {
  return page; // 0..1023
}
export function branchSeed(branch: Branch, k: number): number {
  return branch === "A" ? 10_000_000 + k : 20_000_000 + k; // k 1..32
}
export function branchPage(branch: Branch, k: number, pages: number = DR_BASE_PAGES): number {
  // Strides coprime with 1024 (97 and 89 are odd and not divisible by 2), so
  // the 32 slots of one branch are pairwise distinct; B starts in the second
  // 512-page leaf region of the radix tree.
  const stride = branch === "A" ? 97 : 89;
  const offset = branch === "A" ? 0 : 512;
  return (offset + k * stride) % pages;
}

/** Independent oracle: the exact final 1024-page image of one branch after
 *  applying its 32 single-page replacements in order onto the fixed base. */
export function expectedBranchImage(branch: Branch, forks: number = DR_FORKS): Buffer {
  const image = Buffer.alloc(DR_BASE_PAGES * PAGE_SIZE);
  for (let p = 0; p < DR_BASE_PAGES; p++) {
    makePage(baseSeed(p)).copy(image, p * PAGE_SIZE);
  }
  for (let k = 1; k <= forks; k++) {
    makePage(branchSeed(branch, k)).copy(image, branchPage(branch, k) * PAGE_SIZE);
  }
  return image;
}

export function expectedBaseImage(): Buffer {
  const image = Buffer.alloc(DR_BASE_PAGES * PAGE_SIZE);
  for (let p = 0; p < DR_BASE_PAGES; p++) makePage(baseSeed(p)).copy(image, p * PAGE_SIZE);
  return image;
}

/** Enforce the task's data contract: the 1024 base pages are pairwise distinct
 *  and non-zero, and all 64 replacement pages are distinct, non-zero and
 *  disjoint from every base page and from each other. */
export function assertCanonicalPageUniqueness(w: DrWorld, records: DrRecord[]): void {
  const { image } = DrBase.load(w.baseDir);
  assert.equal(image.length, DR_BASE_PAGES * PAGE_SIZE);
  const baseHashes = new Set<string>();
  const zero = Buffer.alloc(PAGE_SIZE);
  for (let p = 0; p < DR_BASE_PAGES; p++) {
    const page = image.subarray(p * PAGE_SIZE, (p + 1) * PAGE_SIZE);
    assert.equal(page.equals(zero), false, `base logical page ${p} must be non-zero`);
    const hex = page.toString("hex");
    assert.equal(baseHashes.has(hex), false, `base page ${p} duplicates another base page`);
    baseHashes.add(hex);
  }
  const replacementHashes = new Set<string>();
  let saveCount = 0;
  for (const r of records) {
    if (r.kind !== "save") continue;
    saveCount += 1;
    assert.equal(r.edits.length, 1, "canonical history replaces exactly one page per fork");
    for (const e of r.edits) {
      assert.equal(e.data.length, PAGE_SIZE);
      assert.equal(e.data.equals(zero), false, `replacement at seq ${r.seq} must be non-zero`);
      const hex = e.data.toString("hex");
      assert.equal(baseHashes.has(hex), false, `replacement seq ${r.seq} collides with a base page`);
      assert.equal(replacementHashes.has(hex), false, `replacement seq ${r.seq} duplicates another replacement`);
      replacementHashes.add(hex);
    }
  }
  assert.equal(baseHashes.size, DR_BASE_PAGES);
  assert.equal(saveCount, BRANCHES.length * DR_FORKS);
  assert.equal(replacementHashes.size, BRANCHES.length * DR_FORKS);
}

// ---------------------------------------------------------------------------
// Workdir layout
// ---------------------------------------------------------------------------
export interface DrWorld {
  root: string;
  sourceRepo: string;
  baseDir: string;
  drDir: string;
  logPath: string;
  base: BaseManifest;
  baseId: string;
}

export function createDrWorld(root?: string): DrWorld {
  const wroot = root ?? mkdtempSync(join(tmpdir(), "disk-snap-dr-"));
  mkdirSync(wroot, { recursive: true });
  const sourceRepo = join(wroot, "source-repo");
  const baseDir = join(wroot, "dr-base");
  const drDir = join(wroot, "dr-log");
  mkdirSync(drDir, { recursive: true });

  // Build the source repository's fixed base version (1024 distinct pages in
  // one save) and freeze the one fixed base copy.
  const repo = Snapshot.open(sourceRepo, { durable: false });
  const edits = [];
  for (let p = 0; p < DR_BASE_PAGES; p++) {
    edits.push({ page: p, data: makePage(baseSeed(p)) });
  }
  const baseInfo = repo.save({
    length: DR_BASE_PAGES * PAGE_SIZE,
    edits,
    comment: "base1024",
  });
  const base = DrBase.freezeFromVersion(repo, baseInfo.id, baseDir);
  return {
    root: wroot, sourceRepo, baseDir, drDir,
    logPath: join(drDir, "log.bin"), base, baseId: baseInfo.id,
  };
}

// ---------------------------------------------------------------------------
// Child-process JSON line plumbing
// ---------------------------------------------------------------------------
export interface JsonWorker {
  child: ChildProcess;
  lines: any[];
  stderrText: () => string;
  done: Promise<{ code: number | null; signal: string | null }>;
}

export function spawnJsonWorker(script: string, args: string[], onLine?: (obj: any, raw: string) => void): JsonWorker {
  const child = spawn(process.execPath, [script, ...args], { stdio: ["ignore", "pipe", "pipe"] });
  const lines: any[] = [];
  let stderr = "";
  let stdoutBuf = "";
  child.stdout?.setEncoding("utf8");
  child.stdout?.on("data", (d: string) => {
    stdoutBuf += d;
    let nl: number;
    while ((nl = stdoutBuf.indexOf("\n")) >= 0) {
      const raw = stdoutBuf.slice(0, nl).trim();
      stdoutBuf = stdoutBuf.slice(nl + 1);
      if (!raw) continue;
      let obj: any = null;
      try { obj = JSON.parse(raw); } catch { obj = { raw }; }
      lines.push(obj);
      onLine?.(obj, raw);
    }
  });
  child.stderr?.setEncoding("utf8");
  child.stderr?.on("data", (d: string) => { stderr += d; });
  const done = new Promise<{ code: number | null; signal: string | null }>((resolve) => {
    child.on("exit", (code, signal) => resolve({ code, signal }));
  });
  return { child, lines, stderrText: () => stderr, done };
}

export function sleep(ms: number): Promise<void> {
  return new Promise((res) => setTimeout(res, ms));
}

export interface BranchOpEvent {
  event: "op";
  op: "save" | "delete";
  branch: Branch;
  round: number;
  seq: number;
  offset: number;
  versionId: string;
  parentId?: string | null;
  page?: number;
}

/** Launch both branch processes concurrently and wait for both to succeed. */
export async function runBranchWorkers(w: DrWorld, rounds: number = DR_FORKS): Promise<BranchOpEvent[]> {
  const barrierDir = join(w.root, "barrier");
  const workers = BRANCHES.map((b) =>
    spawnJsonWorker(branchWorker, [w.drDir, w.sourceRepo, b, String(rounds), w.baseDir, barrierDir]));
  const exits = await Promise.all(workers.map((x) => x.done));
  for (let i = 0; i < workers.length; i++) {
    const ex = exits[i];
    assert.equal(ex.code, 0, `branch worker ${BRANCHES[i]} exited ${JSON.stringify(ex)}: ${workers[i].stderrText()}`);
  }
  const events: BranchOpEvent[] = [];
  for (const wk of workers) {
    for (const line of wk.lines) {
      if (line?.event === "op") events.push(line as BranchOpEvent);
    }
  }
  return events;
}

// ---------------------------------------------------------------------------
// Pure state oracle over the journal
// ---------------------------------------------------------------------------
/** Ids of versions visible after applying records with seq <= uptoSeq. */
export function prefixIds(records: DrRecord[], uptoSeq: number): Set<string> {
  const present = new Set<string>();
  for (const r of records) {
    if (r.seq > uptoSeq) break;
    if (r.kind === "save") present.add(r.id);
    else present.delete(r.id);
  }
  return present;
}

/** Full state oracle at a position: the fixed base version is present at
 *  position 0 and journal delete frames (including the shared-base deletes)
 *  remove it as the stream advances. */
export function stateIdsAt(records: DrRecord[], uptoSeq: number, baseId: string): Set<string> {
  const present = new Set<string>([baseId]);
  for (const r of records) {
    if (r.seq > uptoSeq) break;
    if (r.kind === "save") present.add(r.id);
    else present.delete(r.id);
  }
  return present;
}

/** Id of the last save record of one branch (its surviving tip at full log). */
export function finalTipId(records: DrRecord[], branch: Branch): string {
  let tip: string | null = null;
  for (const r of records) {
    if (r.kind === "save" && r.comment.startsWith(branch)) tip = r.id;
  }
  assert.ok(tip, `no tip for branch ${branch}`);
  return tip!;
}

export function assertSameIdSet(actual: Set<string>, expected: Set<string>, message: string): void {
  const a = [...actual].sort();
  const e = [...expected].sort();
  assert.deepEqual(a, e, message);
}

/** Whole-image comparison via memcmp (Buffer.equals); on mismatch report the
 *  differing logical pages instead of letting a deep-equality diff format a
 *  multi-MiB Buffer. */
export function assertImageEquals(actual: Buffer, expected: Buffer, label: string): void {
  assert.equal(actual.length, expected.length, `${label}: image length`);
  if (actual.equals(expected)) return;
  const pageCount = Math.ceil(expected.length / PAGE_SIZE);
  const diffPages: number[] = [];
  for (let p = 0; p < pageCount; p++) {
    const s = p * PAGE_SIZE;
    if (!actual.subarray(s, s + PAGE_SIZE).equals(expected.subarray(s, s + PAGE_SIZE))) {
      diffPages.push(p);
    }
  }
  assert.fail(`${label}: images differ in ${diffPages.length} logical page(s); ` +
    `first differing pages: ${diffPages.slice(0, 24).join(",")}`);
}

// ---------------------------------------------------------------------------
// Journal contract checks
// ---------------------------------------------------------------------------
export interface JournalContract {
  records: DrRecord[];
  frames: RawFrame[];
  logBytes: number;
  events: BranchOpEvent[];
}

export function inspectJournal(w: DrWorld, events: BranchOpEvent[]): JournalContract {
  const journal = new DrJournal(w.drDir);
  const frames = journal.frames();
  const records = readRecordsFromPath(w.logPath);
  const logBytes = statSync(w.logPath).size;

  // 64 saves + 64 deletes = 128 frames for the canonical history.
  assert.equal(frames.length, events.length,
    `frame count ${frames.length} != op events ${events.length}`);
  assert.equal(records.length, events.length);

  // Seqs are exactly 1..N and positions are monotonic frame ends.
  frames.forEach((f, i) => {
    assert.equal(f.seq, i + 1, `seq at frame ${i}`);
    assert.equal(f.end - f.start, 22 + (f.payload.length), `frame length at ${f.seq}`);
  });
  for (let i = 1; i < frames.length; i++) {
    assert.ok(frames[i].end > frames[i - 1].end, "frame offsets must be strictly monotonic");
  }

  // Every successful producer result points at the exact durable frame.
  const bySeq = new Map<number, RawFrame>();
  for (const f of frames) bySeq.set(f.seq, f);
  const seenSeqs = new Set<number>();
  for (const ev of events) {
    assert.ok(!seenSeqs.has(ev.seq), `duplicate returned seq ${ev.seq}`);
    seenSeqs.add(ev.seq);
    const f = bySeq.get(ev.seq);
    assert.ok(f, `event seq ${ev.seq} has no frame`);
    assert.equal(ev.offset, f!.end, `returned offset for seq ${ev.seq} must equal frame end`);
  }
  assert.equal(seenSeqs.size, frames.length);

  // Per-branch parent chains as observed by the producing processes.
  for (const b of BRANCHES) {
    const saves = events.filter((e) => e.branch === b && e.op === "save").sort((x, y) => x.round - y.round);
    assert.equal(saves.length, DR_FORKS);
    let expectedParent = w.baseId;
    for (const ev of saves) {
      assert.equal(ev.parentId, expectedParent, `branch ${b} round ${ev.round} parent chain`);
      expectedParent = ev.versionId;
    }
  }

  // Both branches genuinely contributed records to the same interleaved log.
  const eventBranches = new Set(events.map((e) => e.branch));
  assert.deepEqual([...eventBranches].sort(), ["A", "B"]);

  assert.ok(logBytes <= DR_LOG_LIMIT,
    `incremental log ${logBytes} B exceeds 1 MiB cap ${DR_LOG_LIMIT}`);
  return { records, frames, logBytes, events };
}

// ---------------------------------------------------------------------------
// Fresh-empty-repository replay probes at confirmed positions
// ---------------------------------------------------------------------------
export function replayProbe(w: DrWorld, seq: number, label?: string): ReplayResult {
  const out = join(w.root, `replay-${label ?? seq}`);
  rmSync(out, { recursive: true, force: true });
  const result = replayHistory({
    baseDir: w.baseDir,
    logPath: w.logPath,
    outRepoDir: out,
    seq,
    durable: false,
  });
  const all = readRecordsFromPath(w.logPath);
  const expected = stateIdsAt(all, seq, w.baseId);
  const repoIds = new Set(result.repo.listVersions().map((v) => v.id));
  assertSameIdSet(repoIds, expected, `replay at position ${seq}: visible version set`);

  // Every surviving save record reconstructs its exact identity, edges,
  // metadata and the pages it changed.
  for (const rec of result.applied) {
    if (rec.kind !== "save") continue;
    if (!repoIds.has(rec.id)) continue;
    const v = result.repo.getVersion(rec.id);
    assert.equal(v.id, rec.id);
    assert.equal(v.parentId, rec.parentId, `position ${seq}: parent of ${rec.id}`);
    assert.equal(v.length, rec.length);
    assert.equal(v.levels, rec.levels);
    assert.equal(v.comment, rec.comment.slice(0, 16));
    for (const edit of rec.edits) {
      assert.deepEqual(
        result.repo.readPage(rec.id, edit.page),
        edit.data,
        `position ${seq}: page ${edit.page} of ${rec.id}`,
      );
    }
    const verify = result.repo.verify(rec.id);
    assert.equal(verify.ok, true, `position ${seq}: verify ${rec.id}: ${verify.issues.map((i) => i.detail).join(";")}`);
  }
  return result;
}

/** Full-image comparison of both branch tips in a fully replayed repo. */
export function verifyFinalImages(w: DrWorld, repoDir: string, records: DrRecord[]): void {
  const repo = Snapshot.open(repoDir, { durable: false });
  const ids = new Set(repo.listVersions().map((v) => v.id));
  assert.equal(ids.size, BRANCHES.length, "final history retains exactly the two branch tips");
  for (const b of BRANCHES) {
    const tip = finalTipId(records, b);
    assert.ok(ids.has(tip), `branch ${b} tip ${tip} present`);
    assert.equal(repo.verify(tip).ok, true);
    const outImg = join(w.root, `final-${b}.img`);
    rmSync(outImg, { force: true });
    repo.restore(tip, outImg);
    const img = readFileSync(outImg);
    assert.equal(img.length, DR_BASE_PAGES * PAGE_SIZE);
    assertImageEquals(img, expectedBranchImage(b), `branch ${b} final image`);
  }
}

// ---------------------------------------------------------------------------
// Segmented receiver crash + restart resend + idempotent full re-delivery
// ---------------------------------------------------------------------------
export interface CrashReport {
  targetSeq: number;
  checkpointAfterCrash: { seq: number; offset: number } | null;
  finalIds: string[];
}

export async function runCrashResume(w: DrWorld, halfSeq?: number): Promise<CrashReport> {
  const crashRepo = join(w.root, "recv-crash");
  rmSync(crashRepo, { recursive: true, force: true });
  const records = readRecordsFromPath(w.logPath);

  // Target a large SAVE frame around the middle so a small segment size is
  // guaranteed to leave it half-received when its header first appears.
  const saves = records.filter((r): r is Extract<DrRecord, { kind: "save" }> => r.kind === "save");
  const target = halfSeq ?? saves[Math.floor(saves.length / 2)].seq;

  let halfEvent: any = null;
  const first = spawnJsonWorker(
    receiveWorker,
    [w.logPath, crashRepo, "--base-dir", w.baseDir, "--segment", "64", "--half-at-seq", String(target)],
    (obj) => { if (obj?.event === "half") halfEvent = obj; },
  );
  const deadline = Date.now() + 30_000;
  while (!halfEvent && Date.now() < deadline) await sleep(20);
  if (!halfEvent) {
    first.child.kill("SIGKILL");
    await first.done;
    throw new Error(`receiver never announced the half frame: ${first.stderrText()}`);
  }
  assert.equal(halfEvent.seq, target);
  assert.ok(halfEvent.have < halfEvent.need, "announced frame must be only partially received");

  // The receiver is blocked inside the half-frame hook; force-kill it.
  first.child.kill("SIGKILL");
  const exit1 = await first.done;
  assert.equal(exit1.signal, "SIGKILL", `receiver should die from SIGKILL, got ${JSON.stringify(exit1)}`);

  // After the kill: checkpoint is at the previous complete position and the
  // published replica shows exactly that prefix.
  const cp1 = loadCheckpoint(crashRepo);
  assert.ok(cp1, "receiver must have persisted a checkpoint");
  assert.equal(cp1!.seq, target - 1, "checkpoint must not advance over a half frame");
  const crashed = Snapshot.open(crashRepo, { durable: false });
  assertSameIdSet(
    new Set(crashed.listVersions().map((v) => v.id)),
    stateIdsAt(records, target - 1, w.baseId),
    "killed receiver must only expose the previous complete position",
  );
  for (const v of crashed.listVersions()) {
    assert.equal(crashed.verify(v.id).ok, true, `crashed replica version ${v.id} must verify`);
  }

  // Restart and resend from the EARLIER confirmed position (one frame of
  // overlap) with a different segment size; apply must be idempotent.
  const second = spawnJsonWorker(receiveWorker, [
    w.logPath, crashRepo, "--base-dir", w.baseDir,
    "--from-seq", String(cp1!.seq), "--segment", "257",
  ]);
  const exit2 = await second.done;
  assert.equal(exit2.code, 0, `restarted receiver failed: ${second.stderrText()}`);
  assert.ok(second.lines.some((l) => l?.event === "done"), "restarted receiver must report done");
  const cp2 = loadCheckpoint(crashRepo);
  assert.equal(cp2!.seq, records[records.length - 1].seq);

  const fullIds = stateIdsAt(records, Number.MAX_SAFE_INTEGER, w.baseId);
  const resumed = Snapshot.open(crashRepo, { durable: false });
  assertSameIdSet(
    new Set(resumed.listVersions().map((v) => v.id)),
    fullIds,
    "resumed receiver must publish the complete history",
  );
  assert.equal(resumed.listVersions().length, BRANCHES.length, "exactly the two branch tips");
  for (const v of resumed.listVersions()) assert.equal(resumed.verify(v.id).ok, true);
  for (const b of BRANCHES) {
    const tip = finalTipId(records, b);
    const outImg = join(w.root, `crash-${b}.img`);
    rmSync(outImg, { force: true });
    resumed.restore(tip, outImg);
    assertImageEquals(readFileSync(outImg), expectedBranchImage(b), `crash/resume branch ${b} image`);
  }

  // A complete reception into a BRAND-NEW receiver (same fixed base + full log,
  // large segments) must converge to the identical state: nothing missing and
  // no duplicate version files.
  const fullRepo = join(w.root, "recv-full");
  rmSync(fullRepo, { recursive: true, force: true });
  const third = spawnJsonWorker(receiveWorker, [
    w.logPath, fullRepo, "--base-dir", w.baseDir, "--segment", "4096",
  ]);
  const exit3 = await third.done;
  assert.equal(exit3.code, 0, `fresh full receiver failed: ${third.stderrText()}`);
  const fullReplica = Snapshot.open(fullRepo, { durable: false });
  assert.equal(fullReplica.listVersions().length, BRANCHES.length, "full reception keeps exactly two tips");
  assertSameIdSet(
    new Set(fullReplica.listVersions().map((v) => v.id)),
    fullIds,
    "fresh full reception must publish the complete history",
  );
  for (const v of fullReplica.listVersions()) assert.equal(fullReplica.verify(v.id).ok, true);

  // Re-deliver just the final position to the already-published crash replica:
  // the last frame is a delete of a superseded tip; idempotent application must
  // leave the published set unchanged (no duplicate publication).
  const lastSeq = records[records.length - 1].seq;
  const fourth = spawnJsonWorker(receiveWorker, [
    w.logPath, crashRepo, "--base-dir", w.baseDir, "--from-seq", String(lastSeq), "--segment", "128",
  ]);
  const exit4 = await fourth.done;
  assert.equal(exit4.code, 0, `tail re-delivery failed: ${fourth.stderrText()}`);
  const again = Snapshot.open(crashRepo, { durable: false });
  assert.equal(again.listVersions().length, BRANCHES.length, "tail re-delivery must not republish duplicates");
  assertSameIdSet(new Set(again.listVersions().map((v) => v.id)), fullIds, "id set after tail re-delivery");

  return { targetSeq: target, checkpointAfterCrash: cp1, finalIds: [...fullIds] };
}

// ---------------------------------------------------------------------------
// End-to-end acceptance flow (also the single command's implementation)
// ---------------------------------------------------------------------------
export interface AcceptanceReport {
  root: string;
  logBytes: number;
  logLimit: number;
  opEvents: number;
  probes: number[];
  crash: CrashReport;
  elapsedMs: number;
  phaseMs: Record<string, number>;
}

export async function runAcceptance(log: (msg: string) => void = console.log): Promise<AcceptanceReport> {
  const started = Date.now();
  const phaseMs: Record<string, number> = {};
  const mark = (name: string, t: number): void => { phaseMs[name] = Date.now() - t; };

  const root = process.env.DR_ACCEPT_DIR?.trim() || mkdtempSync(join(tmpdir(), "disk-snap-accept-"));
  log(`[accept] 工作目录: ${root}`);

  let t = Date.now();
  const w = createDrWorld(root);
  mark("base", t);
  log(`[accept] 固定底份已冻结: ${w.baseDir} (base version ${w.baseId}, ` +
    `${DR_BASE_PAGES} 页, sha256=${w.base.sha256.slice(0, 16)}…)`);
  assert.equal(statSync(join(w.baseDir, "base.img")).size, DR_BASE_PAGES * PAGE_SIZE);

  t = Date.now();
  const events = await runBranchWorkers(w, DR_FORKS);
  mark("concurrent-history", t);
  log(`[accept] 两个进程并发完成 ${DR_FORKS} 轮分叉+删除，共 ${events.length} 次成功操作（每次返回位置）`);

  t = Date.now();
  const contract = inspectJournal(w, events);
  mark("journal-check", t);
  assertCanonicalPageUniqueness(w, contract.records);
  const kib = (contract.logBytes / 1024).toFixed(1);
  log(`[accept] 增量日志: ${w.logPath} = ${contract.logBytes} B (${kib} KiB)，上限 1048576 B (1 MiB)`);
  assert.ok(contract.logBytes <= DR_LOG_LIMIT);

  // Simulate the source repository being reclaimed: after this point recovery
  // may use ONLY the fixed base copy and the append log.
  t = Date.now();
  rmSync(w.sourceRepo, { recursive: true, force: true });
  assert.equal(existsSync(w.sourceRepo), false, "source repository must be gone after simulated reclaim");
  mark("reclaim-source", t);
  log(`[accept] 源库已回收（rm -rf ${w.sourceRepo}）；此后仅依赖底份 + 追加日志`);

  // Fresh-empty-repo replay at every chosen confirmed position.
  t = Date.now();
  const probeSeqs = [0, 1, 32, 64, 96, contract.records[contract.records.length - 1].seq];
  const probeLabels = ["base", "p1", "p32", "p64", "p96", "final"];
  for (let i = 0; i < probeSeqs.length; i++) {
    replayProbe(w, probeSeqs[i], probeLabels[i]);
    log(`[accept] 空仓库重放位置 seq=${probeSeqs[i]} (${probeLabels[i]}) 通过：版本号/父子/变更页一致`);
  }
  // Base-only position restores the exact fixed draft image.
  const baseOnly = replayProbe(w, 0, "base-check");
  const baseOut = join(w.root, "base-restored.img");
  rmSync(baseOut, { force: true });
  baseOnly.repo.restore(w.baseId, baseOut);
  assertImageEquals(readFileSync(baseOut), expectedBaseImage(), "restored fixed base image");
  // Final position: both branch tips full images vs independent oracle.
  verifyFinalImages(w, join(w.root, "replay-final"), contract.records);
  mark("replay-probes", t);
  log(`[accept] 末位两个分支镜像（各 ${DR_BASE_PAGES} 页全量）与确定性预言逐字节一致`);

  // Exercise the shipped CLI replay surface once against a brand-new repo.
  t = Date.now();
  const { spawnSync } = await import("node:child_process");
  const cliOut = join(w.root, "cli-replay");
  rmSync(cliOut, { recursive: true, force: true });
  const cliRun = spawnSync(process.execPath, [
    drCli, "replay", "--base", w.baseDir, "--log", w.logPath, "--out", cliOut, "--seq", "128",
  ], { encoding: "utf8" });
  assert.equal(cliRun.status, 0, `dr-cli replay failed: ${cliRun.stderr}`);
  const cliRepo = Snapshot.open(cliOut, { durable: false });
  assert.equal(cliRepo.listVersions().length, BRANCHES.length);
  mark("cli", t);
  log(`[accept] CLI 重放命令通过: node src/dr-cli.ts replay … --seq 128`);

  // Segmented receiver: half-frame kill, restart from earlier position, no
  // loss and no duplicate publication (plus a full-log re-delivery).
  t = Date.now();
  const crash = await runCrashResume(w);
  mark("crash-resume", t);
  log(`[accept] 接收端分段/强杀/续传通过：在半条 seq=${crash.targetSeq} 处 SIGKILL，` +
    `重启从 seq=${crash.checkpointAfterCrash!.seq} 的更早确认位置重送，最终仅发布 ${crash.finalIds.length} 个版本且无重复`);

  const elapsedMs = Date.now() - started;
  const report: AcceptanceReport = {
    root,
    logBytes: contract.logBytes,
    logLimit: DR_LOG_LIMIT,
    opEvents: events.length,
    probes: probeSeqs,
    crash,
    elapsedMs,
    phaseMs,
  };
  writeFileSync(join(root, "accept-report.json"), JSON.stringify(report, null, 2) + "\n");
  log(`[accept] 各阶段耗时(ms): ${JSON.stringify(phaseMs)}`);
  log(`[accept] 总耗时 ${(elapsedMs / 1000).toFixed(2)}s / 预算 ${DR_ACCEPT_TIME_LIMIT_MS / 1000}s`);
  return report;
}
