// worker-dr-branch.ts — one of the two concurrent DR producer processes.
//
// Usage:
//   node worker-dr-branch.ts <drDir> <sourceRepo> <A|B> <rounds> [baseDir]
//
// Each round performs TWO successful operations, each appending one journal
// frame and returning a recoverable position:
//   1. save a new branch tip forking the previous tip, replacing exactly one
//      logical page with a fresh distinct non-zero page;
//   2. delete this branch's previous tip (for round 1 that is the shared fixed
//      base version; the delete is idempotent because the sibling branch may
//      already have removed the same base record).
//
// Every operation emits one JSON line on stdout:
//   {"event":"op","op":"save|delete","branch":"A","round":k,"seq":..,"offset":..,"versionId":..}
import { writeSync, mkdirSync, writeFileSync, existsSync } from "node:fs";
import { Snapshot } from "../../src/repo.ts";
import { DrProducer, DrBase } from "../../src/dr.ts";
import { makePage } from "../helpers.ts";
import { branchPage, branchSeed, DR_BASE_PAGES, sleep } from "../helpers-dr.ts";

function emit(obj: Record<string, unknown>): void {
  // Synchronous write so a parent reading the pipe sees the line even if the
  // process is later SIGKILLed (this worker itself exits cleanly).
  writeSync(1, JSON.stringify(obj) + "\n");
}

/**
 * One-time start barrier for the two branches. Round 1 of BOTH branches forks
 * from the SAME fixed base version; that base record must stay readable until
 * both first saves have committed. Each worker marks its first save ready and
 * waits for the sibling's marker before performing the round-1 delete (which
 * removes the shared base record, idempotently for the second worker).
 */
async function waitForSiblingFirstSave(barrierDir: string, branch: "A" | "B"): Promise<void> {
  mkdirSync(barrierDir, { recursive: true });
  writeFileSync(`${barrierDir}/${branch}.ready`, `${process.pid}\n`);
  const sibling = branch === "A" ? "B" : "A";
  const marker = `${barrierDir}/${sibling}.ready`;
  const deadline = Date.now() + 30_000;
  while (!existsSync(marker)) {
    if (Date.now() > deadline) throw new Error(`barrier timeout waiting for ${sibling}.ready in ${barrierDir}`);
    await sleep(20);
  }
}

async function main(): Promise<void> {
  const [, , drDir, repoDir, branchText, roundsText, baseDirArg, barrierDirArg] = process.argv;
  if (!drDir || !repoDir || branchText !== "A" && branchText !== "B") {
    throw new Error("usage: worker-dr-branch <drDir> <repoDir> A|B <rounds> [baseDir] [barrierDir]");
  }
  const branch = branchText as "A" | "B";
  const rounds = Number(roundsText);
  if (!Number.isInteger(rounds) || rounds <= 0) throw new Error("rounds must be a positive integer");
  const baseDir = baseDirArg ?? `${drDir}/dr-base`;
  const barrierDir = barrierDirArg ?? undefined;

  const manifest = DrBase.load(baseDir).manifest;
  const pages = manifest.pages || DR_BASE_PAGES;
  const repo = Snapshot.open(repoDir, { durable: false });
  const producer = new DrProducer(drDir, repo, { durable: false });

  // The branch starts from the fixed base version identity stored in the
  // base manifest (the frozen 1024-page draft).
  let previousTipId = manifest.versionId;

  for (let k = 1; k <= rounds; k++) {
    const page = branchPage(branch, k, pages);
    const data = makePage(branchSeed(branch, k));
    const saved = producer.save({
      fromVersionId: previousTipId,
      length: manifest.length,
      edits: [{ page, data }],
      comment: `${branch}${k}`,
    });
    emit({
      event: "op", op: "save", branch, round: k,
      seq: saved.position.seq, offset: saved.position.offset,
      versionId: saved.info.id, parentId: saved.info.parentId, page,
    });

    // Round 1 shares the fixed base with the sibling branch: do not remove
    // that shared record until both first forks have committed.
    if (k === 1 && barrierDir) {
      await waitForSiblingFirstSave(barrierDir, branch);
    }

    const oldTipId = previousTipId;
    const delPos = producer.delete(oldTipId);
    emit({
      event: "op", op: "delete", branch, round: k,
      seq: delPos.seq, offset: delPos.offset, versionId: oldTipId,
    });

    previousTipId = saved.info.id;
  }

  emit({ event: "done", branch, rounds, finalTipId: previousTipId });
}

main().catch((err) => {
  writeSync(2, `branch worker failed: ${(err as Error).stack ?? (err as Error).message}\n`);
  process.exit(1);
});
