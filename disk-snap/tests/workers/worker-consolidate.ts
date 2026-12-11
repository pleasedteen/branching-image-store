// worker-consolidate.ts — a background consolidation process.
//
// Runs `consolidateBatch` in increments. With `pauseAfter > 0` it stops after
// that many increments, reports how much is left, and then blocks until it is
// killed. The parent uses that window to prove the repository is still fully
// usable from other processes while consolidation is only partly done.
//
// argv: repoDir batchSize pauseAfterBatches durable("true"|"false")
import { writeSync } from "node:fs";
import { Snapshot } from "../../src/repo.ts";

const [, , repoDir, batchText, pauseText, durableText] = process.argv;
const batch = Number(batchText);
const pauseAfter = Number(pauseText);
const repo = Snapshot.open(repoDir, { durable: durableText === "true" });

let rounds = 0;
for (;;) {
  const r = repo.consolidateBatch(batch);
  rounds++;
  if (r.packed === 0 && r.remaining === 0) break;
  if (pauseAfter > 0 && rounds >= pauseAfter) {
    // Partial state is on disk (at least one index publish happened), the
    // lock is already released. Announce and wait to be killed.
    writeSync(1, `PAUSED packed=${r.packed} remaining=${r.remaining}\n`);
    const sab = new Int32Array(new SharedArrayBuffer(4));
    for (;;) Atomics.wait(sab, 0, 0, 1000);
  }
}
writeSync(1, "DONE\n");
