// worker-concurrent.ts — one process hammering the repository with either
// saves or garbage collections. Spawned several at once by the concurrency
// test; the repository lock is expected to serialize them safely.
import { Snapshot } from "../../src/repo.ts";
import { makePage } from "../helpers.ts";

async function main(): Promise<void> {
  const [, , repoDir, mode, roundsText] = process.argv;
  const rounds = Number(roundsText);
  const repo = Snapshot.open(repoDir, { durable: false });

  if (mode === "save") {
    for (let i = 0; i < rounds; i++) {
      const versions = repo.listVersions();
      const parent = versions.length > 0 ? versions[versions.length - 1].id : null;
      const length = 8 * 4096;
      const page = (i + process.pid) % 8;
      repo.save({
        fromVersionId: parent,
        length,
        edits: [{ page, data: makePage(process.pid * 7919 + i * 13 + 5) }],
        comment: `p${process.pid}`,
      });
    }
    const versions = repo.listVersions();
    const last = versions[versions.length - 1];
    const r = repo.verify(last.id);
    if (!r.ok) throw new Error("saver: final version failed verification");
  } else if (mode === "gc") {
    for (let i = 0; i < rounds; i++) {
      repo.gc();
      // Yield so the scheduler can interleave the saver processes.
      await new Promise((res) => setImmediate(res));
    }
  } else {
    throw new Error(`unknown mode ${mode}`);
  }
}

main().catch((err) => {
  process.stderr.write(`worker ${process.pid} failed: ${(err as Error).message}\n`);
  process.exit(1);
});
