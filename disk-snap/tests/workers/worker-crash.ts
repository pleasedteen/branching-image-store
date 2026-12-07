// worker-crash.ts — runs an unbounded sequence of saves until the parent
// sends SIGKILL. Every save either fully commits (a .v record appears) or is
// never visible; on reopen the repository must stay usable. The parent seeds
// an initial version itself, so being killed before the first commit is fine.
import { Snapshot } from "../../src/repo.ts";
import { makePage } from "../helpers.ts";

const [, , repoDir, durableText] = process.argv;
const repo = Snapshot.open(repoDir, { durable: durableText === "true" });
let i = 0;
for (;;) {
  const versions = repo.listVersions();
  const parent = versions.length > 0 ? versions[versions.length - 1].id : null;
  const length = 4 * 4096;
  repo.save({
    fromVersionId: parent,
    length,
    edits: [{ page: i % 4, data: makePage(i * 101 + 17) }],
    comment: `crash-${i}`,
  });
  i++;
  if (i % 25 === 0) {
    // Give the parent a window in which to deliver SIGKILL.
    Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 5);
  }
}
