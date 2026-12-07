// worker-restore-meter.ts — the second upper-bound measurement.
//
// Opens an existing repository in a FRESH process, verifies and restores the
// requested version, then prints one JSON line:
//   { bytesRead, restoredPath }
// bytesRead is exactly what the storage layer was asked to read (object data
// + index tables + hash sidecars + version records). OS cache hits count the
// same as misses because every read call is metered.
import { Snapshot } from "../../src/repo.ts";

const [, , repoDir, versionId, outPath] = process.argv;
const repo = Snapshot.open(repoDir, { durable: false });
const result = repo.verify(versionId);
if (!result.ok) {
  process.stderr.write(`verify failed: ${JSON.stringify(result.issues)}\n`);
  process.exit(1);
}
repo.restore(versionId, outPath);
process.stdout.write(JSON.stringify({
  bytesRead: repo.storage.bytesRead,
  restoredPath: outPath,
}) + "\n");
