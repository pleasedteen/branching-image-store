#!/usr/bin/env node
// acceptance-dr.ts — the one acceptance command for the incremental DR task.
//
// Run from anywhere (paths are resolved relative to this file):
//
//   node /workspace/disk-snap/tests/acceptance-dr.ts
//   # or, inside disk-snap:  npm run accept:dr
//
// It deterministically builds the required history (1024 distinct non-zero
// base pages; two processes x 32 concurrent fork+delete steps), enforces the
// <= 1 MiB incremental-log cap, simulates source-repository reclamation,
// replays several confirmed positions into EMPTY repositories from base+log
// only, exercises segmented reception with a SIGKILL mid-frame and restart
// resend (no loss / no duplicate versions), and finishes within 80 s.
// A JSON report is written to <workdir>/accept-report.json.
import { runAcceptance, DR_ACCEPT_TIME_LIMIT_MS } from "./helpers-dr.ts";

const started = Date.now();

try {
  const report = await runAcceptance();
  const elapsed = Date.now() - started;
  console.log("");
  console.log("==================== ACCEPTANCE SUMMARY ====================");
  console.log(`workdir        : ${report.root}`);
  console.log(`incremental log: ${report.logBytes} bytes (${(report.logBytes / 1024).toFixed(1)} KiB), cap ${report.logLimit} bytes (1 MiB) -> ${report.logBytes <= report.logLimit ? "PASS" : "FAIL"}`);
  console.log(`ops recorded   : ${report.opEvents} (2 processes x 32 rounds x save+delete)`);
  console.log(`probe positions: seq ${report.probes.join(", ")} -> empty-repo replay OK`);
  console.log(`crash/resume   : half frame seq ${report.crash.targetSeq} killed; restart from seq ${report.crash.checkpointAfterCrash?.seq}; final versions=${report.crash.finalIds.length} (no dup)`);
  console.log(`elapsed        : ${(elapsed / 1000).toFixed(2)} s (budget ${DR_ACCEPT_TIME_LIMIT_MS / 1000} s) -> ${elapsed <= DR_ACCEPT_TIME_LIMIT_MS ? "PASS" : "FAIL"}`);
  console.log("============================================================");
  if (report.logBytes > report.logLimit || elapsed > DR_ACCEPT_TIME_LIMIT_MS) {
    console.error("ACCEPTANCE FAILED: numeric gate violated");
    process.exit(1);
  }
  console.log(`ACCEPTANCE PASS — replay this history in ${(elapsed / 1000).toFixed(1)}s`);
} catch (err) {
  console.error("");
  console.error("ACCEPTANCE FAILED:", (err as Error).stack ?? (err as Error).message);
  process.exit(1);
}
