// worker-dr-receive.ts — DR receiver: pulls the append log in segments, parses
// frames incrementally and publishes each fully validated frame into a fresh
// disk-snap replica repository, advancing a durable checkpoint per record.
//
// Usage:
//   node worker-dr-receive.ts <logPath> <replicaDir>
//       [--segment BYTES]          segment size for the simulated pull (default 4096)
//       [--half-at-seq SEQ]        announce "half" when frame SEQ is only partly
//                                  buffered, then block until SIGKILL (crash test)
//       [--from-seq SEQ]           resend starting at frame SEQ (inclusive);
//                                  default: resume after the checkpoint's seq
//
// stdout JSON lines:
//   {"event":"start",...}
//   {"event":"half","seq":..,"have":..,"need":..}   (then the process hangs)
//   {"event":"done","applied":N,"lastSeq":..,"checkpoint":{...}}
import { writeSync } from "node:fs";
import { Snapshot } from "../../src/repo.ts";
import {
  FrameParser,
  FileSegmentSource,
  applyRecord,
  saveCheckpoint,
  loadCheckpoint,
  findFrameStartOffset,
  DrBase,
  DR_HEADER_LEN,
} from "../../src/dr.ts";

function emit(obj: Record<string, unknown>): void {
  writeSync(1, JSON.stringify(obj) + "\n");
}

function parseFlags(argv: string[]): { segment: number; halfAtSeq: number | null; fromSeq: number | null; baseDir: string | null } {
  let segment = 4096;
  let halfAtSeq: number | null = null;
  let fromSeq: number | null = null;
  let baseDir: string | null = null;
  for (let i = 0; i < argv.length; i++) {
    if (argv[i] === "--segment") segment = Number(argv[++i]);
    else if (argv[i] === "--half-at-seq") halfAtSeq = Number(argv[++i]);
    else if (argv[i] === "--from-seq") fromSeq = Number(argv[++i]);
    else if (argv[i] === "--base-dir") baseDir = argv[++i] ?? null;
  }
  if (!Number.isInteger(segment) || segment < 1) throw new Error("--segment must be a positive integer");
  if (halfAtSeq !== null && !Number.isInteger(halfAtSeq)) throw new Error("--half-at-seq must be integer");
  if (fromSeq !== null && !Number.isInteger(fromSeq)) throw new Error("--from-seq must be integer");
  return { segment, halfAtSeq, fromSeq, baseDir };
}

function hangForever(): never {
  const sab = new SharedArrayBuffer(4);
  const view = new Int32Array(sab);
  for (;;) Atomics.wait(view, 0, 0, 1_000);
}

async function main(): Promise<void> {
  const [, , logPath, replicaDir, ...rest] = process.argv;
  if (!logPath || !replicaDir) {
    throw new Error("usage: worker-dr-receive <logPath> <replicaDir> [flags]");
  }
  const { segment, halfAtSeq, fromSeq, baseDir } = parseFlags(rest);

  let startOffset = 0;
  let resumeSeq: number | null = fromSeq;
  if (fromSeq === null) {
    const cp = loadCheckpoint(replicaDir);
    if (cp) resumeSeq = cp.seq + 1;
  }
  if (resumeSeq !== null) {
    startOffset = findFrameStartOffset(logPath, resumeSeq);
  }

  const repo = Snapshot.open(replicaDir, { durable: false });

  // A brand-new receiver starts from the fixed base copy; the journal's first
  // save frames fork from that base version id. An existing replica (restart /
  // re-delivery) already has the base and all previously published versions.
  if (repo.listVersions().length === 0) {
    if (!baseDir) throw new Error("fresh receiver replica requires --base-dir pointing at the fixed base copy");
    const baseRec = DrBase.materialize(repo, baseDir);
    emit({ event: "base", versionId: baseRec.id, length: baseRec.length });
  }

  const parser = new FrameParser(startOffset);
  const source = new FileSegmentSource(logPath, segment, startOffset);

  emit({ event: "start", logPath, replicaDir, segment, startOffset, resumeSeq });

  let applied = 0;
  let lastSeq = 0;
  let halfAnnounced = false;

  for (;;) {
    const peek = parser.next();

    if (peek.status === "ok") {
      // Single atomic publish per complete frame: the version record rename is
      // the commit point; then the checkpoint advances. A crash between these
      // two steps only causes an idempotent re-apply on resume.
      applyRecord(repo, peek.record);
      const cp = { seq: peek.record.seq, offset: peek.record.offset, updatedAt: Date.now() };
      saveCheckpoint(replicaDir, cp);
      applied += 1;
      lastSeq = peek.record.seq;
      continue;
    }

    if (peek.status === "bad") {
      throw new Error(`receiver frame stream corrupt: ${peek.reason}`);
    }

    // need-more: the next change is only half received. Its seq is known once
    // the fixed header has arrived; the published state still ends at the
    // previous checkpoint because this frame has not been applied.
    if (halfAtSeq !== null && !halfAnnounced && peek.seq === halfAtSeq) {
      halfAnnounced = true;
      emit({ event: "half", seq: halfAtSeq, have: peek.have, need: peek.need, headerLen: DR_HEADER_LEN });
      // Block without processing more bytes; the test harness SIGKILLs us here.
      hangForever();
    }

    const chunk = source.readSegment();
    if (chunk === null) {
      if (parser.bufferedBytes !== 0) {
        throw new Error(`log ended with ${parser.bufferedBytes} unparsed bytes (half change never completed)`);
      }
      break;
    }
    parser.feed(chunk);
  }

  source.close();
  const cp = loadCheckpoint(replicaDir);
  emit({ event: "done", applied, lastSeq, checkpoint: cp });
}

main().catch((err) => {
  writeSync(2, `receiver worker failed: ${(err as Error).stack ?? (err as Error).message}\n`);
  process.exit(1);
});
