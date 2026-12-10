// dr-cli.ts — command line for incremental disaster recovery.
//
//   node src/dr-cli.ts freeze-base <repoDir> <versionId> <baseDir>
//   node src/dr-cli.ts scan --log <log.bin> [--json]
//   node src/dr-cli.ts replay --base <baseDir> --log <log.bin> --out <emptyRepoDir>
//                            [--seq N] [--durable]
//
// `replay` rebuilds any confirmed position from ONLY the fixed base copy and
// the append-only journal into an empty disk-snap repository.
import { resolve } from "node:path";
import { Snapshot } from "./repo.ts";
import { DrBase, replayHistory, readRecordsFromPath } from "./dr.ts";

function usage(): never {
  process.stderr.write(`disk-snap-dr — incremental disaster recovery

Usage:
  node src/dr-cli.ts freeze-base <repoDir> <versionId> <baseDir>
  node src/dr-cli.ts scan --log <log.bin> [--json]
  node src/dr-cli.ts replay --base <baseDir> --log <log.bin> --out <repoDir>
                             [--seq N] [--durable]
`);
  process.exit(2);
}

interface Args {
  positional: string[];
  flags: Map<string, string[]>;
}

function parseArgs(argv: string[]): Args {
  const positional: string[] = [];
  const flags = new Map<string, string[]>();
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (a.startsWith("--")) {
      const key = a.slice(2);
      const next = argv[i + 1];
      if (next === undefined || next.startsWith("--")) {
        flags.set(key, [...(flags.get(key) ?? []), "true"]);
      } else {
        flags.set(key, [...(flags.get(key) ?? []), next]);
        i++;
      }
    } else {
      positional.push(a);
    }
  }
  return { positional, flags };
}

function one(flags: Map<string, string[]>, key: string): string | undefined {
  return flags.get(key)?.[0];
}

function main(): void {
  const { positional, flags } = parseArgs(process.argv.slice(2));
  const command = positional[0];

  if (command === "freeze-base") {
    const [, repoDir, versionId, baseDir] = positional;
    if (!repoDir || !versionId || !baseDir) usage();
    const repo = Snapshot.open(resolve(repoDir), { durable: false });
    const manifest = DrBase.freezeFromVersion(repo, versionId, resolve(baseDir));
    console.log(`froze base version ${manifest.versionId} -> ${resolve(baseDir)} ` +
      `(${manifest.pages} pages, ${manifest.length} bytes, sha256 ${manifest.sha256.slice(0, 16)}…)`);
    return;
  }

  if (command === "scan") {
    const logFlag = one(flags, "log");
    if (!logFlag) usage();
    const logPath = resolve(logFlag);
    const records = readRecordsFromPath(logPath);
    if (one(flags, "json") === "true") {
      console.log(JSON.stringify(records.map((r) => ({
        seq: r.seq, offset: r.offset, kind: r.kind,
        id: r.kind === "save" ? r.id : r.id,
        parentId: r.kind === "save" ? r.parentId : undefined,
        comment: r.kind === "save" ? r.comment : undefined,
        edits: r.kind === "save" ? r.edits.length : undefined,
      })), null, 2));
      return;
    }
    for (const r of records) {
      if (r.kind === "save") {
        console.log(`#${r.seq.toString().padStart(4)} @${r.offset.toString().padStart(8)} SAVE   ` +
          `${r.id} parent=${r.parentId ?? "-"} len=${r.length} edits=${r.edits.length} ${r.comment}`);
      } else {
        console.log(`#${r.seq.toString().padStart(4)} @${r.offset.toString().padStart(8)} DELETE ${r.id}`);
      }
    }
    console.log(`\n${records.length} record(s), log=${logPath}`);
    return;
  }

  if (command === "replay") {
    const baseDir = one(flags, "base");
    const logPath = one(flags, "log");
    const outDir = one(flags, "out");
    if (!baseDir || !logPath || !outDir) usage();
    const seqText = one(flags, "seq");
    const seq = seqText === undefined ? undefined : Number(seqText);
    if (seq !== undefined && (!Number.isInteger(seq) || seq < 0)) {
      throw new Error("--seq must be a non-negative integer (0 = fixed base only)");
    }
    const result = replayHistory({
      baseDir: resolve(baseDir),
      logPath: resolve(logPath),
      outRepoDir: resolve(outDir),
      seq,
      durable: one(flags, "durable") === "true",
    });
    const versions = result.repo.listVersions().map((v) => ({
      id: v.id, parentId: v.parentId, length: v.length, levels: v.levels, comment: v.comment,
    }));
    console.log(JSON.stringify({
      out: resolve(outDir),
      stopSeq: result.stopSeq,
      appliedRecords: result.applied.length,
      baseVersionId: result.base.versionId,
      versions,
    }, null, 2));
    return;
  }

  usage();
}

try {
  main();
} catch (err) {
  process.stderr.write(`dr-cli error: ${(err as Error).message}\n`);
  process.exit(1);
}
