// cli.ts — command-line interface to the local snapshot repository.
//
// Run: node src/cli.ts <repo-dir> <command> [options]
import { readFileSync, existsSync } from "node:fs";
import { resolve } from "node:path";
import { PAGE_SIZE, Snapshot, type SaveEdit, type VerifyResult } from "./repo.ts";

function usage(): never {
  process.stderr.write(`disk-snap — local disk-image snapshot repository

Usage:
  node src/cli.ts <repo> init
  node src/cli.ts <repo> save --length BYTES [--from ID] [--set PAGE=FILE]...
                              [--zero PAGE]... [--comment TEXT]
  node src/cli.ts <repo> list [--json]
  node src/cli.ts <repo> show --version ID
  node src/cli.ts <repo> verify --version ID
  node src/cli.ts <repo> restore --version ID --out FILE
  node src/cli.ts <repo> delete --version ID
  node src/cli.ts <repo> gc
  node src/cli.ts <repo> consolidate [--batch N] [--rounds N]
  node src/cli.ts <repo> stats

A blank image needs no init (open creates the layout); "init" just creates it
explicitly. --set reads a 4 KiB (or shorter, zero-padded) file. --zero clears
a logical page so it reads back as all zeros.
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
function all(flags: Map<string, string[]>, key: string): string[] {
  return flags.get(key) ?? [];
}

function makePageFromFile(file: string): Buffer {
  const raw = readFileSync(resolve(file));
  if (raw.length > PAGE_SIZE) {
    throw new Error(`${file}: page file larger than ${PAGE_SIZE} bytes`);
  }
  const buf = Buffer.alloc(PAGE_SIZE);
  raw.copy(buf);
  return buf;
}

function main(): void {
  const { positional, flags } = parseArgs(process.argv.slice(2));
  if (positional.length < 2) usage();
  const [repoDir, command] = positional;
  const durable = one(flags, "no-fsync") !== "true";
  const repo = Snapshot.open(resolve(repoDir), { durable });

  switch (command) {
    case "init":
      console.log(`initialized repository at ${resolve(repoDir)}`);
      return;

    case "save": {
      const length = Number(one(flags, "length"));
      if (!Number.isInteger(length) || length < 0) throw new Error("--length is required (bytes)");
      const edits: SaveEdit[] = [];
      for (const spec of all(flags, "set")) {
        const eq = spec.indexOf("=");
        if (eq < 0) throw new Error(`bad --set spec ${spec}, expected PAGE=FILE`);
        const page = Number(spec.slice(0, eq));
        edits.push({ page, data: makePageFromFile(spec.slice(eq + 1)) });
      }
      for (const spec of all(flags, "zero")) {
        edits.push({ page: Number(spec), data: Buffer.alloc(PAGE_SIZE) });
      }
      const info = repo.save({
        fromVersionId: one(flags, "from") ?? null,
        length,
        edits,
        comment: one(flags, "comment") ?? "",
      });
      console.log(`saved ${info.id} length=${info.length} parent=${info.parentId ?? "-"}`);
      return;
    }

    case "list": {
      const versions = repo.listVersions();
      if (one(flags, "json") === "true") {
        console.log(JSON.stringify(versions, null, 2));
        return;
      }
      if (versions.length === 0) { console.log("(no versions)"); return; }
      for (const v of versions) {
        console.log(`${v.id}  len=${v.length.toString().padStart(10)}  ` +
          `parent=${v.parentId ?? "-"}  ${v.comment}`);
      }
      return;
    }

    case "show": {
      const id = one(flags, "version");
      if (!id) throw new Error("--version required");
      const v = repo.listVersions().find((x) => x.id === id);
      if (!v) throw new Error(`version ${id} not found`);
      console.log(JSON.stringify(v, null, 2));
      return;
    }

    case "verify": {
      const id = one(flags, "version");
      if (!id) throw new Error("--version required");
      const result: VerifyResult = repo.verify(id);
      console.log(JSON.stringify(result, null, 2));
      if (!result.ok) process.exitCode = 1;
      return;
    }

    case "restore": {
      const id = one(flags, "version");
      const out = one(flags, "out");
      if (!id || !out) throw new Error("--version and --out required");
      const target = resolve(out);
      if (existsSync(target)) {
        throw new Error(`refusing to overwrite existing ${target}; delete it first`);
      }
      const r = repo.restore(id, target);
      console.log(`restored ${id} -> ${target} (${r.bytes} bytes, ${r.pages} pages)`);
      return;
    }

    case "delete": {
      const id = one(flags, "version");
      if (!id) throw new Error("--version required");
      repo.deleteVersion(id);
      console.log(`deleted ${id}`);
      return;
    }

    case "gc": {
      const r = repo.gc();
      console.log(`gc: removed ${r.deletedObjects} objects, freed ${r.freedBytes} bytes`);
      return;
    }

    case "consolidate": {
      const batch = Number(one(flags, "batch") ?? "32");
      if (!Number.isInteger(batch) || batch <= 0) throw new Error("--batch must be a positive integer");
      const rounds = one(flags, "rounds");
      if (rounds !== undefined) {
        const n = Number(rounds);
        let packed = 0;
        for (let i = 0; i < n; i++) packed += repo.consolidateBatch(batch).packed;
        console.log(`consolidated ${packed} records (${n} rounds of ${batch})`);
        return;
      }
      const r = repo.consolidateAll(batch);
      console.log(`consolidated ${r.packed} records`);
      return;
    }

    case "stats":
      console.log(JSON.stringify(repo.stats(), null, 2));
      return;

    default:
      usage();
  }
}

try {
  main();
} catch (err) {
  process.stderr.write(`error: ${(err as Error).message}\n`);
  process.exit(1);
}
