// lock.ts — cross-process mutual exclusion built on atomic directory creation.
//
// mkdir(O_EXCL) is atomic on POSIX, so exactly one process wins the lock.
// The holder writes its pid/hostname; waiters can steal a lock whose owner
// process no longer exists (a process killed while holding it never cleans up).
import { mkdirSync, rmSync, writeFileSync, readFileSync } from "node:fs";
import { hostname } from "node:os";
import { join } from "node:path";

interface LockInfo {
  pid: number;
  host: string;
  startedAt: number;
}

export class LockBusy extends Error {
  constructor(message: string) {
    super(message);
    this.name = "LockBusy";
  }
}

export class RepoLock {
  private acquired = false;
  private readonly lockDir: string;
  private readonly timeoutMs: number;

  constructor(lockDir: string, timeoutMs = 30_000) {
    this.lockDir = lockDir;
    this.timeoutMs = timeoutMs;
  }

  acquire(): void {
    const infoPath = join(this.lockDir, "owner");
    const deadline = Date.now() + this.timeoutMs;
    for (;;) {
      try {
        mkdirSync(this.lockDir);
        const info: LockInfo = {
          pid: process.pid,
          host: hostname(),
          startedAt: Date.now(),
        };
        writeFileSync(infoPath, JSON.stringify(info));
        this.acquired = true;
        return;
      } catch (err: unknown) {
        const code = (err as NodeJS.ErrnoException).code;
        if (code !== "EEXIST") throw err;

        // Decide whether the existing lock is stale.
        let stale = false;
        try {
          const info = JSON.parse(readFileSync(infoPath, "utf8")) as LockInfo;
          if (info.host !== hostname()) {
            // Remote lock on a local-only repo: never steal blindly.
            stale = Date.now() - info.startedAt > this.timeoutMs * 10;
          } else if (!processAlive(info.pid)) {
            stale = true;
          }
        } catch {
          // No readable owner file: treat as stale after the timeout.
          stale = Date.now() > deadline;
        }

        if (stale) {
          rmSync(this.lockDir, { recursive: true, force: true });
          continue; // race to re-acquire
        }
        if (Date.now() > deadline) {
          throw new LockBusy(`repository locked by another process (${infoPath})`);
        }
        sleepSync(50);
      }
    }
  }

  release(): void {
    if (!this.acquired) return;
    rmSync(this.lockDir, { recursive: true, force: true });
    this.acquired = false;
  }
}

function processAlive(pid: number): boolean {
  if (pid === process.pid) return true;
  try {
    process.kill(pid, 0);
    return true;
  } catch (err: unknown) {
    const code = (err as NodeJS.ErrnoException).code;
    // EPERM means the process exists but belongs to another user.
    return code === "EPERM";
  }
}

// Deterministic, dependency-free wait (Atomics.wait on a never-notified view).
function sleepSync(ms: number): void {
  Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, ms);
}
