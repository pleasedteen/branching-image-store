// helpers.ts — deterministic data and utilities shared by the test suite.
import { readdirSync, statSync } from "node:fs";
import { join } from "node:path";
import { PAGE_SIZE } from "../src/repo.ts";

/**
 * Deterministic, zero-dependency page generator.
 * Every page derived from a distinct seed is:
 *   - non-zero in every byte (header and fill are all in 1..255);
 *   - pairwise distinct (the first 8 bytes encode the unique seed).
 * Used by both upper-bound tests so "initial pages and replacement pages are
 * all mutually distinct and non-zero" holds by construction.
 */
export function makePage(seed: number): Buffer {
  const buf = Buffer.alloc(PAGE_SIZE);
  let s = (BigInt(seed + 1) * 0x9E3779B97F4A7C15n) & 0xFFFFFFFFFFFFFFFFn;
  // 8-byte unique header, big-endian, guaranteed non-zero (s+1 != 0).
  const header = (s + 1n) & 0xFFFFFFFFFFFFFFFFn;
  buf.writeBigUInt64BE(header, 0);
  // Fill bytes with values in 1..255 so no byte — and hence no whole page —
  // can ever be zero.
  for (let i = 8; i < PAGE_SIZE; i++) {
    s = (s * 6364136223846793005n + 1442695040888963407n) & 0xFFFFFFFFFFFFFFFFn;
    buf[i] = Number((s >> 33n) & 0xFFn) % 255 + 1;
  }
  return buf;
}

/** Distinct non-zero page for (version, logicalPage) pairs. */
export function versionPage(versionIndex: number, page: number): Buffer {
  return makePage(versionIndex * 1_000_003 + page * 7 + 11);
}

/** Sum of the logical (nominal) lengths of every file under a directory. */
export function repoLogicalBytes(root: string): number {
  let total = 0;
  const walk = (dir: string): void => {
    for (const name of readdirSync(dir)) {
      const p = join(dir, name);
      const st = statSync(p);
      if (st.isDirectory()) walk(p);
      else total += st.size;
    }
  };
  walk(root);
  return total;
}

export function pageCountFor(length: number): number {
  return Math.ceil(length / PAGE_SIZE);
}

export const MIB = 1024 * 1024;
