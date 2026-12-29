// Author: Animesh Kumar Dubey

/** Helpers for append-only JSON Lines files that must survive a write cut off in the middle. */
import { ftruncateSync, fstatSync, readSync, writeFileSync, writeSync } from 'node:fs';

/** Bytes `from` to `to` of an open file (fewer when the file ends earlier). */
export function readRange(fd: number, from: number, to: number): Buffer {
  const buf = Buffer.alloc(Math.max(0, to - from));
  let done = 0;
  while (done < buf.length) {
    const n = readSync(fd, buf, done, Math.min(buf.length - done, 1 << 30), from + done);
    if (n === 0) break;
    done += n;
  }
  return buf.subarray(0, done);
}

/** Appends all of `text`, or nothing: a write that fails half way (a full disk) is taken back. */
export function appendWhole(fd: number, text: string): void {
  const before = fstatSync(fd).size;
  const data = Buffer.from(text, 'utf8');
  try {
    for (let done = 0; done < data.length; ) done += writeSync(fd, data, done);
  } catch (err) {
    try {
      ftruncateSync(fd, before);
    } catch {
      // the half line stays; the next append sets it aside
    }
    throw err;
  }
}

const PAUSE = new Int32Array(new SharedArrayBuffer(4));

/** False when the bytes after `end` change within a moment: somebody is still writing them. */
export function isSettled(fd: number, end: number, pause: () => void = () => void Atomics.wait(PAUSE, 0, 0, 100)): boolean {
  const before = readRange(fd, end, fstatSync(fd).size);
  pause();
  return readRange(fd, end, fstatSync(fd).size).equals(before);
}

/** Moves everything after byte `end`, a line a crash cut off, to a file of its own. Returns its path. */
export function setTailAside(fd: number, path: string, end: number): string {
  const aside = `${path}.torn-${Date.now()}`;
  writeFileSync(aside, readRange(fd, end, fstatSync(fd).size), { mode: 0o600 });
  ftruncateSync(fd, end);
  return aside;
}
