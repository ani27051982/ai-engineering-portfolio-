// Author: Animesh Kumar Dubey

/**
 * A lock between processes on one machine that the operating system drops when its holder dies.
 *
 * Node has no flock, and a lock file with a process id in it is left behind by a crash and cannot be
 * checked across containers. SQLite, which Node ships as node:sqlite, takes real file locks on every
 * platform: an exclusive transaction on an empty database file is the lock, and nothing is ever
 * written to that file.
 */
import { closeSync, openSync, statSync } from 'node:fs';
import type { DatabaseSync } from 'node:sqlite';

const SQLITE_BUSY = 5;
const PAUSE = new Int32Array(new SharedArrayBuffer(4));

/** Loads node:sqlite without its one "experimental feature" line on stderr; other warnings still show. */
function openDatabase(path: string): DatabaseSync {
  const emitWarning = process.emitWarning;
  process.emitWarning = ((warning: string | Error, ...rest: unknown[]) => {
    if (String(warning).includes('SQLite is an experimental feature')) return;
    (emitWarning as (...args: unknown[]) => void).call(process, warning, ...rest);
  }) as typeof process.emitWarning;
  try {
    return new (process.getBuiltinModule('node:sqlite').DatabaseSync)(path);
  } finally {
    process.emitWarning = emitWarning;
  }
}

export class FileLock {
  private db: DatabaseSync | undefined;
  private inode = 0;

  constructor(
    readonly path: string,
    private readonly timeoutMs = 5_000,
  ) {}

  private open(): DatabaseSync {
    this.db?.close();
    this.db = undefined;
    closeSync(openSync(this.path, 'a', 0o600));
    const db = openDatabase(this.path);
    // No journal file next to the lock: the transaction never writes anything.
    this.exec(db, 'PRAGMA busy_timeout = 0; PRAGMA journal_mode = MEMORY');
    this.inode = statSync(this.path).ino;
    this.db = db;
    return db;
  }

  /** True while the open handle is still the file at `path` (somebody may have deleted the directory). */
  private current(): boolean {
    return statSync(this.path, { throwIfNoEntry: false })?.ino === this.inode;
  }

  /**
   * Runs one statement, waiting for the lock. Tries about once a millisecond: SQLite's own waiting backs
   * off to 100 ms between tries, and a process that appends without a pause would then keep the others
   * out for seconds.
   */
  private exec(db: DatabaseSync, sql: string): void {
    const deadline = performance.now() + this.timeoutMs;
    for (;;) {
      try {
        db.exec(sql);
        return;
      } catch (err) {
        if ((err as { errcode?: number }).errcode !== SQLITE_BUSY || performance.now() > deadline) {
          throw new Error(`${this.path} is held by another process: ${err instanceof Error ? err.message : String(err)}`, { cause: err });
        }
        Atomics.wait(PAUSE, 0, 0, 0.5 + Math.random());
      }
    }
  }

  /** Runs `fn` while no other holder of this path does. Waits up to the timeout, then throws. Not reentrant. */
  run<T>(fn: () => T): T {
    for (;;) {
      const db = this.db && this.current() ? this.db : this.open();
      this.exec(db, 'BEGIN EXCLUSIVE');
      try {
        // Replaced between opening and locking: this lock would exclude nobody.
        if (this.current()) return fn();
      } finally {
        db.exec('ROLLBACK');
      }
    }
  }
}
