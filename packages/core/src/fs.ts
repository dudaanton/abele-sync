import { caseKey } from '@abele/sync-protocol'
import { pathAdmission, type PathAdmission } from './pathAdmission.js'
import { EngineError } from './errors.js'
import type { StreamingFileSystem } from './streaming.js'
import { fingerprintSource } from './streaming.js'
import { checkCancellation } from './cancellation.js'
import { sha256 as digest } from '@noble/hashes/sha256'

/** Hard maximum for physical whole-file reads on eager-only hosts. */
export const EAGER_READ_CAP = 64 * 1024 * 1024

export interface FileVersion {
  identity?: string
  size: number
  mtime: number
  sha: string
}
export interface ConditionalFileOperation {
  path: string
  expected: FileVersion | null
  /** Removal-only. Hosts advertising conditionalOwnership check this after capturing/comparing
   * the victim, before retiring its bytes. False preserves it without overwriting
   * a newer public occupant. The callback is not a durable replay permission. */
  authorize?: () => Promise<boolean>
  effect:
    | { kind: 'remove'; retainAt?: string }
    | { kind: 'move'; to: string }
    | { kind: 'write'; bytes: Uint8Array; mtime: number; receipt?: string }
    | { kind: 'install'; stageId: string }
}

/** A regular file as the host sees it. `path` is on-disk form, `/`-separated and vault-relative. */
export interface FileInfo {
  path: string
  size: number
  mtime: number
  /** Host indexed change time, when available. */
  ctime?: number
}

/**
 * The vault as the engine touches it. The plugin implements this over Obsidian's adapter,
 * the daemon over Node's `fs`; the engine and its tests use `MemoryFileSystem`.
 */
export interface FileSystem extends Partial<StreamingFileSystem> {
  /** Durable private stages, including interrupted allocations. Unknown owners stay intact. */
  listStages?(): AsyncIterable<{ id: string; purpose: 'push-cache' | 'unknown' }>
  /** Listing supplies current size, mtime and ctime for every file, including changes
   * made while the host was stopped. Matching saved verified identities may skip the
   * rolling content sweep; host events still invalidate ordinary scan observations. */
  readonly trustedIndexIdentities?: true
  [pathAdmission]?(path: string): PathAdmission
  /** conditionalFile enforces operation.authorize at its mutation boundary. */
  readonly conditionalOwnership?: true
  /** Removal with retainAt atomically transfers the victim to that exclusive
   * private name. It must never unlink the victim. */
  readonly conditionalCapture?: true
  /** Optional durable object identity, stable across rename, different after
   * replacement even for equal bytes/stat. Hosts exposing this MUST enforce
   * expected.identity in conditionalFile at the captured-object boundary. */
  fileIdentity?(path: string): Promise<string | null>
  /** Stable collision key for vault-relative names, including parent components.
   * Equal keys mean names may address one file. Report the host's case/Unicode
   * rules, never content hashes or inode numbers (hard links remain distinct names).
   * Omission conservatively folds case and Unicode; it must not imply exact names. */
  pathKey?(path: string): string
  /** Apply an effect only after accepting its expected base (see docs/core-v2-engine.md#filesystem-host-contract).
   * Exclusive hosts compare the displaced regular file at the mutation boundary and
   * publish into an exclusive destination. Checked hosts compare fresh SHA-256/size,
   * record size/mtime, drain pending host saves, and stat again immediately before
   * mutation. Changed stamps, non-files, content mismatches and occupied create/move
   * destinations return false (local-change refusal); operational errors still throw.
   * Expected absence requires absence checks and create-if-absent publication; an
   * already absent removal may succeed after the write barrier and a second check.
   * Checked hosts cannot exclude an edit in the final check-to-mutation interval and
   * must document that limit: success is not object identity or atomic exclusion.
   * Preserve displaced bytes in durable quarantine, restore mismatches without
   * overwriting occupants, retain uncertain evidence, and retire verified victims.
   * Only exclusive hosts with durable object/content proof can adopt an installation
   * after a crash. Checked installedFile/AtomicStage.installed return false; matching
   * bytes, intent or a sealed stage never authorize blind recovery publication.
   * Absence of this port fails closed; lack of object identity alone does not. */
  conditionalFile?(operation: ConditionalFileOperation): Promise<boolean>
  /** Exclusive publication evidence, not equality: the named file is this installation's
   * object with proven content. Checked hosts always return false, conservatively. */
  installedFile?(receipt: string, path: string, sha: string): Promise<boolean>
  /** Still-bound installation evidence for these exact bytes at this path.
   * This is not an indexed hash or stat-only match. Prefer a current native
   * object/content revision. Without one, a live installation receipt must match
   * exact SHA/size/mtime, with unchanged per-path host mutation epoch and no
   * observed change event since installation. Return false after uncertainty,
   * receipt withdrawal, mutation or loss of binding. Never read physical bytes
   * inside this predicate. Same-stat external edits are caught by the sweep. No fallback
   * to scan hints is permitted. Used for installed-content pull/publication checks, never recovery
   * of arbitrary unsent user bytes. Omission means fresh physical proof. */
  verifiedInstallation?(path: string, expected: { sha: string; size: number }): Promise<boolean>
  /** Post-acceptance observation, never an ordinary index-cache lookup. May reuse
   * a previously hashed source only while its native content revision (or an
   * installation proof under verifiedInstallation's contract) is still bound.
   * A fresh bounded physical proof is also valid; return null when unavailable
   * for core's fresh/bounded fallback. The SHA
   * and FileInfo must describe one current verified observation. A mismatch is
   * evidence of local work, not permission to replace it. Recovery fencing and
   * payload-retirement proofs never use this port. Wrappers must classify it
   * read-only and preserve scope/claim checks. */
  fingerprintAfterAcceptance?(
    path: string,
    expected: { sha: string; size: number },
    signal?: AbortSignal
  ): Promise<(FileInfo & { sha: string }) | null>
  /** Hosts whose openRead can use an eager whole-file fallback must report whether
   * bounded physical reads are currently available. Omission asserts openRead is
   * always bounded. False allows eager proofs/sweeps up to EAGER_READ_CAP only. */
  boundedReadAvailable?(path: string): Promise<boolean>
  /** Restore-only proof that no private object exists for this reference. */
  privateArtifactMissing?(kind: 'stage' | 'receipt', id: string): Promise<boolean>
  discardInstallation?(receipt: string): Promise<void>
  recoverConditionalFiles?(): Promise<void>
  /** Every regular file. Symlinks are skipped, directories are never yielded. */
  list(): AsyncIterable<FileInfo>
  /** Recovery-only complete inventory, including hidden, ignored and private files.
   * Same containment/no-symlink rules as list(). Omission cannot prove absent bytes. */
  listRecoveryFiles?(): AsyncIterable<FileInfo>
  /** Stable local directory identities let a rename preserve its server selector. */
  listDirectories?(): AsyncIterable<{ path: string; identity: string; mtime: number }>
  /** Raw immediate children for bounded alias rechecks; never collapse Unicode spellings. */
  listChildren?(
    parent: string
  ): Promise<Array<{ path: string; kind: 'file' | 'directory'; identity?: string }>>
  /** Optional owner-trusted index lookup for hosts with listChildren fallback.
   * Each answer is current in the host index,
   * not necessarily on disk: writes not yet indexed are the same accepted gap as
   * trustedIndexIdentities. Never reuse an answer after structural index changes.
   * lookup receives an exact physical directory ('' for root) and one NFC name;
   * return ALL immediate children with the same protocol caseKey(name), retaining
   * exact vault-relative spellings and directory identities when available.
   * [] proves indexed absence; undefined means unindexed/hidden/unsupported and
   * requires the ordinary enumeration fallback. No content reads are permitted.
   * lstat is a fresh, contained, non-following disk probe, independent of the index.
   * Directory identities must use the same representation in lookup and lstat. */
  readonly trustedPathCandidates?: {
    lookup(
      directory: string,
      name: string
    ): Promise<Array<{ path: string; kind: 'file' | 'directory'; identity?: string }> | undefined>
    lstat(
      path: string
    ): Promise<{ kind: 'file' | 'directory' | 'symlink' | 'other'; identity?: string } | null>
  }
  /** A definitive per-path refusal may throw AbeleError (quota_exceeded, leaves_scope,
   * invalid_path, too_large, scripts_forbidden, path_taken, case_collision or forbidden).
   * Ordinary I/O errors must retain their error type and abort the run. */
  mkdir?(path: string): Promise<void>
  moveDirectory?(from: string, to: string): Promise<void>
  /** Removes only an empty directory: untracked/local bytes are never swept recursively. */
  removeDirectory?(path: string, expectedIdentity?: string): Promise<void>
  /** Throws `EngineError('io')` if the path is missing. */
  read(path: string): Promise<Uint8Array>
  /** Creates parent directories, writes through a temp file and rename, then sets `mtime`. */
  writeAtomic(path: string, bytes: Uint8Array, mtime: number): Promise<void>
  /**
   * Creates parent directories. Fails if `to` already exists — with one exception the engine
   * relies on: when `to` is `from` under another spelling of the same name, a case-only
   * rename on a case-insensitive disk, the file must be renamed rather than the move refused.
   * A host that checks for `to` itself has to make that check case-sensitive, which is what
   * the underlying rename does on its own.
   */
  move(from: string, to: string): Promise<void>
  /** A missing path is not an error. */
  remove(path: string): Promise<void>
  stat(path: string): Promise<FileInfo | null>
  /** Optional. Debounced batches of on-disk paths; the returned function stops watching. */
  watch?(cb: (paths: string[]) => void): () => void
}

/** Ordinary scan hint; a host may answer from its index. Not recovery authority. */
export async function fingerprintFile(
  fs: FileSystem,
  path: string,
  hash: (bytes: Uint8Array) => Promise<string>,
  signal?: AbortSignal
): Promise<{ size: number; sha: string }> {
  checkCancellation(signal)
  if (fs.fingerprint) return fs.fingerprint(path, signal)
  if (fs.openRead) return fingerprintSource(await fs.openRead(path), undefined, signal)
  const bytes = await fs.read(path)
  return { size: bytes.length, sha: await hash(bytes) }
}

/** Fresh content at an admitted size, for rolling sweeps and capped eager proofs. */
export async function sweepFingerprintFile(
  fs: FileSystem,
  path: string,
  admittedSize: number,
  hash: (bytes: Uint8Array) => Promise<string>,
  signal?: AbortSignal
): Promise<{ size: number; sha: string }> {
  checkCancellation(signal)
  const changed = () => new EngineError('io', 'file changed during content revalidation')
  if (fs.openRead) {
    if (admittedSize > EAGER_READ_CAP && (await fs.boundedReadAvailable?.(path)) === false)
      throw new EngineError('io', 'content exceeds eager read cap')
    const source = await fs.openRead(path, undefined, admittedSize)
    if (source.size !== admittedSize) {
      await source.close()
      throw changed()
    }
    // Snapshot the admitted bound even if the host's source size later changes.
    return fingerprintSource(
      {
        size: admittedSize,
        read: (at, length, cancellation) => source.read(at, length, cancellation),
        assertUnchanged: async () => {
          if (source.size !== admittedSize) throw changed()
          await source.assertUnchanged()
        },
        close: () => source.close(),
      },
      undefined,
      signal
    )
  }
  const info = await fs.stat(path)
  if (!info || info.size !== admittedSize) throw changed()
  if (info.size > EAGER_READ_CAP) throw new EngineError('io', 'content exceeds eager read cap')
  // Non-streaming hosts expose whole-file reads under the same eager cap.
  const bytes = await fs.read(path)
  checkCancellation(signal)
  if (bytes.length !== admittedSize) throw changed()
  return { size: bytes.length, sha: await hash(bytes) }
}

/** Content proof for recovery/settlement. Never consult indexed fingerprints. */
export async function freshFingerprintFile(
  fs: FileSystem,
  path: string,
  hash: (bytes: Uint8Array) => Promise<string>,
  signal?: AbortSignal
): Promise<{ size: number; sha: string }> {
  checkCancellation(signal)
  if (fs.openRead) {
    if ((await fs.boundedReadAvailable?.(path)) === false) {
      const info = await fs.stat(path)
      if (!info || info.size > EAGER_READ_CAP)
        throw new EngineError('io', 'content exceeds eager read cap')
      return sweepFingerprintFile(fs, path, info.size, hash, signal)
    }
    return fingerprintSource(await fs.openRead(path), undefined, signal)
  }
  const info = await fs.stat(path)
  if (!info) throw new EngineError('io', `no such file: ${path}`)
  if (info.size > EAGER_READ_CAP) throw new EngineError('io', 'content exceeds eager read cap')
  const bytes = await fs.read(path)
  checkCancellation(signal)
  if (bytes.length !== info.size)
    throw new EngineError('io', 'file changed during content verification')
  return { size: bytes.length, sha: await hash(bytes) }
}

/** Whether a proof failed because the file was written to while it was read. */
export const changedUnderRead = (error: unknown): boolean =>
  error instanceof EngineError && error.code === 'conflict'

/**
 * A proof of a file somebody may be saving at this moment. One change under the read says only
 * that the bytes may differ, so it is read once more; a file still changing then throws.
 */
export async function proveAgain<T>(prove: () => Promise<T>): Promise<T> {
  try {
    return await prove()
  } catch (error) {
    if (!changedUnderRead(error)) throw error
    return prove()
  }
}

/** Exact installed bytes can retain their proof through a pull without readback. */
export async function pullFingerprintFile(
  fs: FileSystem,
  path: string,
  expected: { sha: string; size: number },
  hash: (bytes: Uint8Array) => Promise<string>
): Promise<{ size: number; sha: string }> {
  if (await fs.verifiedInstallation?.(path, expected)) return { ...expected }
  return freshFingerprintFile(fs, path, hash)
}

interface Entry {
  identity: string
  /** The spelling the file was created or last renamed under. */
  path: string
  bytes: Uint8Array
  mtime: number
}

export interface MemoryFileSystemOptions {
  /**
   * Behave like macOS's APFS and Windows's NTFS: `Note.md`, `note.md` and the NFD spelling of
   * a name are one file, listed under the spelling it was created or renamed with.
   */
  caseInsensitive?: boolean
  /** Fold canonical Unicode spellings without folding case. */
  normalizing?: boolean
}

/**
 * A `FileSystem` over a `Map`, for the engine's tests.
 *
 * It holds files and nothing else, so there are no directories to create — `writeAtomic` and
 * `move` create parents by having none. By default paths are keys, compared exactly, so it
 * behaves like a case-sensitive disk: `Note.md` and `note.md` are two files. With
 * `caseInsensitive` it folds case and Unicode normalisation the way a Mac's disk does. Bytes
 * are copied in and out, so no caller can reach into the store through an array it still holds.
 */
export class MemoryFileSystem implements FileSystem {
  readonly conditionalOwnership = true as const
  readonly conditionalCapture = true as const
  private nextIdentity = 0
  async fileIdentity(path: string): Promise<string | null> {
    return this.files.get(this.fold(path))?.identity ?? null
  }
  private readonly installations = new Map<string, Entry>()
  private readonly files = new Map<string, Entry>()
  private readonly watchers = new Set<(paths: string[]) => void>()
  private readonly fold: (path: string) => string

  constructor(opts: MemoryFileSystemOptions = {}) {
    this.fold =
      opts.caseInsensitive === true
        ? caseKey
        : opts.normalizing
          ? (path) => path.normalize('NFC')
          : (path) => path
  }

  pathKey(path: string): string {
    return this.fold(path)
  }

  async *list(): AsyncIterable<FileInfo> {
    for (const entry of [...this.files.values()])
      if (!entry.path.startsWith('.abele-sync/')) yield info(entry.path, entry)
  }

  async *listRecoveryFiles(): AsyncIterable<FileInfo> {
    for (const entry of [...this.files.values()]) yield info(entry.path, entry)
  }

  async read(path: string): Promise<Uint8Array> {
    const entry = this.files.get(this.fold(path))
    if (!entry) throw new EngineError('io', `no such file: ${path}`)
    return entry.bytes.slice()
  }

  async writeAtomic(path: string, bytes: Uint8Array, mtime: number): Promise<void> {
    // A write over a file that is there keeps the name it has, as a rename onto it does.
    const spelled = this.files.get(this.fold(path))?.path ?? path
    this.files.set(this.fold(path), {
      path: spelled,
      bytes: bytes.slice(),
      mtime,
      identity: String(++this.nextIdentity),
    })
  }

  async move(from: string, to: string): Promise<void> {
    const entry = this.files.get(this.fold(from))
    if (!entry) throw new EngineError('io', `no such file: ${from}`)
    // The one file under another spelling is renamed; anything else at `to` is in the way.
    if (this.fold(from) !== this.fold(to) && this.files.has(this.fold(to))) {
      throw new EngineError('io', `already exists: ${to}`)
    }
    this.files.delete(this.fold(from))
    this.files.set(this.fold(to), { ...entry, path: to })
  }

  /** Model an editor changing the bytes of an existing object without replacing it. */
  editInPlace(path: string, bytes: Uint8Array, mtime: number): void {
    const entry = this.files.get(this.fold(path))
    if (!entry) throw new EngineError('io', `no such file: ${path}`)
    this.files.set(this.fold(path), { ...entry, bytes: bytes.slice(), mtime })
  }

  async remove(path: string): Promise<void> {
    this.files.delete(this.fold(path))
  }

  async conditionalFile(op: ConditionalFileOperation): Promise<boolean> {
    if (op.authorize && op.effect.kind !== 'remove')
      throw new Error('conditional ownership is only supported for removal')
    if (op.authorize && !(await op.authorize())) return false
    // No await between comparison and mutation: one indivisible in-memory operation.
    const key = this.fold(op.path),
      current = this.files.get(key)
    if (!current && op.effect.kind === 'remove') return true
    if (
      op.expected === null
        ? current !== undefined
        : !current ||
          (op.expected.identity !== undefined && current.identity !== op.expected.identity) ||
          current.bytes.length !== op.expected.size ||
          current.mtime !== op.expected.mtime ||
          Array.from(digest(current.bytes), (b) => b.toString(16).padStart(2, '0')).join('') !==
            op.expected.sha
    )
      return false
    if (op.effect.kind === 'remove') {
      if (op.effect.retainAt) {
        const target = this.fold(op.effect.retainAt)
        if (this.files.has(target) || !current) return false
        this.files.set(target, { ...current, path: op.effect.retainAt })
      }
      this.files.delete(key)
    } else if (op.effect.kind === 'move') {
      if (!current || (this.fold(op.effect.to) !== key && this.files.has(this.fold(op.effect.to))))
        return false
      this.files.delete(key)
      this.files.set(this.fold(op.effect.to), { ...current, path: op.effect.to })
    } else if (op.effect.kind === 'write') {
      const installed = {
        identity: String(++this.nextIdentity),
        path: current?.path ?? op.path,
        bytes: op.effect.bytes.slice(),
        mtime: op.effect.mtime,
      }
      this.files.set(key, installed)
      if (op.effect.receipt) this.installations.set(op.effect.receipt, installed)
    } else return false
    return true
  }
  async installedFile(receipt: string, path: string, sha: string): Promise<boolean> {
    const entry = this.files.get(this.fold(path))
    return (
      entry !== undefined &&
      this.installations.get(receipt) === entry &&
      Array.from(digest(entry.bytes), (b) => b.toString(16).padStart(2, '0')).join('') === sha
    )
  }
  async discardInstallation(receipt: string): Promise<void> {
    this.installations.delete(receipt)
  }

  async stat(path: string): Promise<FileInfo | null> {
    const entry = this.files.get(this.fold(path))
    return entry ? info(path, entry) : null
  }

  /** Copies of every file, for assertions, under the names they are listed with. */
  snapshot(): Map<string, Uint8Array> {
    return new Map([...this.files.values()].map((entry) => [entry.path, entry.bytes.slice()]))
  }

  watch(cb: (paths: string[]) => void): () => void {
    this.watchers.add(cb)
    return () => {
      this.watchers.delete(cb)
    }
  }

  /** Test hook: pretend the host noticed these paths change on disk. */
  emitChange(paths: string[]): void {
    for (const watcher of [...this.watchers]) watcher(paths)
  }
}

const info = (path: string, entry: Entry): FileInfo => ({
  path,
  size: entry.bytes.length,
  mtime: entry.mtime,
})
