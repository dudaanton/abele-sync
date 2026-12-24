import {
  AbeleError,
  normalisePath,
  validatePath,
  type ChangeItem,
  type CommitOpResult,
} from '@abele/sync-protocol'
import type { EngineClient } from './engineClient.js'
import type { ExpectedWrites } from './echo.js'
import {
  freshFingerprintFile,
  sweepFingerprintFile,
  EAGER_READ_CAP,
  type FileInfo,
  type FileSystem,
  type FileVersion,
} from './fs.js'
import type { StateEntry, StateStore } from './state.js'
import { chunks, MAX_CHUNK_BYTES, type ChunkSource } from './streaming.js'
import { checkCancellation } from './cancellation.js'
import { EngineError } from './errors.js'
import { retainedCopies } from './removalRetention.js'

/** The bytes of sources already in memory and hashed: nothing can change them since. */
const hashedSnapshots = new WeakMap<ChunkSource, Uint8Array>()
const sourcePaths = new WeakMap<FileSystem, Map<string, string>>()
const indexedPaths = new WeakMap<ReadonlyMap<string, StateEntry>, Map<string, StateEntry>>()
export const LOCAL_REUSE_CANDIDATES = 32
export const LOCAL_REUSE_BYTES = 16 * 1024 * 1024
// The index belongs to one read pass. Never retain negative evidence across passes.
const reusePasses = new WeakMap<
  ReadonlyMap<string, StateEntry>,
  {
    candidates: number
    bytes: number
    missed: Map<string, StateEntry | undefined>
    checked: Map<string, string>
  }
>()

/**
 * The few things the puller and the pusher both do to a disk.
 *
 * Both of them bring the server's bytes down — the puller from the feed, the pusher from
 * the verdict on what it just sent — and both must find those bytes without downloading
 * what this disk already holds, write them without the host's watcher pushing them straight
 * back, and do a bounded number of things at once. That is all this file is; nothing here
 * knows about changes, ops, journals or cursors.
 */

/**
 * How many downloaded bytes the puller's page and the pusher's batch hold before writing them,
 * when the caller names no number (`PullOptions.prefetchBytes`, `ResumeOptions.prefetchBytes`).
 */
export const DEFAULT_PREFETCH_BYTES = 64 * 1024 * 1024

/**
 * Items cut into runs, in order, whose sizes together fit `budget`: a run is closed before
 * the item that would take it over, and an item bigger than the budget on its own is a run
 * of its own. `sizeOf` is what an item will hold once its bytes are in; nothing, for most.
 */
export function runsWithin<T>(items: T[], sizeOf: (item: T) => number, budget: number): T[][] {
  const runs: T[][] = []
  let run: T[] = []
  let bytes = 0
  for (const item of items) {
    const size = sizeOf(item)
    if (run.length > 0 && bytes + size > budget) {
      runs.push(run)
      run = []
      bytes = 0
    }
    run.push(item)
    bytes += size
  }
  if (run.length > 0) runs.push(run)
  return runs
}

/** One synced file per sha, so bytes already on this disk are found without a walk each time. */
export async function shaIndex(state: StateStore): Promise<Map<string, StateEntry>> {
  const index = new Map<string, StateEntry>()
  const paths = new Map<string, StateEntry>()
  const work = new ScanWork(scanScheduling(state))
  for await (const entry of state.all()) {
    await work.step()
    if (!index.has(entry.sha)) index.set(entry.sha, entry)
    paths.set(entry.path, entry)
  }
  indexedPaths.set(index, paths)
  return index
}

/**
 * A local copy that cannot be read, or is being saved right now, is only a copy not to use:
 * the server has the bytes. A stop or a lost claim ends the work, and is thrown on.
 */
export function unreadableCopy(error: unknown, signal?: AbortSignal): void {
  checkCancellation(signal)
  if (error instanceof EngineError && error.code !== 'io' && error.code !== 'conflict') throw error
  if (error instanceof Error && error.name === 'AbortError') throw error
}

export interface LocalSearch {
  /** Every copy is read into memory once, and what was hashed is what is given (`snapshotOf`).
   * For content of a size that may be held in memory. */
  snapshot?: boolean
  /** The most of a copy that is read at a time for a snapshot. */
  chunkBytes?: number
  /** Told of a copy that could not be read, or changed while it was. */
  unreadable?: (error: unknown) => void
}

/** The bytes behind a source that is a verified copy in memory; nothing for any other. */
export const snapshotOf = (source: ChunkSource): Uint8Array | undefined =>
  hashedSnapshots.get(source)

/** Ledger paths can disappear after an offline move or an interrupted placement.
 * Search matching sizes before asking for bytes already held elsewhere. Positive
 * hints are always verified; negative evidence expires with the pass index or
 * when a newly installed ledger hint replaces the observed entry. */
export async function localContentSource(
  fs: FileSystem,
  sha: string,
  local: ReadonlyMap<string, StateEntry>,
  hash: (bytes: Uint8Array) => Promise<string>,
  size?: number,
  signal?: AbortSignal,
  how: LocalSearch = {}
): Promise<ChunkSource | null> {
  const paths = sourcePaths.get(fs) ?? new Map<string, string>()
  sourcePaths.set(fs, paths)
  let pass = reusePasses.get(local)
  if (!pass) {
    pass = { candidates: 0, bytes: 0, missed: new Map(), checked: new Map() }
    reusePasses.set(local, pass)
  }
  const read = async (path: string, admitted?: number): Promise<ChunkSource | null> => {
    checkCancellation(signal)
    let info: FileInfo | null
    try {
      info = await fs.stat(path)
    } catch (error) {
      unreadableCopy(error, signal)
      return null
    }
    if (!info || (size !== undefined && info.size !== size)) return null
    if (admitted !== undefined && info.size !== admitted) return null
    // A host without bounded reads cannot supply a large local replay safely.
    if (!fs.openRead && info.size > EAGER_READ_CAP) return null
    let source: ChunkSource
    try {
      if (fs.openRead) {
        if (info.size > EAGER_READ_CAP && (await fs.boundedReadAvailable?.(path)) === false)
          return null
        if (!how.snapshot) {
          const found = await (admitted === undefined
            ? freshFingerprintFile(fs, path, hash, signal)
            : sweepFingerprintFile(fs, path, admitted, hash, signal))
          if (admitted !== undefined) pass.checked.set(path, found.sha)
          if (found.sha !== sha) return null
        }
        // Opening may read the file whole, so it is told the size the file was let in at.
        source = await fs.openRead(path, undefined, info.size)
        if (source.size !== info.size) {
          await source.close()
          return null
        }
        if (how.snapshot) {
          const bytes = await allBytes(source, signal, how.chunkBytes)
          const actual = await hash(bytes)
          if (admitted !== undefined) pass.checked.set(path, actual)
          if (actual !== sha) return null
          source = hashedSnapshot(bytes, signal)
        }
      } else {
        const bytes = await fs.read(path)
        const actual = await hash(bytes)
        if (admitted !== undefined) pass.checked.set(path, actual)
        if (bytes.length !== info.size || actual !== sha) return null
        source = hashedSnapshot(bytes, signal)
      }
    } catch (error) {
      unreadableCopy(error, signal)
      how.unreadable?.(error)
      // The server remains authoritative when this host cannot replay locally.
      return null
    }
    try {
      checkCancellation(signal)
    } catch (error) {
      await source.close()
      throw error
    }
    paths.set(sha, path)
    return source
  }
  const known = local.get(sha)?.path ?? paths.get(sha)
  const missed = pass.missed.has(sha) && pass.missed.get(sha) === local.get(sha)
  if (known !== undefined && !missed) {
    const source = await read(known)
    if (source !== null) return source
  }
  const positive = paths.get(sha)
  if (positive !== undefined && positive !== known) {
    const source = await read(positive)
    if (source !== null) return source
    paths.delete(sha)
  }
  // An unknown SHA must not force a full local inventory before incoming work.
  // A ledger or positive hint gives the bounded search a reason to run.
  if (known !== undefined && !missed) {
    const work = new ScanWork({ signal })
    for await (const file of fs.list()) {
      const checkpoint = work.step()
      if (checkpoint) await checkpoint
      if (size !== undefined && file.size !== size) continue
      // Both were read above, and hold something else now.
      if (file.path === known || file.path === positive) continue
      const checked = pass.checked.get(file.path)
      if (checked !== undefined && checked !== sha) continue
      const entry = indexedPaths.get(local)?.get(file.path)
      if (
        fs.trustedIndexIdentities &&
        entry?.ctime !== undefined &&
        file.ctime === entry.ctime &&
        file.size === entry.size &&
        file.mtime === entry.mtime &&
        entry.sha !== sha
      )
        continue
      if (pass.candidates >= LOCAL_REUSE_CANDIDATES || pass.bytes + file.size > LOCAL_REUSE_BYTES)
        break
      pass.candidates++
      pass.bytes += file.size
      const source = await read(file.path, file.size)
      if (source !== null) return source
    }
    pass.missed.set(sha, local.get(sha))
  }
  // Recovery payloads intentionally stay out of the ordinary filesystem listing.
  // Their durable owner summary supplies candidates without exposing private files.
  for (const row of await retainedCopies(fs, sha, { signal })) {
    if (size !== undefined && row.expected.size !== size) continue
    const source = await read(row.victim)
    if (source !== null) return source
  }
  checkCancellation(signal)
  return null
}

/**
 * The bytes for a sha: a local file that still holds them, or the server.
 *
 * Local bytes are always hashed: a matching stat describes the file before the
 * read, not necessarily the bytes the read returns. Reuse must never put one file's
 * bytes under another's name. What the server sends is hashed too, every time: bytes that
 * do not hash to the name they were asked for by are nobody's, and come back as `null`
 * for the caller to hold the change over and say so.
 */
export async function bytesFor(
  client: Pick<EngineClient, 'getBlob'>,
  fs: FileSystem,
  sha: string,
  local: Map<string, StateEntry>,
  hash: (bytes: Uint8Array) => Promise<string>,
  size?: number,
  signal?: AbortSignal
): Promise<Uint8Array | null> {
  // Of a size somebody named, a copy is read once, into memory, and hashed there. Of a size
  // nobody named it is proved first: nothing else bounds what would be read into memory.
  const source = await localContentSource(fs, sha, local, hash, size, signal, {
    snapshot: size !== undefined,
  })
  if (source !== null) {
    const ready = snapshotOf(source)
    if (ready !== undefined) return ready
    try {
      const bytes = await allBytes(source, signal)
      if ((await hash(bytes)) === sha) return bytes
    } catch (error) {
      unreadableCopy(error, signal)
    }
  }
  return fetchChecked(client, sha, hash)
}

/** Everything a source holds. Closes the source. */
async function allBytes(
  source: ChunkSource,
  signal?: AbortSignal,
  chunkBytes = MAX_CHUNK_BYTES
): Promise<Uint8Array> {
  let bytes: Uint8Array | undefined
  let at = 0
  // The generator owns the source, and closes it however the reading ends.
  for await (const chunk of chunks(source, chunkBytes, signal)) {
    bytes ??= new Uint8Array(source.size)
    bytes.set(chunk, at)
    at += chunk.length
  }
  return bytes ?? new Uint8Array(0)
}

/** A source over bytes in memory that hash to what was asked for. */
function hashedSnapshot(bytes: Uint8Array, signal?: AbortSignal): ChunkSource {
  const source: ChunkSource = {
    size: bytes.length,
    read: async (at, length, cancellation) => {
      checkCancellation(signal)
      checkCancellation(cancellation)
      return bytes.slice(at, at + length)
    },
    assertUnchanged: async () => {}, // Owned immutable snapshot, not a live file handle.
    close: async () => {},
  }
  hashedSnapshots.set(source, bytes)
  return source
}

/** The server's bytes for a sha, or `null` when they do not hash to it. */
export async function fetchChecked(
  client: Pick<EngineClient, 'getBlob'>,
  sha: string,
  hash: (bytes: Uint8Array) => Promise<string>
): Promise<Uint8Array | null> {
  const bytes = await client.getBlob(sha)
  return (await hash(bytes)) === sha ? bytes : null
}

/* ── Paths off the wire ──────────────────────────────────────────────────── */

/**
 * What is wrong with a path the server sent, or `null` when nothing is. The rules are the
 * spec's (§3.8), applied here exactly as the scanner applies them to the disk — and a path
 * the server spelled in any other way than its own normal form is refused too, since every
 * check downstream compares paths as strings. Nothing that fails here reaches an adapter.
 */
export function pathProblem(raw: string): string | null {
  try {
    const path = normalisePath(raw)
    validatePath(path)
    return path === raw ? null : 'not in wire form'
  } catch (error) {
    if (error instanceof AbeleError && typeof error.details['reason'] === 'string') {
      return error.details['reason']
    }
    return error instanceof Error ? error.message : String(error)
  }
}

/** What is wrong with the paths a change carries, or `null`. */
export function changeProblem(change: ChangeItem): string | null {
  const problem = pathProblem(change.path)
  if (problem !== null) return `${problem}: ${change.path}`
  if (change.prev_path === null) return null
  const previous = pathProblem(change.prev_path)
  return previous === null ? null : `${previous}: ${change.prev_path}`
}

/** What is wrong with the paths a commit result carries, or `null`. */
export function resultProblem(result: CommitOpResult): string | null {
  if (result.status === 'rejected') return null
  const problem = pathProblem(result.path)
  if (problem !== null) return `${problem}: ${result.path}`
  if (result.status !== 'conflict') return null
  const copy = pathProblem(result.conflict_path)
  return copy === null ? null : `${copy}: ${result.conflict_path}`
}

/**
 * A write the engine is making itself, registered before it lands so the host's watcher
 * knows it for the engine's own. A write that never happened leaves no expectation behind:
 * one left here would swallow the next genuine edit of those bytes at that path.
 */
export async function writeExpected(
  fs: FileSystem,
  expected: ExpectedWrites,
  path: string,
  sha: string,
  bytes: Uint8Array,
  mtime: number,
  base: FileVersion | null
): Promise<boolean> {
  expected.expect(path, sha)
  try {
    const written =
      (await fs.conditionalFile?.({
        path,
        expected: base,
        effect: { kind: 'write', bytes, mtime },
      })) ?? false
    if (!written) expected.clear(path)
    return written
  } catch (error) {
    expected.clear(path)
    throw error
  }
}

/**
 * The size and mtime to file `sha` under at `path`, right after the engine put those bytes
 * there (or found them there). `wrote` is what the engine meant the file to be.
 *
 * The disk is asked, because a disk may round an mtime — but a person may also have typed into
 * the file between the write and this `stat`, and filing the engine's sha under *their* size
 * and mtime would make the scanner call their edit unchanged forever. So a stat that is not
 * exactly what was written is believed only once the bytes behind it hash to `sha`; otherwise
 * what was written is recorded, which the disk no longer matches, so the next scan hashes the
 * file and sends the edit. A file gone by now is recorded as written too: the scan sends that.
 */
export async function settledStat(
  fs: FileSystem,
  path: string,
  sha: string,
  wrote: { size: number; mtime: number },
  hash: (bytes: Uint8Array) => Promise<string>
): Promise<{ size: number; mtime: number }> {
  const have = await fs.stat(path)
  if (have === null) return { size: wrote.size, mtime: wrote.mtime }
  if (have.size === wrote.size && have.mtime === wrote.mtime) return have
  try {
    if (
      have.size === wrote.size &&
      (await fs.verifiedInstallation?.(path, { sha, size: wrote.size }))
    )
      return have
    if ((await freshFingerprintFile(fs, path, hash)).sha === sha) return have
  } catch {
    // Gone or unreadable between the stat and the read: what was written is what is known.
  }
  return { size: wrote.size, mtime: wrote.mtime }
}

/** Return ctime only when it still identifies the bytes being recorded. */
export async function verifiedCtime(
  fs: FileSystem,
  path: string,
  sha: string,
  recorded: { size: number; mtime: number },
  hash: (bytes: Uint8Array) => Promise<string>
): Promise<number | undefined> {
  if (!fs.trustedIndexIdentities) return undefined
  try {
    const before = await fs.stat(path)
    if (
      before?.ctime === undefined ||
      before.size !== recorded.size ||
      before.mtime !== recorded.mtime
    )
      return undefined
    const content = await freshFingerprintFile(fs, path, hash)
    if (content.sha !== sha || content.size !== before.size) return undefined
    const after = await fs.stat(path)
    return after?.size === before.size &&
      after.mtime === before.mtime &&
      after.ctime === before.ctime
      ? before.ctime
      : undefined
  } catch {
    return undefined
  }
}

/** Keep the indexed identity only while it still names bytes verified at this observation. */
export async function ctimeOfVerifiedIdentity(
  fs: FileSystem,
  path: string,
  observed: FileInfo | null | undefined,
  recorded: { size: number; mtime: number }
): Promise<number | undefined> {
  if (!fs.trustedIndexIdentities || observed?.ctime === undefined) return undefined
  if (observed.size !== recorded.size || observed.mtime !== recorded.mtime) return undefined
  try {
    const now = await fs.stat(path)
    return now?.size === observed.size &&
      now.mtime === observed.mtime &&
      now.ctime === observed.ctime
      ? observed.ctime
      : undefined
  } catch {
    return undefined
  }
}

/**
 * Run `work` over every item, no more than `limit` of them at once.
 *
 * The first failure stops the dispatch: a run that is going to throw should not spend the
 * rest of its batch asking a server that has just refused, or gone.
 */
export async function pool<T>(
  items: T[],
  limit: number,
  work: (item: T) => Promise<void>
): Promise<void> {
  if (items.length === 0) return
  let next = 0
  let failed = false
  let firstError: unknown
  const width = Math.max(1, Math.min(limit, items.length))
  const workers = Array.from({ length: width }, async () => {
    for (let at = next++; at < items.length && !failed; at = next++) {
      const item = items[at]
      if (item === undefined) continue
      try {
        await work(item)
      } catch (error) {
        if (!failed) firstError = error
        failed = true
      }
    }
  })
  // A retry (or shutdown) must never overlap work from the failed run.
  await Promise.all(workers)
  if (failed) throw firstError
}
import { ScanWork, scanScheduling } from './scanWork.js'
