import { chain, ScanWork, type ScanScheduling } from './scanWork.js'
import { AbeleError, caseKey, splitPath, type CommitOp } from '@abele/sync-protocol'
import type { FileInfo, FileSystem } from './fs.js'
import {
  EAGER_READ_CAP,
  fingerprintFile,
  freshFingerprintFile,
  sweepFingerprintFile,
} from './fs.js'
import { MAX_TEXT_BYTES } from './streaming.js'
import { sha256 } from './hash.js'
import { alike, comparable } from './likeness.js'
import { isEngineOwn } from './selective.js'
import type { StateEntry, StateStore } from './state.js'
import { LocalPaths, rememberedCollisions, wirePath as localToWire } from './localPaths.js'
import { checkCancellation } from './cancellation.js'
import { ScanDigests, scanHintEpoch, readScanHint, writeScanHint } from './scanHints.js'
import { isFileFailure } from './fileRetry.js'
import { sourceRecreation, type SourceRecreation } from './sourceRecreation.js'
import { heldDirectoryPaths } from './v2Directories.js'
import { legacyPullDeleteHeld, recoveryScanPaths } from './pullReconciliation.js'
import {
  decidingSizes,
  holdRenamed,
  isFolderIcon,
  isMisnamed,
  refusedName,
  type Misnamed,
  type UnsyncableName,
} from './unsyncable.js'

/**
 * The scanner: what is on disk against what was last synced, as the ops a push commits.
 *
 * It reads the tree and state, hashes what it must, and persists collision evidence unless
 * called read-only. No file bytes or file state entries are changed. The engine takes the
 * `ScanResult`, pushes the ops and records the results, and the `hashes` it kept mean the
 * next scan only hashes unchanged files selected for content revalidation.
 *
 * Hosts request a bounded rolling content sweep with `revalidate`, or a full scan on
 * demand. The sweep position is durable and independent of listing order.
 */

/** Which files this device syncs at all. In production, `isExcluded` over the settings. */
export interface ScanFilter {
  excluded(wirePath: string, size: number): boolean
  /** Present paths whose peer ownership could not be established. */
  unresolved?: readonly FileInfo[]
}

/** A path the scan passed over, and why. Exclusions are not here: they are not problems. */
export interface SkippedPath {
  /** The on-disk path, as the host spelled it. */
  path: string
  reason: string
}

/**
 * A fresh file named like a synced one but for case or Unicode normalisation: `image.png`
 * beside a synced `Image.png`, which only a case-sensitive disk can hold. The wire and the
 * server hold one file per such name, so the scan sends nothing for it — sent, it would race
 * the synced file on every sync and never get an entry of its own. It stays until somebody
 * renames or removes one of the two.
 */
export interface CaseCollision {
  /** The on-disk path of the file held back. */
  path: string
  wirePath: string
  /** The wire path of the synced file it collides with. */
  with: string
}

export interface ScanResult {
  /** Deletes and moves, then modifies, then creates. See `scan` for why that order. */
  ops: CommitOp[]
  /**
   * wirePath → sha, for every file the scan took in. A file this device excludes, one whose
   * path the wire will not take and one that could not be read are all absent, along with
   * every state entry that has no file on disk.
   */
  hashes: Map<string, string>
  /** The same keys as `hashes`: wirePath → the on-disk spelling, NFD where the wire is NFC. */
  diskPaths: Map<string, string>
  /**
   * The same keys as `hashes`: wirePath → the file as the scan read it. The size and mtime a
   * sha was taken under are what the state records for it — not whatever the file has by the
   * time the push gets there, which may already be the next edit.
   */
  infos: Map<string, FileInfo>
  /** Paths whose content was verified by this read phase or an identity-matched hint. */
  verified?: Set<string>
  /** Every wire path an op names; a move names both the old path and the new one. */
  dirty: Set<string>
  skipped: SkippedPath[]
  /** Fresh files held back because a synced file already has their name; see `CaseCollision`. */
  collisions: CaseCollision[]
  /**
   * Files and folders whose names the wire refuses, with the synced files held for them: those
   * are missing from the disk and yet are no delete. Hidden paths, and ignored ones that were
   * never synced, are left out. Always set by `scan`; optional so a literal still types.
   */
  unsyncable?: UnsyncableName[]
  /** Deletes and moves decided while `withheld`, by digests of earlier scans: not to be sent. */
  unproven?: ReadonlySet<CommitOp>
}

export interface ScanOptions extends ScanScheduling {
  recoveryPaths?: ReadonlySet<string>
  hintEpoch?: string
  retries?: import('./fileRetry.js').FileRetries
  signal?: AbortSignal
  /** Durable scan hints only; uploads and pull writes still verify their actual bytes. */
  persistHints?: boolean
  /** Observations from this cycle's read phase, invalidated by intervening disk effects. */
  known?: Pick<ScanResult, 'hashes' | 'infos' | 'verified'>
  /** Status can inspect collisions while another process owns the write lock. */
  readOnly?: boolean
  /** Extra tracked files to hash per scan; `all` forces content reconciliation. */
  revalidate?: number | 'all'
  /** Rolling byte budget; one oversized candidate is admitted alone. Full scans bypass it. */
  revalidateBytes?: number
  /** Recheck paths discovered before a pull, even if their metadata still match. */
  verifyPaths?: ReadonlySet<string>
  /** Restored historical absence must not be inferred to authorize a move. */
  pairMoves?: boolean
  /** Restore review can pair exact bodies without inferring edited renames. */
  exactMovesOnly?: boolean
  /** During review, pair exact bytes only with a corroborated source. */
  reviewMoveSource?: (row: StateEntry) => Promise<boolean>
  /** The digest, `sha256` by default. Tests count its calls; hosts may cache by inode. */
  hash?: (bytes: Uint8Array) => Promise<string>
  log?: (message: string) => void
  /**
   * Whether something other than the scan keeps this delete or move, of or to `wirePath`, from
   * being sent for now. Such an op reads no file again to be sure of it, and is `unproven`.
   */
  withheld?: (op: CommitOp, wirePath: string) => boolean
  /**
   * The bytes a synced file last held, read by its entry: what a fresh note is compared with
   * to tell an edited rename from a delete and an unrelated create (`likeness.ts`). The engine
   * reads them from the server. Unset, or answering null, the two are never paired.
   */
  previous?: (entry: StateEntry) => Promise<Uint8Array | null>
}

/** Select a durable bounded content sweep without enumerating the vault again. */
export async function revalidationPaths(
  files: ReadonlyMap<string, FileInfo>,
  state: StateStore,
  opts: ScanOptions
): Promise<Set<string>> {
  if (!opts.revalidate) return new Set()
  const work = new ScanWork(opts)
  const candidates: string[] = []
  for (const path of files.keys()) {
    const checkpoint = work.step()
    if (checkpoint) await checkpoint
    candidates.push(path)
  }
  await work.sort(candidates, byPath)
  const after = (await state.getMeta?.('content-sweep-after')) ?? ''
  const later: string[] = [],
    earlier: string[] = []
  for (const path of candidates) {
    const checkpoint = work.step()
    if (checkpoint) await checkpoint
    ;(path > after ? later : earlier).push(path)
  }
  const ordered = chain(later, earlier)
  const selected: string[] = []
  let bytes = 0
  let visited: string | undefined
  for (const path of ordered) {
    const checkpoint = work.step()
    if (checkpoint) await checkpoint
    if (opts.revalidate !== 'all') {
      if (selected.length >= (opts.revalidate ?? 0)) break
      const limit = opts.revalidateBytes ?? 16 * 1024 * 1024
      if (files.get(path)!.size > limit) {
        if (selected.length > 0) break
        visited = path
        selected.push(path)
        break // A single oversized file must make durable progress, never share a pass.
      }
      if (bytes + files.get(path)!.size > limit) break
    }
    visited = path
    selected.push(path)
    bytes += files.get(path)!.size
  }
  checkCancellation(opts.signal)
  if (!opts.readOnly && visited !== undefined) await state.setMeta?.('content-sweep-after', visited)

  return work.set(selected)
}

/** The `reason` an `AbeleError` carries, or whatever the failure could say for itself. */
function reasonOf(error: unknown): string {
  if (error instanceof AbeleError && typeof error.details['reason'] === 'string') {
    return error.details['reason']
  }
  return error instanceof Error ? error.message : String(error)
}

/** Ordinal by code unit, so a scan's ops fall the same way on every host and locale. */
const byPath = (a: string, b: string): number => (a < b ? -1 : a > b ? 1 : 0)

/** The extension a path ends in, folded: `.MD` and `.md` are the same kind of file. */
const extensionOf = (path: string): string => splitPath(path).ext.toLowerCase()

/**
 * Which of several disk spellings of one wire path is the file.
 *
 * The one the state was written against wins, so a stray NFD twin of a synced NFC file can
 * never take that file's place and push its bytes under the entry's id. With nothing synced
 * there yet the ordinal-lowest spelling wins, which at least picks the same one every scan.
 */
async function chooseTwin(
  twins: FileInfo[],
  entry: StateEntry | undefined,
  work: ScanWork
): Promise<FileInfo> {
  let best = twins[0]!
  for (const twin of twins) {
    const checkpoint = work.step()
    if (checkpoint) await checkpoint
    if (twin.path === entry?.path) return twin
    if (byPath(twin.path, best.path) < 0) best = twin
  }
  return best
}

/**
 * Everything on disk that this device syncs, keyed by wire path.
 *
 * `present` holds every wire path the listing yielded, excluded ones included: a file the
 * settings skip is still there, and must not be mistaken for one that was deleted. The
 * exclusion is applied before twins are resolved, so an over-cap spelling of a path cannot
 * shadow the file this device does sync.
 */
async function walkTree(
  fs: FileSystem,
  filter: ScanFilter,
  entries: Map<string, StateEntry>,
  present: Set<string>,
  skip: (path: string, reason: string) => void,
  collisions: CaseCollision[],
  remembered: Map<string, { winner: string; losers: string[] }>,
  inventory: LocalPaths,
  misnamed: Misnamed[],
  work: ScanWork
): Promise<Map<string, FileInfo>> {
  const candidates = new Map<string, FileInfo[]>()
  for await (const listed of fs.list()) {
    const checkpoint = work.step()
    if (checkpoint) await checkpoint
    // The wire has no time before 1970. A host that reports one would have every batch the
    // file is in refused as a whole, so the clock starts at the epoch here whatever it says.
    const info = listed.mtime < 0 ? { ...listed, mtime: 0 } : listed
    let wirePath: string
    try {
      if (isEngineOwn(info.path)) continue
      wirePath = localToWire(info.path)
      // Engine-owned paths are not candidates for the wire, even if the wire forbids them.
      if (isEngineOwn(wirePath)) continue
    } catch (error) {
      skip(info.path, reasonOf(error))
      if (isMisnamed(info.path)) {
        const told =
          !isFolderIcon(info.path) && !filter.excluded(info.path.normalize('NFC'), info.size)
        misnamed.push({ info, told })
      }
      continue
    }
    present.add(wirePath)
    // The filter owns the engine's own paths too; the guard is here so no filter can lose them.
    if (isEngineOwn(wirePath)) continue
    const twins = candidates.get(wirePath)
    if (twins) twins.push(info)
    else candidates.set(wirePath, [info])
  }
  const files = new Map<string, FileInfo>()
  for (const [wirePath, twins] of candidates) {
    const checkpoint = work.step()
    if (checkpoint) await checkpoint
    if (inventory.blocked(wirePath)) continue
    const known = remembered.get(wirePath)
    if (known && !(await work.collect(twins, (t) => t.path === known.winner)).length) {
      const knownLosers = await work.set(known.losers)
      const losers = await work.collect(twins, (t) => knownLosers.has(t.path))
      if (losers.length) {
        for (const loser of losers) {
          const checkpoint = work.step()
          if (checkpoint) await checkpoint
          collisions.push({ path: loser.path, wirePath, with: known.winner })
        }
        continue
      }
    }
    if (twins.length === 1) {
      const twin = twins[0]!
      remembered.delete(wirePath)
      if (!filter.excluded(wirePath, twin.size)) files.set(wirePath, twin)
      continue
    }
    const excluded = new Map<FileInfo, boolean>()
    const isExcluded = (info: FileInfo): boolean => {
      let decision = excluded.get(info)
      if (decision === undefined) {
        decision = filter.excluded(wirePath, info.size)
        excluded.set(info, decision)
      }
      return decision
    }
    const eligible = await work.collect(twins, (t) => !isExcluded(t))
    const entry = entries.get(wirePath)
    const tracked = entry && (await work.collect(twins, (t) => t.path === entry.path))[0]
    const kept = tracked || (await chooseTwin(eligible.length ? eligible : twins, entry, work))
    if (twins.length > 1) {
      const losers: string[] = []
      for (const twin of twins) {
        const checkpoint = work.step()
        if (checkpoint) await checkpoint
        if (twin !== kept) losers.push(twin.path)
      }
      remembered.set(wirePath, {
        winner: kept.path,
        losers,
      })
    } else remembered.delete(wirePath)
    // Two spellings of one wire path: one is the file, the rest have nowhere on the wire to go.
    for (const twin of twins) {
      const checkpoint = work.step()
      if (checkpoint) await checkpoint
      if (twin !== kept) {
        if (!isExcluded(twin)) skip(twin.path, 'duplicate wire path')
        collisions.push({ path: twin.path, wirePath, with: kept.path })
      }
    }
    if (!isExcluded(kept)) files.set(wirePath, kept)
  }
  return files
}

/**
 * What was last synced, keyed by wire path.
 *
 * Excluded entries stay in: a file that has come back under the size cap is still that file,
 * and must modify its entry rather than create a second one under the same path. Exclusion
 * decides only whether an entry with no file on disk is deleted, which `scan` does below.
 */
async function readState(state: StateStore, work: ScanWork): Promise<Map<string, StateEntry>> {
  const entries = new Map<string, StateEntry>()
  for await (const entry of state.all()) {
    const checkpoint = work.step()
    if (checkpoint) await checkpoint
    if (isEngineOwn(entry.wirePath)) continue
    entries.set(entry.wirePath, entry)
  }
  return entries
}

/**
 * Which lost paths are renames of which fresh ones: `from` wire path → `to` wire path.
 *
 * First by sha, bucketed once on each side and paired only where a sha names exactly one
 * candidate in both — two files with the same content, both renamed, pair with nothing,
 * because guessing which became which would attach the wrong history to both. Buckets, not
 * a scan of the candidates per candidate: the first sync of a large vault is thousands of
 * fresh paths at once, on the host's UI thread.
 *
 * Then a rename that came with an edit: one lost path and one fresh path left over are that
 * same file only when both are notes of one extension and their text is clearly alike —
 * at least half their lines shared (`likeness.ts`). Pairing by elimination alone is unsafe: an unrelated note written as another was deleted would take
 * the deleted note's history, walk past the delete guard as a move, and have another device's
 * edits to the deleted note merged into it. Anything not paired here is a delete, which the
 * guard judges, and a create.
 *
 * `hold` is asked in between, about what no bytes have paired: which of those files are still
 * here under a name the wire refuses. They are neither compared with another note nor deleted,
 * and what is left without them is paired by sha once more.
 */
async function pairRenames(
  missing: StateEntry[],
  fresh: string[],
  hashes: Map<string, string>,
  hold: (lost: StateEntry[]) => Promise<ReadonlySet<StateEntry>>,
  sameFile: (lost: StateEntry, found: string) => Promise<boolean>,
  work: ScanWork,
  reviewMoveSource?: ScanOptions['reviewMoveSource'],
  exactMovesOnly?: boolean
): Promise<Map<string, string>> {
  const moves = new Map<string, string>()
  const moved = new Set<string>()
  const pairBySha = async (sources: StateEntry[], targets: string[]): Promise<void> => {
    const lost = new Map<string, StateEntry[]>()
    for (const entry of sources) {
      const checkpoint = work.step()
      if (checkpoint) await checkpoint
      const sha = entry.sha
      const bucket = lost.get(sha)
      if (bucket) bucket.push(entry)
      else lost.set(sha, [entry])
    }
    const found = new Map<string, string[]>()
    for (const path of targets) {
      const checkpoint = work.step()
      if (checkpoint) await checkpoint
      const sha = hashes.get(path)
      if (sha === undefined) continue
      const bucket = found.get(sha)
      if (bucket) bucket.push(path)
      else found.set(sha, [path])
    }
    for (const [sha, entries] of lost) {
      const checkpoint = work.step()
      if (checkpoint) await checkpoint
      const paths = found.get(sha)
      const source = entries[0]
      const target = paths?.[0]
      if (entries.length !== 1 || paths?.length !== 1 || !source || target === undefined) continue
      if (reviewMoveSource && !(await reviewMoveSource(source))) continue
      moves.set(source.wirePath, target)
      moved.add(target)
    }
  }
  await pairBySha(missing, fresh)

  const unpaired = await work.collect(missing, (entry) => !moves.has(entry.wirePath))
  const held = await hold(unpaired)
  // A held file is accounted for, which may leave its twin the only one of their bytes.
  if (held.size > 0)
    await pairBySha(
      await work.collect(unpaired, (entry) => !held.has(entry)),
      await work.collect(fresh, (path) => !moved.has(path))
    )
  const leftMissing = await work.collect(
    unpaired,
    (entry) => !held.has(entry) && !moves.has(entry.wirePath)
  )
  const leftFresh = await work.collect(fresh, (path) => !moved.has(path))
  const lostOne = leftMissing[0]
  const freshOne = leftFresh[0]
  if (
    !reviewMoveSource &&
    !exactMovesOnly &&
    leftMissing.length === 1 &&
    leftFresh.length === 1 &&
    lostOne &&
    freshOne &&
    extensionOf(lostOne.wirePath) === extensionOf(freshOne) &&
    (await sameFile(lostOne, freshOne))
  ) {
    moves.set(lostOne.wirePath, freshOne)
  }
  return moves
}

/**
 * Read the vault and say what to commit.
 *
 * A file whose `(size, mtime)` still match its state entry is unchanged and keeps that
 * entry's sha unhashed; anything else is hashed, and an equal sha is no op at all — the
 * caller refreshes the entry's mtime from `hashes` so the next scan is cheap again.
 *
 * The ops come out in the order they must be applied: deletes and moves first, so a move
 * lands on a path this very batch frees, then modifies, then creates.
 */
export async function scan(
  fs: FileSystem,
  state: StateStore,
  filter: ScanFilter,
  opts: ScanOptions = {}
): Promise<ScanResult> {
  const work = new ScanWork(opts)
  checkCancellation(opts.signal)
  const hash = opts.hash ?? sha256
  const hintEpoch = opts.persistHints ? (opts.hintEpoch ?? (await scanHintEpoch(state))) : ''
  const skipped: SkippedPath[] = []
  const skip = (path: string, reason: string): void => {
    skipped.push({ path, reason })
    opts.log?.(`scan: skipped ${path}: ${reason}`)
  }
  const heldMoveSources = new Set<string>()
  const protectedPaths =
    opts.recoveryPaths ?? (await recoveryScanPaths(state, false, { fs, paths: heldMoveSources }))
  if (protectedPaths.size) {
    const previousFilter = filter
    filter = {
      unresolved: previousFilter.unresolved,
      excluded: (path, size) =>
        protectedPaths.has(caseKey(path)) || previousFilter.excluded(path, size),
    }
  }
  const heldDirectories = await heldDirectoryPaths(state)
  if (heldDirectories.size) {
    const previousFilter = filter
    filter = {
      unresolved: previousFilter.unresolved,
      excluded: (path, size) => {
        let parent = path.normalize('NFC')
        for (;;) {
          if (heldDirectories.has(parent)) return true
          const slash = parent.lastIndexOf('/')
          if (slash < 0) break
          parent = parent.slice(0, slash)
        }
        return previousFilter.excluded(path, size)
      },
    }
    for (const path of heldDirectories) skip(path, 'directory move evidence is ambiguous')
  }

  const present = new Set<string>()
  const entries = await readState(state, work)
  const recreated = new Map<string, SourceRecreation>()
  const recreationKeys: string[] = state.metadataKeys
    ? await state.metadataKeys('pull-source-recreated:')
    : []
  if (!state.metadataKeys)
    for (const entry of entries.values()) {
      const checkpoint = work.step()
      if (checkpoint) await checkpoint
      recreationKeys.push(`pull-source-recreated:${entry.fileId}`)
    }
  for (const key of recreationKeys) {
    const checkpoint = work.step()
    if (checkpoint) await checkpoint
    const id = key.slice('pull-source-recreated:'.length)
    const entry = await state.byFileId(id)
    const record = entry && (await sourceRecreation(state, entry))
    if (record) recreated.set(entry!.wirePath, record)
  }
  const recreatedPaths = new Set<string>()
  for (const [path, record] of recreated) {
    const checkpoint = work.step()
    if (checkpoint) await checkpoint
    recreatedPaths.add(path)
    recreatedPaths.add(record.target.normalize('NFC'))
  }
  const inventory = await LocalPaths.read(fs, state, opts)
  checkCancellation(opts.signal)
  if (!opts.readOnly) await inventory.rememberDirectories(state, opts)
  const collisions: CaseCollision[] = await inventory.directoryCollisions(opts)
  const remembered = await rememberedCollisions(state)
  const misnamed: Misnamed[] = []
  const files = await walkTree(
    fs,
    filter,
    entries,
    present,
    skip,
    collisions,
    remembered,
    inventory,
    misnamed,
    work
  )
  for (const path of remembered.keys()) {
    const checkpoint = work.step()
    if (checkpoint) await checkpoint
    if (!present.has(path)) remembered.delete(path)
  }
  checkCancellation(opts.signal)
  if (!opts.readOnly) {
    const records: string[] = []
    for (const [path, record] of remembered) {
      const checkpoint = work.step()
      if (checkpoint) await checkpoint
      const losers: string[] = []
      for (const loser of record.losers) {
        const checkpoint = work.step()
        if (checkpoint) await checkpoint
        losers.push(JSON.stringify(loser))
      }
      records.push(
        `[${JSON.stringify(path)},{"winner":${JSON.stringify(record.winner)},"losers":[${losers.join(',')}]}]`
      )
    }
    await state.setMeta?.('normalization-collisions', `[${records.join(',')}]`)
  }

  // The names synced files still hold on this disk. A synced file that is gone frees its name,
  // so a case-only rename on a case-sensitive disk is still paired into a move below.
  const synced = new Map<string, string>()
  // A fresh file of the size of a gone one may be it renamed: it is read, not looked up.
  const goneSizes = new Set<number>()
  for (const entry of entries.values()) {
    const checkpoint = work.step()
    if (checkpoint) await checkpoint
    if (!present.has(entry.wirePath) || recreated.has(entry.wirePath)) goneSizes.add(entry.size)
    if (present.has(entry.wirePath) && !recreated.has(entry.wirePath))
      synced.set(caseKey(entry.wirePath), entry.wirePath)
  }

  const tracked = new Map<string, FileInfo>()
  if (opts.revalidate)
    for (const [path, info] of files) {
      const checkpoint = work.step()
      if (checkpoint) await checkpoint
      if (entries.has(path)) tracked.set(path, info)
    }
  const revalidate = opts.revalidate
    ? await revalidationPaths(tracked, state, opts)
    : new Set<string>()

  const hashes = new Map<string, string>()
  const diskPaths = new Map<string, string>()
  const infos = new Map<string, FileInfo>()
  const verified = new Set<string>()
  const digests = new ScanDigests(fs, state, {
    hints: opts.persistHints === true,
    readOnly: opts.readOnly,
    hash,
    signal: opts.signal,
  })
  const modifies: Array<{ path: string; op: CommitOp }> = []
  let fresh: string[] = []
  let unreadCandidate = false
  // What a file on its way to a conflict copy is, is known: it leaves no doubt about the others.
  const copying = opts.retries?.heldForCopies()
  for (const [wirePath, info] of files) {
    const checkpoint = work.step()
    if (checkpoint) await checkpoint
    checkCancellation(opts.signal)
    const entry = recreated.has(wirePath) ? undefined : entries.get(wirePath)
    if (opts.retries && !opts.retries.ready(wirePath, 'scan')) {
      if (entry === undefined && !copying?.has(wirePath)) unreadCandidate = true
      skip(info.path, 'waiting for file retry')
      continue
    }
    const observed = opts.known?.infos.get(wirePath)
    const known =
      !recreatedPaths.has(wirePath) &&
      opts.revalidate !== 'all' &&
      !opts.verifyPaths?.has(wirePath) &&
      observed?.path === info.path &&
      observed.size === info.size &&
      observed.mtime === info.mtime &&
      observed.ctime === info.ctime
        ? opts.known?.hashes.get(wirePath)
        : undefined
    const twin = entry ? undefined : synced.get(caseKey(wirePath))
    if (twin !== undefined) {
      collisions.push({ path: info.path, wirePath, with: twin })
      continue
    }
    if (
      entry &&
      !opts.retries?.has(wirePath, 'scan') &&
      known === undefined &&
      !revalidate.has(wirePath) &&
      !opts.verifyPaths?.has(wirePath) &&
      entry.size === info.size &&
      entry.mtime === info.mtime &&
      (!fs.trustedIndexIdentities ||
        entry.ctime === undefined ||
        info.ctime === undefined ||
        entry.ctime === info.ctime)
    ) {
      hashes.set(wirePath, entry.sha)
      diskPaths.set(wirePath, info.path)
      infos.set(wirePath, info)
      continue
    }
    let sha: string
    let contentVerified = false
    let readNow = false
    try {
      const hint =
        !recreatedPaths.has(wirePath) &&
        opts.persistHints &&
        !opts.retries?.has(wirePath, 'scan') &&
        opts.revalidate !== 'all' &&
        !opts.verifyPaths?.has(wirePath) &&
        !(typeof opts.revalidate === 'number' && revalidate.has(wirePath))
          ? await readScanHint(state, info, hintEpoch)
          : null
      if (known !== undefined) {
        sha = known
        contentVerified = opts.known?.verified?.has(wirePath) === true
      } else if (hint !== null) {
        sha = hint
        contentVerified = true
      } else {
        const whole =
          opts.revalidate === 'all' ||
          (!entry && goneSizes.has(info.size) && info.size <= EAGER_READ_CAP)
        readNow = whole || !fs.fingerprint
        const fingerprint = whole
          ? await freshFingerprintFile(fs, info.path, hash, opts.signal)
          : typeof opts.revalidate === 'number' && revalidate.has(wirePath)
            ? await sweepFingerprintFile(fs, info.path, info.size, hash, opts.signal)
            : await fingerprintFile(fs, info.path, hash, opts.signal)
        if (fingerprint.size !== info.size) throw new Error('file changed during scan')
        sha = fingerprint.sha
        contentVerified = true
        if (opts.persistHints && !opts.readOnly) {
          const after = await fs.stat(info.path)
          // Drain the verified hint for an already-issued read. Cancellation
          // stops the next path; it must not force this same content read on restart.
          if (after?.size === info.size && after.mtime === info.mtime && after.ctime === info.ctime)
            await writeScanHint(state, info, hintEpoch, sha)
        }
      }
    } catch (error) {
      checkCancellation(opts.signal)
      if (isFileFailure(error)) await opts.retries?.failed(wirePath, 'scan', error)
      // Read after list is a race: the file may be gone or locked. Leave it for the next scan.
      // Only a fresh path can be paired with a missing tracked file, including
      // across directories. An unread tracked path already has its own identity.
      if (entry === undefined) unreadCandidate = true
      skip(info.path, reasonOf(error))
      continue
    }
    await opts.retries?.succeeded(wirePath, 'scan')
    if (contentVerified) verified.add(wirePath)
    hashes.set(wirePath, sha)
    diskPaths.set(wirePath, info.path)
    infos.set(wirePath, info)
    if (!entry) {
      digests.note(info.path, sha, readNow)
      fresh.push(wirePath)
    } else if (sha !== entry.sha) {
      modifies.push({
        path: wirePath,
        op: {
          op: 'modify',
          file_id: entry.fileId,
          base_version_id: entry.versionId,
          sha,
          size: info.size,
          mtime: info.mtime,
        },
      })
    }
  }

  // An entry this device no longer syncs is left where it is: excluded files are not deleted
  // from the vault on the strength of a setting.
  // Absence/recreation evidence binds this identity to the observed move target.
  // If that target changed, leave both paths for review rather than guessing a move.
  const classified = new Map<string, string>()
  // The sizes of files whose bytes a delete or a move turned on and which could not be read.
  const doubted = new Set<number>()
  /** Take the digest of a fresh file from its bytes, if an earlier scan's is all there is. */
  const prove = async (path: string): Promise<void> => {
    const info = infos.get(path)
    if (!info || !digests.kept(info.path)) return
    try {
      hashes.set(path, await digests.of(info, true))
    } catch (error) {
      checkCancellation(opts.signal)
      doubted.add(info.size)
      fresh = fresh.filter((one) => one !== path)
      for (const map of [hashes, diskPaths, infos]) map.delete(path)
      verified.delete(path)
      skip(info.path, reasonOf(error))
    }
  }
  const freshPaths = await work.set(fresh)
  const blockedFresh = new Set<string>()
  for (const [wirePath, record] of recreated) {
    const checkpoint = work.step()
    if (checkpoint) await checkpoint
    const target = record.target.normalize('NFC')
    if (!opts.readOnly && freshPaths.has(target)) await prove(target)
    if (
      opts.pairMoves !== false &&
      freshPaths.has(target) &&
      hashes.get(target) === record.base.sha
    ) {
      classified.set(wirePath, target)
    } else {
      if (heldMoveSources.has(wirePath) && freshPaths.has(wirePath)) {
        if (!opts.readOnly) await prove(wirePath)
        const digest = hashes.get(wirePath)
        if (digest !== undefined && digest !== record.base.sha) {
          blockedFresh.add(target)
          continue
        }
      }
      for (const path of [wirePath, target]) {
        blockedFresh.add(path)
        skip(path, 'recreated source awaits move classification')
      }
    }
  }
  fresh = await work.collect(fresh, (path) => !blockedFresh.has(path))
  const missing: StateEntry[] = []
  const unresolvedSizes = new Set<number>()
  const unresolvedExtensions = new Set<string>()
  for (const info of filter.unresolved ?? []) {
    const checkpoint = work.step()
    if (checkpoint) await checkpoint
    unresolvedSizes.add(info.size)
    if (opts.previous && comparable(info.path) && info.size <= MAX_TEXT_BYTES)
      unresolvedExtensions.add(extensionOf(info.path))
  }
  const unresolvedRename = (entry: StateEntry) =>
    unresolvedSizes.has(entry.size) ||
    (entry.size <= MAX_TEXT_BYTES && unresolvedExtensions.has(extensionOf(entry.wirePath)))
  for (const entry of entries.values()) {
    const checkpoint = work.step()
    if (checkpoint) await checkpoint
    if (
      !inventory.blocked(entry.wirePath) &&
      (!recreated.has(entry.wirePath) || classified.has(entry.wirePath)) &&
      (!opts.retries || opts.retries.ready(entry.wirePath, 'scan')) &&
      (!present.has(entry.wirePath) || classified.has(entry.wirePath)) &&
      !filter.excluded(entry.wirePath, entry.size)
    )
      missing.push(entry)
  }
  await work.sort(fresh, byPath)
  await work.sort(missing, (a, b) => byPath(a.wirePath, b.wirePath))
  const classifiedTargets = await work.set(classified.values())
  const misnamedFolders = await work.collect(
    inventory.directoryPaths(),
    // Asked as a folder is left out: by what would be under it.
    (path) =>
      refusedName(path) !== null &&
      isMisnamed(path) &&
      !filter.excluded(`${path.normalize('NFC')}/name`, 0)
  )
  let held: ReadonlySet<StateEntry> = new Set()
  let unsyncable: UnsyncableName[] = []
  // A file renamed to a name the wire refuses is still here, and is no delete.
  const hold = async (lost: StateEntry[]): Promise<ReadonlySet<StateEntry>> => {
    const answer = await holdRenamed(
      misnamed,
      misnamedFolders,
      lost,
      (info) => digests.of(info),
      work,
      opts.signal
    )
    held = answer.held
    unsyncable = answer.unsyncable
    return held
  }
  const unclassified = await work.collect(missing, (entry) => !classified.has(entry.wirePath))
  const sameFile = async (lost: StateEntry, found: string): Promise<boolean> => {
    const path = diskPaths.get(found)
    if (
      opts.previous === undefined ||
      path === undefined ||
      !comparable(found) ||
      lost.size > MAX_TEXT_BYTES ||
      (infos.get(found)?.size ?? Infinity) > MAX_TEXT_BYTES
    )
      return false
    const before = await opts.previous(lost)
    try {
      return before !== null && alike(before, await fs.read(path))
    } catch (error) {
      checkCancellation(opts.signal)
      if (!opts.retries || !isFileFailure(error)) throw error
      await opts.retries.failed(found, 'scan', error)
      unreadCandidate = true
      skip(path, reasonOf(error))
      return false
    }
  }
  /** Which missing files are here under another name: held, or the source of a move. */
  const pair = async (): Promise<Map<string, string>> => {
    if (opts.pairMoves === false && !opts.reviewMoveSource) {
      await hold(unclassified)
      return new Map()
    }
    const targets = await work.collect(
      fresh,
      (path) => !classified.has(path) && !classifiedTargets.has(path)
    )
    return pairRenames(
      unclassified,
      targets,
      hashes,
      hold,
      sameFile,
      work,
      opts.reviewMoveSource,
      opts.exactMovesOnly
    )
  }
  /** The op of a missing file that is not held. */
  const opOf = ({ fileId, versionId }: StateEntry, to: string | undefined): CommitOp =>
    to === undefined
      ? { op: 'delete', file_id: fileId, base_version_id: versionId }
      : { op: 'move', file_id: fileId, base_version_id: versionId, to_path: to }
  // Asked once: what was passed over as withheld stays unproven, though its wait ends meanwhile.
  const answers = new Map<string, boolean>()
  const withheld = (entry: StateEntry, to: string | undefined): boolean => {
    if (!opts.withheld) return false
    const key = JSON.stringify([entry.fileId, to])
    const answer = answers.get(key) ?? opts.withheld(opOf(entry, to), to ?? entry.wirePath)
    answers.set(key, answer)
    return answer
  }
  let moves = await pair()
  // What kept digests have decided is decided once more, by the bytes, for as long as a delete
  // or a move that is ready to be sent turns on one of them.
  while (!opts.readOnly && digests.kept()) {
    let edited = false
    const ready = await work.collect(unclassified, (entry) => {
      const to = moves.get(entry.wirePath)
      if (
        held.has(entry) ||
        doubted.has(entry.size) ||
        (to === undefined && (unreadCandidate || unresolvedRename(entry)))
      )
        return false
      if (withheld(entry, to)) return false
      // Paired as the only two left: every other pair has a part in that.
      if (to !== undefined && hashes.get(to) !== entry.sha) edited = true
      return true
    })
    const sizes = await decidingSizes(edited ? unclassified : ready, unclassified, misnamed, work)
    const decides = (info: FileInfo | undefined): boolean =>
      info !== undefined && sizes.has(info.size) && digests.kept(info.path)
    const names = await work.collect(misnamed, ({ info }) => decides(info))
    const paths = await work.collect(fresh, (path) => decides(infos.get(path)))
    if (names.length === 0 && paths.length === 0) break
    for (const { info } of names) {
      const checkpoint = work.step()
      if (checkpoint) await checkpoint
      // One that cannot be read now holds what it may be.
      await digests.of(info, true).catch(() => checkCancellation(opts.signal))
    }
    for (const path of paths) {
      const checkpoint = work.step()
      if (checkpoint) await checkpoint
      await prove(path)
    }
    moves = await pair()
  }

  for (const [from, to] of classified) {
    const checkpoint = work.step()
    if (checkpoint) await checkpoint
    moves.set(from, to)
  }
  const ops: CommitOp[] = []
  const unproven = new Set<CommitOp>()
  const dirty = new Set<string>()
  for (const [path, record] of recreated) {
    const checkpoint = work.step()
    if (checkpoint) await checkpoint
    dirty.add(path)
    dirty.add(record.target.normalize('NFC'))
  }
  for (const entry of missing) {
    const checkpoint = work.step()
    if (checkpoint) await checkpoint
    if (moves.has(entry.wirePath)) continue
    if (
      !unreadCandidate &&
      !unresolvedRename(entry) &&
      !held.has(entry) &&
      !doubted.has(entry.size) &&
      (state.metadataKeys || !(await legacyPullDeleteHeld(state, entry.fileId)))
    ) {
      const op = opOf(entry, undefined)
      ops.push(op)
      if (withheld(entry, undefined)) unproven.add(op)
    }
    dirty.add(entry.wirePath)
  }
  for (const entry of missing) {
    const checkpoint = work.step()
    if (checkpoint) await checkpoint
    const to = moves.get(entry.wirePath)
    if (to === undefined) continue
    dirty.add(entry.wirePath)
    dirty.add(to)
    if (doubted.has(entry.size)) continue
    const op = opOf(entry, to)
    ops.push(op)
    if (!classified.has(entry.wirePath) && withheld(entry, to)) unproven.add(op)
    // A rename by sha needs nothing more; a rename that came with an edit needs its bytes.
    const info = files.get(to)
    const sha = hashes.get(to)
    if (info && sha !== undefined && sha !== entry.sha) {
      modifies.push({
        path: to,
        op: {
          op: 'modify',
          file_id: entry.fileId,
          base_version_id: entry.versionId,
          sha,
          size: info.size,
          mtime: info.mtime,
        },
      })
    }
  }
  await work.sort(modifies, (a, b) => byPath(a.path, b.path))
  for (const { path, op } of modifies) {
    const checkpoint = work.step()
    if (checkpoint) await checkpoint
    ops.push(op)
    dirty.add(path)
  }
  const movedTo = await work.set(moves.values())
  for (const wirePath of fresh) {
    const checkpoint = work.step()
    if (checkpoint) await checkpoint
    if (movedTo.has(wirePath)) continue
    const info = files.get(wirePath)
    const sha = hashes.get(wirePath)
    if (!info || sha === undefined) continue
    ops.push({ op: 'create', path: wirePath, sha, size: info.size, mtime: info.mtime })
    dirty.add(wirePath)
  }

  await work.sort(collisions, (a, b) => byPath(a.wirePath, b.wirePath))
  return {
    ops,
    hashes,
    diskPaths,
    infos,
    verified,
    dirty,
    skipped,
    collisions,
    unsyncable,
    unproven,
  }
}
