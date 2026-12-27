import {
  currentHeadOwners,
  journalRecoveryRestrictions,
  reconciliationByPath,
  releaseReconciliation,
  writeReconciliation,
} from './pullReconciliation.js'
import { generationOf, recordPull } from './pullHistory.js'
import { peerOwnershipAllowed, type PeerPublicationAccess } from './peerPublications.js'
import type { ConditionalFileOperation, FileInfo, FileSystem, FileVersion } from './fs.js'
import { freshFingerprintFile } from './fs.js'
import type { StateEntry, StateStore } from './state.js'
import { sha256 } from './hash.js'
import { EngineError } from './errors.js'
import { transact } from './stateTransaction.js'
import { MAX_CHUNK_BYTES } from './streaming.js'
import { checkCancellation } from './cancellation.js'
import { stoppableFileEffects } from './guard.js'
import { ScanWork, runSteps, scanScheduling, type ScanScheduling } from './scanWork.js'
import { pool } from './apply.js'
import { isFileFailure } from './fileRetry.js'
import { readCurrentHeads, type CurrentHeadClient } from './currentHeadInventory.js'

const SUMMARY = '.abele-sync/retained-removals/summary.json'
/** Owners changed since the summary was written, for a pull that replaces many files: each one
 * would otherwise rewrite the whole list. It names the summary it adds to by its hash, so
 * writing a new summary retires it in the same step. Only a summary that ends in a newline can
 * have one: a start after anything else reads the summary alone. */
const RECENT = '.abele-sync/retained-removals/recent.json'
const RECENT_OWNERS = 64
const DAY = 86400000
export interface RemovalRetentionPolicy extends ScanScheduling {
  maxBytes?: number
  now?: () => number
  log?: (message: string) => void
  peerPublications?: PeerPublicationAccess
  currentHead?: CurrentHeadClient
  preparedHead?: Awaited<ReturnType<typeof prepareRemovalHeads>>
  /** Startup scan reservations for captures whose disposition is still pending. */
  pendingCaptures?: { paths: Set<string>; fileIds: Set<string> }
}
export interface RemovalPublication {
  kind: 'installation' | 'stage'
  id: string
}
interface RetainedRemoval {
  id: string
  path: string
  victim: string
  capturedAt: number
  expected: FileVersion
  phase: 'prepared' | 'held' | 'committed' | 'restored'
  decision?: string
  /** This capture's decision was published with a peer reconciliation claim. */
  peerClaim?: true
  /** Durable ledger attribution if the transaction containing decision rolls back. */
  rollback?: { owner: string; base: StateEntry }
  publication?: RemovalPublication
  /** The displaced object was captured after a replacement was published.
   * Receiptless replacements already have authority to retain their old bytes. */
  replacement?: true
}
interface Decision {
  id: string
  base: StateEntry
  committed: boolean
  restricted?: true
}

/** Read the remote head before entering the shared filesystem effect turn. */
export async function prepareRemovalHeads(
  state: StateStore,
  client: CurrentHeadClient,
  signal?: AbortSignal,
  decisionKeys?: readonly string[]
) {
  const decisions = new Map<string, string>()
  const ids = new Set<string>()
  const keys = new Set(decisionKeys ?? (await removalDecisionKeys(state, signal)))
  if (!keys.size) return undefined
  const generation = await generationOf(state)
  for (const key of keys) {
    checkCancellation(signal)
    const raw = await state.getMeta?.(key)
    if (!raw) continue
    const decision = JSON.parse(raw) as Decision
    if (decision.committed) continue
    decisions.set(key, raw)
    ids.add(decision.base.fileId)
  }
  if (!ids.size) return undefined
  const head = (await client.state()).head_seq
  const heads = await readCurrentHeads(client, ids, head, signal, undefined, {
    skipDirectoryEffects: true,
  })
  return { generation, decisions, heads, head }
}
const decisionKey = (id: string) => `removal-decision:${id}`
const pointerKey = (base: StateEntry) => `removal-source:${base.fileId}`
const captureOwnerKey = 'removal-capture-owner'

async function removalDecisionKeys(state: StateStore, signal?: AbortSignal): Promise<string[]> {
  if (state.metadataKeys) return [...(await state.metadataKeys('removal-decision:'))]
  const keys: string[] = []
  if (state.getMeta)
    for await (const base of state.all()) {
      checkCancellation(signal)
      const owner = await state.getMeta(pointerKey(base))
      if (owner) keys.push(decisionKey(owner))
    }
  return keys
}

async function saveCaptureDecision(
  tx: StateStore,
  id: string,
  base: StateEntry,
  connection?: string
) {
  const decision: Decision = { id, base, committed: false }
  if (connection) {
    decision.restricted = true
    await writeReconciliation(tx, base.fileId, {
      schema: 1,
      connection,
      revision: id,
      generation: await generationOf(tx),
      fileId: base.fileId,
      paths: [base.path],
      baseline: base,
      incoming: null,
      artifacts: [{ kind: 'capture', id }],
    })
  }
  await tx.setMeta!(decisionKey(id), JSON.stringify(decision))
  await tx.setMeta!(pointerKey(base), id)
}

/** Call on the root before opening a peer verdict transaction. */
export async function prepareCaptureOwner(state: StateStore): Promise<void> {
  if (state.getMeta && state.setMeta && !(await state.getMeta(captureOwnerKey)))
    await state.setMeta(captureOwnerKey, crypto.randomUUID())
}
const same = (a: StateEntry, b: StateEntry) =>
  (['path', 'wirePath', 'fileId', 'versionId', 'sha', 'size', 'mtime'] as const).every(
    (key) => a[key] === b[key]
  )
/** An entry whose mtime no file has (`Staging.keep`) says the disk holds other bytes than it
 * names. There is nothing here a removal could capture: the copy is this device's to send. */
const describesFile = (expected: FileVersion): boolean => expected.mtime >= 0
// Adapters may be wrapped independently for pause/error/host guards. Serialize
// summary mutations across wrappers too; object identity is not vault identity.
interface RetentionRuntime {
  queue: Promise<unknown>
  volatile: Map<string, { base: StateEntry; committed: boolean }>
  /** Live cohorts are already durable, but their caller still owns settlement. */
  cohorts?: Map<string, number>
  /** Counts the summaries written by this process, whichever adapter wrote them. */
  summaries?: number
}
const runtimeKey = Symbol.for('abele.sync.removal-retention-runtime-v1')
const shared = globalThis as unknown as Record<symbol, RetentionRuntime | undefined>
const runtime: RetentionRuntime = (shared[runtimeKey] ??= {
  queue: Promise.resolve(),
  volatile: new Map(),
})
const volatile = runtime.volatile
const activeCohorts = (runtime.cohorts ??= new Map<string, number>())
function releaseCohort(id: string): void {
  const count = activeCohorts.get(id) ?? 0
  if (count <= 1) activeCohorts.delete(id)
  else activeCohorts.set(id, count - 1)
}
function exclusive<T>(work: () => Promise<T>): Promise<T> {
  const result = runtime.queue.then(work, work)
  runtime.queue = result.then(
    () => {},
    () => {}
  )
  return result
}

export interface RemovalCohortItem {
  operation: ConditionalFileOperation
  id?: string
  decision?: string
  peerClaim?: true
}

/** A bounded set of durable owners. Always await close in finally, after all
 * retain calls finish, before acknowledging a host-only removal. Core ledger
 * decisions remain independently durable and are never replaced by this handle.
 * Only operations supplied at preparation are admitted; authorization is still
 * checked after each conditional capture. Unused owners transfer no bytes. */
export interface RemovalCohort {
  retain(operation: ConditionalFileOperation): Promise<boolean>
  close(): Promise<void>
  /** Internal core lookup; returns no owner for a different content version. */
  owner(base: FileVersion & { path: string }): string | undefined
}

/** Additive host API: one prepared summary precedes every capture, one final
 * summary acknowledges the cohort. A crash uses those prepared owners and each
 * host conditional journal, without relying on the in-memory handle. */
export async function prepareRemovalCohort(
  fs: FileSystem,
  items: readonly RemovalCohortItem[],
  options: RemovalRetentionPolicy = {}
): Promise<RemovalCohort> {
  return exclusive(() => prepareCohort(fs, items, options))
}

/** Host bulk convenience: at most four captures, drain issued work on failure,
 * and acknowledge only after the cohort summary has durably settled. */
export async function retainRemovals(
  fs: FileSystem,
  operations: readonly ConditionalFileOperation[],
  options: RemovalRetentionPolicy = {}
): Promise<boolean[]> {
  const work = new ScanWork(options)
  const cohort = await prepareRemovalCohort(
    fs,
    await work.map(operations, (operation) => ({ operation })),
    options
  )
  const results = new Array<boolean>(operations.length)
  try {
    await pool(await work.collect(operations.entries()), 4, async ([at, op]) => {
      results[at] = await cohort.retain(op)
    })
    return results
  } finally {
    await cohort.close()
  }
}

async function prepareCohort(
  fs: FileSystem,
  items: readonly RemovalCohortItem[],
  options: RemovalRetentionPolicy
): Promise<RemovalCohort> {
  checkCancellation(options.signal)
  const work = new ScanWork(options)
  const rows = await retentionSnapshot(fs, options)
  const busy = new Set<string>(),
    ids = new Set<string>()
  for (const row of rows) {
    const pause = work.step()
    if (pause) await pause
    ids.add(row.id)
    if (row.phase !== 'committed' && row.phase !== 'restored') busy.add(row.path)
  }
  const owners = new Map<string, RetainedRemoval>()
  const requests = new Map<string, ConditionalFileOperation>()
  const unreadable = new Map<string, unknown>()
  for (const item of items) {
    const pause = work.step()
    if (pause) await pause
    const op = item.operation
    if (op.effect.kind !== 'remove' || op.effect.retainAt)
      throw new EngineError('protocol', 'expected public removal')
    if (!requests.has(op.path))
      requests.set(op.path, {
        ...op,
        expected: op.expected ? { ...op.expected } : null,
        effect: { ...op.effect },
      })
    if (busy.has(op.path) || owners.has(op.path) || op.expected === null) continue
    const id = item.id ?? crypto.randomUUID()
    if (ids.has(id)) throw new EngineError('conflict', 'duplicate removal owner')
    ids.add(id)
    let identity: string | null | undefined
    try {
      identity = op.expected.identity ?? (await fs.fileIdentity?.(op.path))
    } catch (error) {
      checkCancellation(options.signal)
      if (!isFileFailure(error) && !(error instanceof EngineError && error.code === 'conflict'))
        throw error
      // Defer a per-path failure to its ordinary placement/retry boundary. No
      // capture has happened, and other members can still prepare safely.
      unreadable.set(op.path, error)
      continue
    }
    if (identity === null) continue
    const row: RetainedRemoval = {
      id,
      path: op.path,
      victim: `.abele-sync/retained-removals/${id}/victim`,
      capturedAt: timestamp(options.now?.() ?? Date.now()),
      expected: { ...op.expected, ...(identity ? { identity } : {}) },
      phase: 'prepared',
      ...(item.decision ? { decision: item.decision } : {}),
      ...(item.peerClaim ? { peerClaim: true } : {}),
    }
    owners.set(op.path, row)
    rows.push(row)
  }
  // Validate before publication, including caller-supplied IDs and paths.
  await runSteps(decodeSnapshotSteps(rows), work)
  if (owners.size) await save(fs, rows)
  const registered: string[] = []
  try {
    const drain = new ScanWork({ yieldTask: options.yieldTask })
    for (const row of owners.values()) {
      const pause = drain.step()
      if (pause) await pause
      activeCohorts.set(row.id, (activeCohorts.get(row.id) ?? 0) + 1)
      registered.push(row.id)
    }
  } catch (error) {
    for (const id of registered) releaseCohort(id)
    throw error
  }
  let closed = false,
    closing: Promise<void> | undefined
  const used = new Set<string>(),
    removed = new Set<string>()
  const running = new Set<Promise<unknown>>()
  const owner = (base: FileVersion & { path: string }) => {
    const row = owners.get(base.path)
    return row &&
      row.expected.sha === base.sha &&
      row.expected.size === base.size &&
      row.expected.mtime === base.mtime &&
      (base.identity === undefined ||
        row.expected.identity === undefined ||
        row.expected.identity === base.identity)
      ? row.id
      : undefined
  }
  const retain = async (op: ConditionalFileOperation): Promise<boolean> => {
    op = { ...op, expected: op.expected ? { ...op.expected } : null, effect: { ...op.effect } }
    if (closed) throw new EngineError('conflict', 'removal cohort closed')
    const pause = work.step()
    if (pause) await pause
    while (running.size >= 4) await Promise.race(running).catch(() => {})
    if (closed) throw new EngineError('conflict', 'removal cohort closed')
    checkCancellation(options.signal)
    if (op.effect.kind !== 'remove' || op.effect.retainAt)
      throw new EngineError('protocol', 'expected public removal')
    const request = requests.get(op.path)
    if (!request || busy.has(op.path)) return false
    if (unreadable.has(op.path)) throw unreadable.get(op.path)
    if (request.expected === null)
      return op.expected === null ? ((await fs.conditionalFile?.(op)) ?? false) : false
    if (
      !op.expected ||
      op.expected.sha !== request.expected.sha ||
      op.expected.size !== request.expected.size ||
      op.expected.mtime !== request.expected.mtime
    )
      return false
    const row = owners.get(op.path)
    if (!row)
      return (await fs.stat(op.path)) === null
        ? ((await fs.conditionalFile?.({ ...op, expected: null })) ?? false)
        : false
    if (owner({ ...op.expected, path: op.path }) !== row?.id || used.has(row.id)) return false
    used.add(row.id)
    // The durable prepared proof remains sufficient if close is interrupted.
    op.expected = {
      ...op.expected,
      ...(row.expected.identity ? { identity: row.expected.identity } : {}),
    }
    row.expected = { ...op.expected }
    const task = executeRetained(
      fs,
      op,
      row,
      async () => {},
      async () => {
        removed.add(row.id)
      },
      async () => {},
      () => options.now?.() ?? Date.now(),
      !!options.peerPublications
    )
    running.add(task)
    try {
      return await task
    } finally {
      running.delete(task)
    }
  }
  return {
    owner,
    retain,
    close: () =>
      (closing ??= (async () => {
        closed = true
        await Promise.allSettled(running)
        try {
          await exclusive(async () => {
            if (!owners.size) return
            const latest = await retentionSnapshot(fs, { yieldTask: options.yieldTask })
            const merged: RetainedRemoval[] = []
            // Drain ownership publication even if pause arrived during capture.
            const drain = new ScanWork({ yieldTask: options.yieldTask })
            for (const current of latest) {
              const pause = drain.step()
              if (pause) await pause
              const row = owners.get(current.path)
              if (row?.id !== current.id) {
                merged.push(current)
                continue
              }
              // A durable handover by another reader must never be downgraded
              // to this handle's earlier in-memory held/prepared phase.
              if (current.phase === 'committed' || current.phase === 'restored') {
                merged.push(current)
                continue
              }
              if (removed.has(row.id)) continue
              if (!used.has(row.id) && (await fs.stat(row.victim)) === null) continue
              merged.push(row)
            }
            await save(fs, merged)
          })
        } finally {
          const cleanup = new ScanWork()
          for (const row of owners.values()) {
            const pause = cleanup.step()
            if (pause) await pause
            releaseCohort(row.id)
            if (!used.has(row.id) || removed.has(row.id)) volatile.delete(row.id)
          }
        }
      })()),
  }
}

/** One metadata summary; startup never walks or hashes retention contents. */
export async function retentionSnapshot(
  fs: FileSystem,
  options: ScanScheduling = {}
): Promise<RetainedRemoval[]> {
  const { base, recent } = await readOwners(fs, options)
  return recent.size === 0 ? [...base.values()] : [...new Map([...base, ...recent]).values()]
}

export async function replacesCapturedRemoval(
  fs: FileSystem,
  path: string,
  base?: Pick<StateEntry, 'fileId' | 'versionId' | 'sha'>
): Promise<boolean> {
  const identity = await fs.fileIdentity?.(path)
  if (identity == null) return false
  for (const row of await retentionSnapshot(fs)) {
    if (
      row.path !== path ||
      row.phase !== 'committed' ||
      (base &&
        (row.expected.sha !== base.sha ||
          !('fileId' in row.expected) ||
          row.expected.fileId !== base.fileId ||
          !('versionId' in row.expected) ||
          row.expected.versionId !== base.versionId))
    )
      continue
    const victim = await fs.fileIdentity?.(row.victim)
    if (victim != null && victim !== identity) return true
  }
  return false
}

type Owners = ReadonlyMap<string, RetainedRemoval>
interface RetentionRecord {
  /** The summary's hash; null when there is none yet. */
  sha: string | null
  /** Whether owners may be recorded beside it. */
  open: boolean
  base: Owners
  recent: Owners
}
async function readText(fs: FileSystem, path: string): Promise<string> {
  if (!fs.openRead) return new TextDecoder().decode(await fs.read(path))
  const source = await fs.openRead(path),
    decoder = new TextDecoder(),
    pieces: string[] = []
  try {
    for (let offset = 0; offset < source.size;) {
      const bytes = await source.read(offset, Math.min(MAX_CHUNK_BYTES, source.size - offset))
      if (!bytes.length) throw new EngineError('io', 'truncated removal summary')
      offset += bytes.length
      pieces.push(decoder.decode(bytes, { stream: true }))
    }
    pieces.push(decoder.decode())
    await source.assertUnchanged()
    return pieces.join('')
  } finally {
    await source.close()
  }
}
const byId = (rows: readonly RetainedRemoval[]): Owners => new Map(rows.map((row) => [row.id, row]))
async function readOwners(
  fs: FileSystem,
  options: ScanScheduling,
  known?: Pick<RetentionRecord, 'sha' | 'open' | 'base'>
): Promise<RetentionRecord> {
  if (!known) {
    if ((await fs.stat(SUMMARY)) === null)
      return { sha: null, open: false, base: new Map(), recent: new Map() }
    const text = await readText(fs, SUMMARY)
    known = {
      sha: await sha256(new TextEncoder().encode(text)),
      open: text.endsWith('\n'),
      base: byId(await runSteps(decodeSnapshotSteps(JSON.parse(text)), new ScanWork(options))),
    }
  }
  const recent =
    !known.open || (await fs.stat(RECENT)) === null
      ? []
      : decodeRecentOwners(JSON.parse(await readText(fs, RECENT)), known.sha!)
  return { ...known, recent: byId(recent) }
}
/** The owners a `recent.json` adds to the summary of this hash; none when it is of another. */
export function decodeRecentOwners(raw: unknown, summarySha: string): RetainedRemoval[] {
  const file = raw as { summary?: unknown; owners?: unknown } | null
  if (!file || typeof file !== 'object' || typeof file.summary !== 'string')
    throw new EngineError('io', 'invalid removal retention summary')
  return file.summary === summarySha ? decodeRetentionSnapshot(file.owners) : []
}

/** Summaries parsed already, per adapter. The rows are shared: replace them, never change them. */
const parsed = new WeakMap<
  FileSystem,
  { summaries: number; info: FileInfo; sha: string; open: boolean; base: Owners }
>()
async function knownOwners(fs: FileSystem, options: ScanScheduling = {}): Promise<RetentionRecord> {
  const info = await fs.stat(SUMMARY)
  const summaries = runtime.summaries ?? 0
  const had = parsed.get(fs)
  if (
    had &&
    info &&
    had.summaries === summaries &&
    had.info.size === info.size &&
    had.info.mtime === info.mtime &&
    had.info.ctime === info.ctime
  )
    return readOwners(fs, options, had)
  const record = await readOwners(fs, options)
  if (info && record.sha !== null && summaries === (runtime.summaries ?? 0))
    parsed.set(fs, { ...record, summaries, info, sha: record.sha })
  return record
}
/** Victims that may still hold these bytes, without reading the whole list for each question. */
export async function retainedCopies(
  fs: FileSystem,
  sha: string,
  options: ScanScheduling = {}
): Promise<Readonly<RetainedRemoval>[]> {
  const { base, recent } = await knownOwners(fs, options)
  const found: RetainedRemoval[] = []
  for (const row of base.values())
    if (row.expected.sha === sha && !recent.has(row.id)) found.push(row)
  for (const row of recent.values()) if (row.expected.sha === sha) found.push(row)
  return found
}
/** Record a few changed owners beside the summary, or in it once there are many. */
async function saveChanged(
  fs: FileSystem,
  record: RetentionRecord,
  changed: readonly RetainedRemoval[]
): Promise<void> {
  const recent = new Map([...record.recent, ...byId(changed)])
  if (!record.open || recent.size > RECENT_OWNERS) {
    // Left by a summary this one could come to equal; nothing reads it now.
    if (!record.open && (await fs.stat(RECENT)) !== null) await fs.remove(RECENT)
    return save(fs, [...new Map([...record.base, ...recent]).values()], '\n')
  }
  const file = { summary: record.sha, owners: [...recent.values()] }
  await fs.writeAtomic(RECENT, new TextEncoder().encode(JSON.stringify(file)), Date.now())
}
export function decodeRetentionSnapshot(raw: unknown): RetainedRemoval[] {
  return runSteps(decodeSnapshotSteps(raw))
}
function* decodeSnapshotSteps(raw: unknown): Generator<void, RetainedRemoval[]> {
  if (!Array.isArray(raw)) throw new EngineError('io', 'invalid removal retention summary')
  const ids = new Set<string>()
  for (const row of raw) {
    yield
    if (
      !row ||
      typeof row !== 'object' ||
      typeof row.id !== 'string' ||
      !/^[a-zA-Z0-9-]{1,128}$/.test(row.id) ||
      ids.has(row.id) ||
      typeof row.path !== 'string' ||
      row.path.startsWith('/') ||
      row.path.split('/').some((part: string) => !part || part === '.' || part === '..') ||
      row.path.includes('\\') ||
      /[\u0000-\u001f\u007f]/.test(row.path) ||
      row.victim !== `.abele-sync/retained-removals/${row.id}/victim` ||
      !Number.isSafeInteger(row.capturedAt) ||
      row.capturedAt < 0 ||
      !['prepared', 'held', 'committed', 'restored'].includes(row.phase) ||
      !row.expected ||
      !Number.isSafeInteger(row.expected.size) ||
      row.expected.size < 0 ||
      !Number.isSafeInteger(row.expected.mtime) ||
      row.expected.mtime < 0 ||
      !/^[a-f0-9]{64}$/.test(row.expected.sha) ||
      (row.expected.identity !== undefined && typeof row.expected.identity !== 'string') ||
      (row.decision !== undefined &&
        row.decision !== decisionKey(row.id) &&
        row.decision !== `volatile-removal:${row.id}`) ||
      (row.peerClaim !== undefined &&
        (row.peerClaim !== true || row.decision !== decisionKey(row.id))) ||
      (row.rollback !== undefined &&
        (!row.rollback ||
          row.decision !== decisionKey(row.id) ||
          typeof row.rollback.owner !== 'string' ||
          !/^[a-zA-Z0-9-]{1,128}$/.test(row.rollback.owner) ||
          row.rollback.base?.path !== row.path ||
          typeof row.rollback.base.fileId !== 'string' ||
          typeof row.rollback.base.versionId !== 'string' ||
          typeof row.rollback.base.wirePath !== 'string' ||
          !/^[a-f0-9]{64}$/.test(row.rollback.base.sha) ||
          !Number.isSafeInteger(row.rollback.base.size) ||
          !Number.isSafeInteger(row.rollback.base.mtime))) ||
      (row.replacement !== undefined && row.replacement !== true) ||
      (row.publication !== undefined &&
        (!row.publication ||
          !['installation', 'stage'].includes(row.publication.kind) ||
          typeof row.publication.id !== 'string' ||
          !/^[a-zA-Z0-9-]{1,128}$/.test(row.publication.id)))
    )
      throw new EngineError('io', 'invalid removal retention owner')
    ids.add(row.id)
  }
  return raw as RetainedRemoval[]
}
async function save(fs: FileSystem, rows: RetainedRemoval[], end = '') {
  const written = () => (runtime.summaries = (runtime.summaries ?? 0) + 1)
  // Counted on both sides: a list read while this is written belongs to neither count.
  written()
  try {
    await fs.writeAtomic(SUMMARY, new TextEncoder().encode(JSON.stringify(rows) + end), Date.now())
  } finally {
    written()
  }
}
function timestamp(value: number): number {
  if (!Number.isSafeInteger(value) || value < 0)
    throw new EngineError('protocol', 'invalid retention clock')
  return value
}
async function version(fs: FileSystem, path: string): Promise<FileVersion | null> {
  const info = await fs.stat(path)
  if (!info) return null
  const identity = await fs.fileIdentity?.(path)
  const content = await freshFingerprintFile(fs, path, sha256)
  const after = await fs.stat(path)
  if (!after) return null
  if (
    info.size !== content.size ||
    after.size !== content.size ||
    info.mtime !== after.mtime ||
    (identity !== undefined && identity !== (await fs.fileIdentity?.(path)))
  )
    throw new EngineError('conflict', 'retained object changed during verification')
  return {
    size: content.size,
    mtime: info.mtime,
    sha: content.sha,
    ...(identity ? { identity } : {}),
  }
}
export async function retainedVictimMatches(
  fs: FileSystem,
  row: RetainedRemoval
): Promise<boolean> {
  const got = await version(fs, row.victim)
  return (
    got !== null &&
    got.size === row.expected.size &&
    got.mtime === row.expected.mtime &&
    got.sha === row.expected.sha &&
    (row.expected.identity === undefined || got.identity === row.expected.identity)
  )
}
async function restore(
  fs: FileSystem,
  row: RetainedRemoval,
  authorize?: (path: string) => Promise<boolean>,
  editedOrphan = false
): Promise<boolean> {
  const current = await version(fs, row.victim)
  if (!current) return !editedOrphan
  if (editedOrphan && current.sha === row.expected.sha && current.size === row.expected.size)
    return false
  // conditional move publishes exclusively; ordinary host move may check then overwrite.
  for (let n = editedOrphan ? 1 : 0; n < 100; n++) {
    const to =
      n === 0 ? row.path : `${row.path}.sync-conflict-${row.id}${n === 1 ? '' : `-${n - 1}`}`
    if ((await fs.stat(to)) !== null) continue
    if (authorize && !(await authorize(to))) return false
    if (
      await fs.conditionalFile?.({
        path: row.victim,
        expected: current,
        effect: { kind: 'move', to },
      })
    )
      return true
    // A concurrent writer changed the capture. Preserve it for another recovery.
    if ((await fs.stat(to)) === null) return false
  }
  return false
}

/** Host entry point. Capture is reversible; an optional core decision owns eligibility.
 * No public unlink or authorization-to-unlink interval exists. */
export async function retainRemoval(
  fs: FileSystem,
  op: ConditionalFileOperation,
  options: {
    id?: string
    decision?: string
    now?: number
    clock?: () => number
    peerAware?: boolean
    /** The verified old object can remain private after an interrupted effect. */
    keepCaptured?: true
    peerClaim?: true
    rollback?: RetainedRemoval['rollback']
  } = {}
): Promise<boolean> {
  op = {
    ...op,
    expected: op.expected === null ? null : { ...op.expected },
    effect: { ...op.effect },
  }
  if (op.effect.kind !== 'remove') throw new EngineError('protocol', 'expected removal')
  return exclusive(async () => {
    const rows = await retentionSnapshot(fs)
    // A sequenced replacement can have its own victim at a path already
    // captured for a different identity. The effect still checks authorization.
    for (const row of rows) {
      if (row.path !== op.path || row.phase === 'committed' || row.phase === 'restored') continue
      if (options.peerAware) {
        // A stopped allocation with no victim has transferred no bytes.
        // Leave its record for its owner and let the next capture authorize itself.
        if (
          row.phase === 'prepared' &&
          !activeCohorts.has(row.id) &&
          (await fs.stat(row.victim)) === null
        )
          continue
        if (
          row.expected.identity &&
          op.expected?.identity &&
          row.expected.identity !== op.expected.identity
        )
          continue
      }
      return false
    }
    if (op.expected === null || (await fs.stat(op.path)) === null)
      return (await fs.conditionalFile?.({ ...op, expected: null })) ?? false
    const id = options.id ?? crypto.randomUUID()
    const row: RetainedRemoval = {
      id,
      path: op.path,
      victim: `.abele-sync/retained-removals/${id}/victim`,
      capturedAt: timestamp(options.clock?.() ?? options.now ?? Date.now()),
      expected: op.expected,
      phase: 'prepared',
      ...(options.decision ? { decision: options.decision } : {}),
      ...(options.peerClaim ? { peerClaim: true } : {}),
      ...(options.keepCaptured ? { replacement: true } : {}),
      ...(options.rollback ? { rollback: options.rollback } : {}),
    }
    rows.push(row)
    await save(fs, rows)
    return executeRetained(
      fs,
      op,
      row,
      () => save(fs, rows),
      () =>
        save(
          fs,
          rows.filter((one) => one.id !== id)
        ),
      () => save(fs, rows),
      () => options.clock?.() ?? options.now ?? Date.now(),
      options.peerAware
    )
  })
}

// A still-pending terminal effect can finish an exact capture whose victim
// landed before the capture summary recorded its committed phase.
export async function finishRetainedArrival(
  fs: FileSystem,
  path: string,
  incoming: { sha: string; size: number },
  authorize: () => Promise<boolean>
): Promise<boolean> {
  return exclusive(async () => {
    const rows = await retentionSnapshot(fs)
    for (const row of rows) {
      if (
        row.path !== path ||
        row.decision ||
        row.publication ||
        (row.phase !== 'prepared' && row.phase !== 'held') ||
        row.expected.sha !== incoming.sha ||
        row.expected.size !== incoming.size ||
        !(await retainedVictimMatches(fs, row))
      )
        continue
      if (!(await authorize())) return false
      row.phase = 'committed'
      await save(fs, rows)
      return true
    }
    return false
  })
}

async function executeRetained(
  fs: FileSystem,
  op: ConditionalFileOperation,
  row: RetainedRemoval,
  held: () => Promise<void>,
  dropped: () => Promise<void>,
  committed: () => Promise<void>,
  clock: () => number,
  peerAware = false
): Promise<boolean> {
  let captured: boolean | undefined
  try {
    // Bind the object selected for capture to a fresh ownership check. An
    // equal-byte replacement between the check and the effect must fail the
    // host's conditional object comparison before it leaves its public name.
    if (
      peerAware &&
      ((fs.fileIdentity && !op.expected?.identity) || !op.authorize || !(await op.authorize()))
    ) {
      await dropped()
      return false
    }
    captured = await fs.conditionalFile?.({
      path: op.path,
      expected: op.expected,
      effect: fs.conditionalCapture
        ? { kind: 'remove', retainAt: row.victim }
        : { kind: 'move', to: row.victim },
    })
  } catch (error) {
    // An allocation with no transferred victim owns no bytes. The host's
    // conditional journal still owns any interrupted internal capture.
    if ((await fs.stat(row.victim)) === null) await dropped()
    throw error
  }
  if (!captured) {
    if ((await fs.stat(row.victim)) === null) await dropped()
    return false
  }
  row.phase = 'held'
  const capturedIdentity = await fs.fileIdentity?.(row.victim)
  if (row.expected.identity === undefined && capturedIdentity)
    row.expected = { ...row.expected, identity: capturedIdentity }
  row.capturedAt = timestamp(clock())
  await held()
  let accepted = false
  try {
    accepted = (!op.authorize || (await op.authorize())) && (await retainedVictimMatches(fs, row))
  } finally {
    if (!accepted && (await restore(fs, row, peerAware ? op.authorize : undefined))) {
      await fs.removeDirectory?.(row.victim.slice(0, row.victim.lastIndexOf('/')))
      await dropped()
    }
  }
  if (!accepted) return false
  if (!row.decision) {
    row.phase = 'committed'
    await committed()
  }
  return true
}

export async function captureRemoval(
  fs: FileSystem,
  state: StateStore,
  base: StateEntry,
  authorize: () => Promise<boolean>,
  now?: number,
  capturedIdentity?: string | null,
  expected: FileVersion = base,
  signal?: AbortSignal,
  cohort?: RemovalCohort,
  peers?: PeerPublicationAccess
): Promise<boolean> {
  base = { ...base }
  expected = { ...expected }
  if (!fs.conditionalFile) return false
  if (peers?.reconciliationOwner && (!state.getMeta || !state.setMeta))
    throw new EngineError('io', 'reconciliation storage unavailable')
  const preparedId = cohort?.owner({ ...expected, path: base.path })
  if (preparedId) {
    checkCancellation(signal)
    if (!(await authorize())) return false
    const identity =
      capturedIdentity !== undefined ? capturedIdentity : await fs.fileIdentity?.(base.path)
    await state.setMeta?.(`pull-base:${base.path}`, JSON.stringify({ base }))
    if (identity === null || (await fs.stat(base.path)) === null)
      return await fs.conditionalFile({
        path: base.path,
        expected: null,
        effect: { kind: 'remove' },
        authorize,
      })
    // A changed claim is not permission to fall back to a new owner.
    if (state.getMeta && state.setMeta) {
      const raw = await state.getMeta(decisionKey(preparedId))
      const decision = raw ? (JSON.parse(raw) as Decision) : null
      if (
        !decision ||
        decision.id !== preparedId ||
        decision.committed ||
        !same(decision.base, base) ||
        (await state.getMeta(pointerKey(base))) !== preparedId
      )
        return false
    }
    return cohort!.retain({
      path: base.path,
      expected: { ...expected, ...(identity ? { identity } : {}) },
      effect: { kind: 'remove' },
      authorize,
    })
  }
  await recoverRemovals(fs, state, { signal, peerPublications: peers }, base.path)
  checkCancellation(signal)
  if (!(await authorize())) return false
  // The pointer is keyed by identity, not spelling or version. An absent
  // alias must not acknowledge an outstanding capture for its predecessor.
  const priorCapture = await state.getMeta?.(pointerKey(base))
  if (priorCapture) {
    const raw = await state.getMeta?.(decisionKey(priorCapture))
    if (!raw || !same((JSON.parse(raw) as Decision).base, base)) return false
  }
  const id = crypto.randomUUID(),
    key = decisionKey(id)
  const identity =
    capturedIdentity !== undefined ? capturedIdentity : await fs.fileIdentity?.(base.path)
  const absent = identity === null || (await fs.stat(base.path)) === null
  if (!absent && !describesFile(expected)) return false
  await exclusive(async () => {
    await state.setMeta?.(`pull-base:${base.path}`, JSON.stringify({ base }))
  })
  if (absent || (await fs.stat(base.path)) === null)
    return await retainRemoval(fs, {
      path: base.path,
      expected: null,
      effect: { kind: 'remove' },
      authorize,
    })
  if (!state.getMeta || !state.setMeta) {
    volatile.set(id, { base, committed: false })
    let captured = false
    try {
      captured = await retainRemoval(
        fs,
        {
          path: base.path,
          expected: { ...expected, ...(identity ? { identity } : {}) },
          effect: { kind: 'remove' },
          authorize,
        },
        { id, decision: `volatile-removal:${id}`, now, peerAware: !!peers }
      )
      return captured
    } finally {
      if (!captured) volatile.delete(id)
    }
  }
  const claimed = await exclusive(() =>
    transact(state, async (tx) => {
      if (await tx.getMeta!(pointerKey(base))) return false
      await saveCaptureDecision(tx, id, base, peers?.reconciliationOwner)
      return true
    })
  )
  if (!claimed) return false
  const owner = peers ? await state.getMeta(captureOwnerKey) : null
  let captured = false
  try {
    captured = await retainRemoval(
      fs,
      {
        path: base.path,
        expected: { ...expected, ...(identity ? { identity } : {}) },
        effect: { kind: 'remove' },
        authorize,
      },
      {
        id,
        decision: key,
        now,
        peerAware: !!peers,
        ...(peers?.reconciliationOwner ? { peerClaim: true } : {}),
        rollback: owner ? { owner, base } : undefined,
      }
    )
    return captured
  } finally {
    if (!captured && !(await retentionSnapshot(fs)).some((row) => row.id === id))
      await transact(state, async (tx) => {
        const raw = await tx.getMeta!(key)
        if (
          raw &&
          (JSON.parse(raw) as Decision).id === id &&
          !(JSON.parse(raw) as Decision).committed
        ) {
          if ((JSON.parse(raw) as Decision).restricted)
            await releaseReconciliation(tx, base.fileId, id)
          await tx.setMeta!(key, null)
        }
        if ((await tx.getMeta!(pointerKey(base))) === id) await tx.setMeta!(pointerKey(base), null)
      })
  }
}

/** Prepare the independent core ledger claims atomically, then the physical
 * owners, before the first capture. A crash between those publications owns no
 * transferred bytes and ordinary allocation recovery retires the claims. */
export async function prepareCaptureCohort(
  fs: FileSystem,
  state: StateStore,
  bases: readonly StateEntry[],
  policy: RemovalRetentionPolicy = {}
): Promise<RemovalCohort> {
  const options = { ...scanScheduling(state), ...policy }
  if (
    bases.length &&
    options.peerPublications?.reconciliationOwner &&
    (!state.getMeta || !state.setMeta)
  )
    throw new EngineError('io', 'reconciliation storage unavailable')
  if (bases.length) {
    const work = new ScanWork(options)
    await recoverRemovals(
      fs,
      state,
      options,
      await work.set(await work.map(bases, (base) => base.path))
    )
  }
  return exclusive(async () => {
    const work = new ScanWork(options)
    const items: RemovalCohortItem[] = []
    const claims: Array<{ id: string; base: StateEntry }> = []
    const paths = new Set<string>()
    await transact(state, async (tx) => {
      for (const entry of bases) {
        const pause = work.step()
        if (pause) await pause
        if (paths.has(entry.path) || !describesFile(entry)) continue
        paths.add(entry.path)
        const base = { ...entry },
          id = crypto.randomUUID()
        const current = await tx.byFileId(base.fileId)
        if (!current || !same(current, base)) continue
        if (state.getMeta && state.setMeta) {
          if (await tx.getMeta!(pointerKey(base))) continue
          await saveCaptureDecision(tx, id, base, options.peerPublications?.reconciliationOwner)
        }
        claims.push({ id, base })
        items.push({
          id,
          decision: state.getMeta && state.setMeta ? decisionKey(id) : `volatile-removal:${id}`,
          ...(options.peerPublications?.reconciliationOwner ? { peerClaim: true } : {}),
          operation: { path: base.path, expected: base, effect: { kind: 'remove' } },
        })
      }
    })
    const cohort = await prepareCohort(fs, items, options)
    if (!state.getMeta || !state.setMeta) {
      const drain = new ScanWork()
      for (const claim of claims) {
        const pause = drain.step()
        if (pause) await pause
        if (cohort.owner(claim.base) === claim.id)
          volatile.set(claim.id, { base: claim.base, committed: false })
      }
    }
    return cohort
  })
}

/** A replacement's displaced object shares its installation/stage owner's
 * acknowledgement; moving its private alias does not dispose of any bytes. */
export async function retainPublishedVictim(
  fs: FileSystem,
  source: string,
  path: string,
  expected: FileVersion,
  publication?: RemovalPublication
): Promise<void> {
  await exclusive(async () => {
    const id = crypto.randomUUID()
    const row: RetainedRemoval = {
      id,
      path,
      victim: `.abele-sync/retained-removals/${id}/victim`,
      expected,
      capturedAt: Date.now(),
      phase: 'prepared',
      replacement: true,
      ...(publication ? { publication } : {}),
    }
    await saveChanged(fs, await knownOwners(fs), [{ ...row }])
    if (
      !(await fs.conditionalFile?.({
        path: source,
        expected,
        effect: { kind: 'move', to: row.victim },
      }))
    )
      throw new EngineError('conflict', 'displaced publication object changed')
    row.phase = publication ? 'held' : 'committed'
    const capturedIdentity = await fs.fileIdentity?.(row.victim)
    if (row.expected.identity === undefined && capturedIdentity)
      row.expected = { ...row.expected, identity: capturedIdentity }
    row.capturedAt = Date.now()
    await saveChanged(fs, await knownOwners(fs), [row])
  })
}

/** Called only when the installation/stage owner retires after its decision.
 * Persist the local retention handover before removing that owner's evidence. */
export async function acknowledgePublication(
  fs: FileSystem,
  publication: RemovalPublication
): Promise<void> {
  await exclusive(async () => {
    const record = await knownOwners(fs)
    const changed: RetainedRemoval[] = []
    const settle = ({ publication: owner, ...row }: RetainedRemoval) => {
      if (owner?.kind !== publication.kind || owner.id !== publication.id) return
      changed.push({
        ...row,
        ...(row.phase === 'prepared' ? { capturedAt: Date.now() } : {}),
        phase: 'committed',
      })
    }
    for (const row of record.base.values()) if (!record.recent.has(row.id)) settle(row)
    for (const row of record.recent.values()) settle(row)
    if (changed.length) await saveChanged(fs, record, changed)
  })
}

/** Check whether a path restriction is the capture this baseline will settle. */
export async function ownsRemovalCapture(
  state: StateStore,
  base: StateEntry,
  revision: string
): Promise<boolean> {
  if ((await state.getMeta?.(pointerKey(base))) !== revision) return false
  const raw = await state.getMeta?.(decisionKey(revision))
  if (!raw) return false
  const decision = JSON.parse(raw) as Decision
  return decision.restricted === true && decision.id === revision && same(decision.base, base)
}

/** Publish in the SAME transaction as the caller's ledger transition. */
export async function commitRemoval(
  state: StateStore,
  base: StateEntry,
  fs?: FileSystem
): Promise<void> {
  if (!state.getMeta || !state.setMeta) {
    const owners = fs
      ? (await retentionSnapshot(fs)).flatMap((row) => {
          const owner = volatile.get(row.id)
          return row.decision === `volatile-removal:${row.id}` && owner && same(owner.base, base)
            ? [owner]
            : []
        })
      : []
    if (owners.length > 1) throw new EngineError('conflict', 'ambiguous removal owner')
    const owner = owners[0]
    if (owner)
      state.afterCommit?.(() => {
        owner.committed = true
      })
    return
  }
  const id = await state.getMeta?.(pointerKey(base))
  if (!id) return
  const key = decisionKey(id),
    raw = await state.getMeta?.(key)
  if (!raw) throw new EngineError('conflict', 'removal owner disappeared')
  const decision = JSON.parse(raw) as Decision
  if (decision.id !== id || !same(decision.base, base))
    throw new EngineError('conflict', 'removal owner changed')
  if (decision.restricted) await releaseReconciliation(state, base.fileId, id)
  await state.setMeta!(key, JSON.stringify({ ...decision, committed: true }))
  // The immutable decision owns its capture after publication. The source
  // selector must no longer bind a later version of the same file identity.
  await state.setMeta!(pointerKey(base), null)
}

/** Root recovery, outside all transactions. Ownership transfers to the local
 * summary only after the ledger decision has been reloaded as committed. */
export async function recoverRemovals(
  fs: FileSystem,
  state?: StateStore,
  policy: RemovalRetentionPolicy = {},
  onlyPath?: string | ReadonlySet<string>
): Promise<void> {
  fs = stoppableFileEffects(fs, () => policy.signal)
  // Standalone preparation and recovery run in the same engine turn.
  const decisionKeys =
    state &&
    policy.currentHead &&
    !policy.preparedHead &&
    !policy.peerPublications &&
    (state.metadataKeys || onlyPath === undefined)
      ? await removalDecisionKeys(state, policy.signal)
      : undefined
  const preparedHead =
    policy.preparedHead ??
    (state && policy.currentHead
      ? await prepareRemovalHeads(state, policy.currentHead, policy.signal, decisionKeys)
      : undefined)
  await exclusive(async () => {
    checkCancellation(policy.signal)
    const selected = typeof onlyPath === 'string' ? new Set([onlyPath]) : onlyPath
    let rows = await retentionSnapshot(fs, policy)
    const work = new ScanWork(policy)
    const ownedIds = new Set<string>()
    for (const row of rows) {
      await work.step()
      if (row.decision === decisionKey(row.id)) ownedIds.add(row.id)
    }
    const now = timestamp(policy.now?.() ?? Date.now()),
      cap = policy.maxBytes ?? 1024 * 1024 * 1024
    if (!Number.isSafeInteger(cap) || cap < 0)
      throw new EngineError('protocol', 'invalid retention byte limit')
    // A crash can leave a claim before allocation, or a peer can settle the
    // shared summary after commit but before this ledger retires its decision.
    const allocations = await work.set(
      decisionKeys ?? (await state?.metadataKeys?.('removal-decision:')) ?? []
    )
    if (decisionKeys === undefined && state?.getMeta && !state.metadataKeys)
      for await (const base of state.all()) {
        await work.step()
        if (selected !== undefined && !selected.has(base.path)) continue
        const id = await state.getMeta(pointerKey(base))
        if (id) allocations.add(decisionKey(id))
      }
    for (const key of allocations) {
      await work.step()
      const raw = await state!.getMeta!(key)
      if (!raw) continue
      const decision = JSON.parse(raw) as Decision
      if (ownedIds.has(decision.id)) continue
      if (selected !== undefined && !selected.has(decision.base.path)) continue
      await transact(state!, async (tx) => {
        if ((await tx.getMeta!(key)) !== raw) return
        checkCancellation(policy.signal)
        if (decision.restricted) await releaseReconciliation(tx, decision.base.fileId, decision.id)
        await tx.setMeta!(key, null)
        if ((await tx.getMeta!(pointerKey(decision.base))) === decision.id) {
          checkCancellation(policy.signal)
          await tx.setMeta!(pointerKey(decision.base), null)
        }
      })
    }
    // Publish ALL settled phases before retiring ANY corresponding decision.
    // If interrupted before this barrier, every prepared owner is still replayable.
    let phaseChanged = false
    const decisions = new Map<
      string,
      { raw: string | null; decision: Decision | null; ephemeral: boolean }
    >()
    const owner = policy.peerPublications ? await state?.getMeta?.(captureOwnerKey) : null
    const journalBlocks =
      rows.length > 0 && state ? await journalRecoveryRestrictions(state) : undefined
    for (const row of rows) {
      const pause = work.step()
      if (pause) await pause
      if (activeCohorts.has(row.id) || (selected !== undefined && !selected.has(row.path))) continue
      if (row.publication) {
        if (row.phase !== 'prepared' || (await fs.stat(row.victim)) !== null) continue
        row.phase = 'restored'
        delete row.publication
        phaseChanged = true
      }
      const ephemeral = row.decision?.startsWith('volatile-removal:') === true
      const live = ephemeral ? volatile.get(row.id) : undefined
      if (row.decision && !state && !ephemeral) continue
      let raw = row.decision && !ephemeral ? ((await state!.getMeta?.(row.decision)) ?? null) : null
      let decision = raw ? (JSON.parse(raw) as Decision) : null
      // The standalone absent head can acknowledge an already captured base
      // while current-head recovery still owns the other name of its move.
      const absentMoveRevision =
        state &&
        !policy.peerPublications &&
        decision &&
        preparedHead?.decisions.get(row.decision ?? '') === raw &&
        preparedHead.generation === (await generationOf(state)) &&
        preparedHead.heads &&
        !preparedHead.heads.has(decision.base.fileId)
          ? (await currentHeadOwners(state)).get(decision.base.fileId)
          : undefined
      const pathAvailable = async (ledger: StateStore, path: string, settlingAbsent = false) =>
        (await reconciliationByPath(ledger, path)).every(
          (claim) =>
            claim.fileId === decision?.base.fileId &&
            (claim.revision === row.id || (settlingAbsent && claim.revision === absentMoveRevision))
        )
      // Another claim can fence public writes while our empty allocation still
      // needs cleanup. With no victim, retiring that allocation touches no file.
      if (
        state &&
        !decision?.committed &&
        (row.phase === 'held' || row.phase === 'prepared') &&
        (journalBlocks?.(decision?.base.fileId, [row.path]) ||
          (!(await pathAvailable(state, row.path, true)) &&
            !(
              ((!row.decision && !row.publication) ||
                (decision?.id === row.id && decision.base.path === row.path)) &&
              row.phase === 'prepared' &&
              (await fs.stat(row.victim)) === null
            )))
      )
        continue
      const rolledBack = row.rollback && row.rollback.owner === owner ? row.rollback.base : null
      // Separate connections can share the retention namespace. Only the
      // ledger that owns an unresolved capture may put its bytes back.
      const ownerUnknown =
        policy.peerPublications &&
        row.decision &&
        !decision &&
        !live &&
        !rolledBack &&
        row.phase !== 'committed' &&
        row.phase !== 'restored'
      // Released records can lack durable attribution after a rollback.
      // Publish edited bytes under a conflict name without claiming the source.
      let editedOrphan = !!ownerUnknown && !!state && !row.rollback && !row.replacement
      // Effect-specific recovery can use a lookup that masks the claim it may pass.
      // Only a full recovery pass can establish that all peer claims are gone.
      if (ownerUnknown && row.peerClaim && !row.publication) {
        if (
          selected !== undefined ||
          (await policy.peerPublications?.lookupReconciliation?.({ path: row.path }))?.status !==
            'none'
        )
          continue
        const victim = await version(fs, row.victim)
        if (!victim) row.phase = 'restored'
        else if (victim.sha === row.expected.sha && victim.size === row.expected.size) {
          row.expected = { ...row.expected, ...victim, identity: victim.identity }
          row.phase = 'committed'
          // Give the newly settled orphan a full recovery window.
          row.capturedAt = now
        } else editedOrphan = true
        phaseChanged = true
      } else if (ownerUnknown && !editedOrphan) continue
      // An unchanged victim can stay private if the remote identity is gone.
      // A replacement at the public path belongs to the next inventory.
      if (
        state &&
        preparedHead &&
        preparedHead.decisions.get(row.decision ?? '') === raw &&
        decision &&
        !decision.committed &&
        (row.phase === 'held' || row.phase === 'prepared') &&
        row.decision === decisionKey(decision.id) &&
        decision.id === row.id &&
        decision.base.path === row.path &&
        (await retainedVictimMatches(fs, row))
      ) {
        const base = decision.base
        const generation = await generationOf(state)
        const heads = preparedHead.generation === generation ? preparedHead.heads : null
        if (!heads) continue
        if (!heads.has(base.fileId)) {
          const settled = await transact(state, async (tx) => {
            const current = await tx.byFileId(base.fileId)
            if (
              (await tx.getMeta?.(row.decision!)) !== raw ||
              (await tx.getMeta?.(pointerKey(base))) !== row.id ||
              (await generationOf(tx)) !== generation ||
              !(await pathAvailable(tx, row.path, true)) ||
              (await journalRecoveryRestrictions(tx))(base.fileId, [row.path])
            )
              return false
            checkCancellation(policy.signal)
            // The capture owns the old victim. A newer ledger row settles with its own tombstone.
            if (current && same(current, base)) {
              await tx.delete(base.path)
              await recordPull(
                tx,
                {
                  file_id: base.fileId,
                  version_id: base.versionId,
                  seq: preparedHead.head,
                },
                true,
                generation
              )
            }
            await commitRemoval(tx, base, fs)
            const eviction = `pull-evict:${base.fileId}`
            if ((await tx.getMeta?.(eviction)) === JSON.stringify(base)) {
              checkCancellation(policy.signal)
              await tx.setMeta?.(eviction, null)
            }
            return true
          })
          if (!settled) continue
          decision = { ...decision, committed: true }
          raw = JSON.stringify(decision)
        }
      }
      decisions.set(row.id, { raw, decision, ephemeral })
      if (row.phase !== 'committed' && row.phase !== 'restored') {
        if (row.phase === 'prepared') row.capturedAt = now
        if (row.replacement) {
          if ((await fs.stat(row.victim)) === null) row.phase = 'restored'
          else {
            const identity = await fs.fileIdentity?.(row.victim)
            if (row.expected.identity === undefined && identity)
              row.expected = { ...row.expected, identity }
            row.phase = 'committed'
          }
        } else if (live?.committed || (decision?.id === row.id && decision.committed))
          row.phase = 'committed'
        else if (
          await restore(
            fs,
            row,
            state
              ? async (path) =>
                  !journalBlocks?.(decision?.base.fileId, [path]) &&
                  (await pathAvailable(state, path)) &&
                  (await peerOwnershipAllowed(
                    policy.peerPublications,
                    state,
                    [{ path }, ...(decision?.restricted ? [{ fileId: decision.base.fileId }] : [])],
                    {
                      row: path === row.path ? (decision?.base ?? rolledBack ?? null) : null,
                    }
                  ))
              : undefined,
            editedOrphan
          )
        )
          row.phase = 'restored'
        phaseChanged = true
      }
    }
    if (phaseChanged) await save(fs, rows)
    const gone = new Set<string>()
    let cleaned = false
    for (const row of rows) {
      const pause = work.step()
      if (pause) await pause
      const observed = decisions.get(row.id)
      if (!observed || (row.phase !== 'committed' && row.phase !== 'restored')) continue
      const { raw, decision, ephemeral } = observed
      let retired = true
      if (row.decision && raw) {
        retired = await transact(state!, async (tx) => {
          if ((await tx.getMeta?.(row.decision!)) !== raw) return false
          checkCancellation(policy.signal)
          if (decision?.restricted)
            await releaseReconciliation(tx, decision.base.fileId, decision.id)
          await tx.setMeta!(row.decision!, null)
          if (row.phase === 'restored' && decision) {
            const eviction = `pull-evict:${decision.base.fileId}`
            // A rolled-back capture leaves no eviction to acknowledge.
            if ((await tx.getMeta?.(eviction)) === JSON.stringify(decision.base)) {
              checkCancellation(policy.signal)
              await tx.setMeta!(eviction, null)
            }
          }
          if ((await tx.getMeta?.(pointerKey(decision!.base))) === row.id) {
            checkCancellation(policy.signal)
            await tx.setMeta!(pointerKey(decision!.base), null)
          }
          return true
        })
      }
      if (!retired) continue
      if (row.decision) {
        if (ephemeral) volatile.delete(row.id)
        delete row.decision
        delete row.peerClaim
        delete row.rollback
        cleaned = true
      }
      if (row.phase === 'restored') {
        await fs.removeDirectory?.(row.victim.slice(0, row.victim.lastIndexOf('/')))
        gone.add(row.id)
        cleaned = true
      }
    }
    if (cleaned) {
      rows = await work.collect(rows, (row) => !gone.has(row.id))
      await save(fs, rows)
    }
    if (policy.pendingCaptures)
      for (const row of rows) {
        await work.step()
        if (row.phase !== 'committed' && row.phase !== 'restored') {
          const base = decisions.get(row.id)?.decision?.base ?? row.rollback?.base
          policy.pendingCaptures.paths.add(row.path)
          if (base) {
            policy.pendingCaptures.paths.add(base.wirePath)
            policy.pendingCaptures.fileIds.add(base.fileId)
          }
        }
      }
    // Standalone departure replay owns recovery of its capture, not the host's
    // reclamation policy. Cycle/host maintenance supplies that policy separately.
    if (onlyPath !== undefined) return
    let total = 0
    for (const row of rows) {
      const pause = work.step()
      if (pause) await pause
      total += row.expected.size
    }
    const ordered = await work.collect(rows)
    await work.sort(ordered, (a, b) => a.capturedAt - b.capturedAt || a.id.localeCompare(b.id))
    gone.clear()
    for (const row of ordered) {
      await work.step()
      if (
        activeCohorts.has(row.id) ||
        row.phase !== 'committed' ||
        now - row.capturedAt < DAY ||
        (total <= cap && now - row.capturedAt < 7 * DAY)
      )
        continue
      if (!(await retainedVictimMatches(fs, row))) {
        if (
          !(await restore(
            fs,
            row,
            state && policy.peerPublications
              ? (path) =>
                  peerOwnershipAllowed(policy.peerPublications, state, [{ path }], { row: null })
              : undefined
          ))
        )
          continue
      } else {
        // The public name is never touched. D-163 accepts writers held open past
        // this final proof/reclamation; earlier writes are preserved above.
        await fs.remove(row.victim)
      }
      total -= row.expected.size
      await fs.removeDirectory?.(row.victim.slice(0, row.victim.lastIndexOf('/')))
      gone.add(row.id)
    }
    if (gone.size) await save(fs, await work.collect(rows, (row) => !gone.has(row.id)))
    if (total > cap)
      policy.log?.(
        `removal retention: ${total} bytes exceeds ${cap}; victims younger than 24 hours remain protected`
      )
  })
}
