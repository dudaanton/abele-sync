import type { PeerEffectTurn } from './peerPublications.js'
import { hostPathRefusal, assertHostPath, HostPathAdmissionError } from './pathAdmission.js'
import { ScanWork, parents, scanScheduling, type ScanScheduling } from './scanWork.js'
import { replayAuthority } from './replayAuthority.js'
import { transact } from './stateTransaction.js'
import { authoredDirectory, markDirectoryOrigin } from './journalOrigin.js'
import { GENERATION_KEY } from './restoreGeneration.js'
import { PUSH_BATCH_LIMITS } from './pushBatches.js'
import { checkCancellation } from './cancellation.js'
import {
  AbeleError,
  caseKey,
  neutralPath,
  V2CommitOpSchema,
  V2ManifestItemSchema,
  PathSchema,
  ErrorCodeSchema,
  type V2CommitOp,
  type V2ManifestItem,
  type CommitOpResult,
} from '@abele/sync-protocol'
import type { Refusal } from './pusher.js'
import { z } from 'zod'
import type { FileInfo, FileSystem } from './fs.js'
import type { StateEntry, StateStore } from './state.js'
import { LocalPaths, wirePath } from './localPaths.js'
import { ChangedDuringScan, ScanDigests } from './scanHints.js'
import { holdRenamed, isMisnamed, misnamedFiles, type Misnamed } from './unsyncable.js'

const KEY = 'v2-directories'
export { KEY as DIRECTORY_STATE_KEY }
const REVIEW_KEY = 'v2-directory-review'
/** The folders found deleted here whose files' deletes are not all through yet. */
const LEAVING_KEY = 'v2-directory-leaving'
const LeavingSchema = z.object({
  cursor: z.number(),
  generation: z.string().nullable(),
  folders: z.array(z.string()),
})
/** What was filed of the deleted folders, unless the ledger has been put back since. */
async function readLeaving(state: StateStore, cursor: number) {
  const raw = await state.getMeta?.(LEAVING_KEY)
  const saved = raw ? LeavingSchema.parse(JSON.parse(raw)) : null
  return saved === null ||
    cursor < saved.cursor ||
    saved.generation !== ((await state.getMeta?.(GENERATION_KEY)) ?? null)
    ? null
    : saved
}

/**
 * Whether a missing file went with a folder this very ledger found deleted. A run cut off half
 * way through the folder's files leaves the server advanced by its own deletes, which is no sign
 * of a restored profile. Each of those deletes still names the version it is of.
 */
export async function wentWithFolder(
  state: StateStore,
  cursor: number
): Promise<(path: string) => boolean> {
  const saved = await readLeaving(state, cursor)
  if (saved === null) return () => false
  const folders = new Set(saved.folders)
  return (path) => {
    for (const parent of parents(path)) if (folders.has(parent)) return true
    return false
  }
}
const DocumentSchema = z
  .object({
    schemaVersion: z.literal(2).optional(),
    incoming: z.array(V2ManifestItemSchema).optional(),
    incomingReasons: z
      .record(
        z.string(),
        z.object({ versionId: z.string().min(1), path: PathSchema, reason: z.string() }).strict()
      )
      .optional(),
    incomingSeq: z
      .record(z.string(), z.number().int().nonnegative().max(Number.MAX_SAFE_INTEGER))
      .optional(),
    tombstones: z
      .array(
        z
          .object({
            fileId: z.string().min(1),
            seq: z.number().int().positive().max(Number.MAX_SAFE_INTEGER),
          })
          .strict()
      )
      .optional(),
    refused: z
      .array(
        z
          .object({
            path: PathSchema,
            code: ErrorCodeSchema,
            message: z.string(),
            direction: z.enum(['push', 'pull']),
            host: z.literal(true).optional(),
            evidence: z.literal(true).optional(),
            source: PathSchema.optional(),
            candidateIdentity: z.string().min(1).optional(),
          })
          .strict()
      )
      .optional(),
    directories: z.array(
      z
        .object({
          file_id: z.string().min(1),
          version_id: z.string().min(1),
          path: PathSchema,
          kind: z.literal('directory'),
          mtime: z.number().int().nonnegative().max(Number.MAX_SAFE_INTEGER),
          identity: z.string().min(1),
          localPath: z.string().min(1).optional(),
        })
        .strict()
    ),
    pending: z
      .object({
        key: z.string().min(1),
        op: V2CommitOpSchema,
        identity: z.string().min(1),
        localPath: z.string().min(1).optional(),
      })
      .strict()
      .optional(),
    removals: z.array(
      z.union([
        z.string().min(1),
        z
          .object({ localPath: z.string().min(1), identity: z.string().min(1), path: PathSchema })
          .strict(),
      ])
    ),
  })
  .strict()
type DirectoryItem = Extract<V2ManifestItem, { kind: 'directory' }>
export interface DirectoryReadback {
  matches(item: DirectoryItem): boolean
  invalidate(fileId: string): void
}
interface LocalDirectory extends DirectoryItem {
  identity: string
  localPath?: string
}
interface Document {
  incomingReasons?: Record<string, { versionId: string; path: string; reason: string }>
  incomingSeq?: Record<string, number>
  schemaVersion?: 2
  incoming?: V2ManifestItem[]
  tombstones?: Array<{ fileId: string; seq: number }>
  refused?: DirectoryRefusal[]
  directories: LocalDirectory[]
  pending?: { key: string; op: V2CommitOp; identity: string; localPath?: string }
  removals: Array<string | { localPath: string; identity: string; path: string }>
}

/** Scheduling refusals may be reset before a run can prepare. Keep the last
 * reason bound to the immutable incoming identity, independently of eligibility. */
async function rememberIncomingReasons(doc: Document, scheduling: ScanScheduling = {}) {
  const work = new ScanWork(scheduling)
  const refusals = new Map(
    doc.refused?.filter((row) => row.direction === 'pull').map((row) => [row.path, row])
  )
  const reasons: NonNullable<Document['incomingReasons']> = {}
  for (const item of doc.incoming ?? []) {
    await work.step()
    const refusal = refusals.get(item.path),
      previous = doc.incomingReasons?.[`i:${item.file_id}`]
    if (refusal)
      reasons[`i:${item.file_id}`] = {
        versionId: item.version_id,
        path: item.path,
        reason: refusal.message,
      }
    else if (previous?.versionId === item.version_id && previous.path === item.path)
      reasons[`i:${item.file_id}`] = previous
  }
  if (Object.keys(reasons).length) doc.incomingReasons = reasons
  else delete doc.incomingReasons
}

async function parseDocument(raw: string, scheduling: ScanScheduling = {}): Promise<Document> {
  const value: unknown = JSON.parse(raw)
  if (
    !value ||
    typeof value !== 'object' ||
    !('directories' in value) ||
    !Array.isArray(value.directories)
  )
    return DocumentSchema.parse(value) as Document
  // Preserve the strict envelope while validating every potentially vault-wide
  // collection with the same cancellation/time budget.
  const arrays = {
    directories: DocumentSchema.shape.directories.element,
    incoming: DocumentSchema.shape.incoming.unwrap().element,
    tombstones: DocumentSchema.shape.tombstones.unwrap().element,
    refused: DocumentSchema.shape.refused.unwrap().element,
    removals: DocumentSchema.shape.removals.element,
  }
  const records = {
    incomingReasons: DocumentSchema.shape.incomingReasons.unwrap().valueType,
    incomingSeq: DocumentSchema.shape.incomingSeq.unwrap().valueType,
  }
  const rawFields = value as Record<string, unknown>,
    envelope = { ...rawFields }
  for (const key of Object.keys(arrays)) if (Array.isArray(rawFields[key])) envelope[key] = []
  for (const key of Object.keys(records))
    if (rawFields[key] && typeof rawFields[key] === 'object' && !Array.isArray(rawFields[key]))
      envelope[key] = {}
  const doc = DocumentSchema.parse(envelope) as Document
  const parsed = doc as unknown as Record<string, unknown>
  const work = new ScanWork(scheduling)
  for (const [key, schema] of Object.entries(arrays)) {
    const rows = rawFields[key]
    if (!Array.isArray(rows)) continue
    const result: unknown[] = []
    for (const row of rows) {
      await work.step()
      result.push(schema.parse(row))
    }
    parsed[key] = result
  }
  for (const [key, schema] of Object.entries(records)) {
    const rows = rawFields[key]
    if (!rows || typeof rows !== 'object' || Array.isArray(rows)) continue
    const result: Record<string, unknown> = Object.create(null)
    for (const [id, row] of Object.entries(rows)) {
      await work.step()
      result[id] = schema.parse(row)
    }
    parsed[key] = result
  }
  return doc
}

export interface DirectoryRefusal extends Refusal {
  host?: true
  path: string
  direction: 'push' | 'pull'
  /** Recomputed on every directory scan, unlike an explicit server refusal. */
  evidence?: true
  source?: string
  candidateIdentity?: string
}

const placementRefusals = new WeakMap<
  StateStore,
  { raw: string | null; paths: Map<string, DirectoryRefusal> }
>()
/** Recovery can run before a client's directory cache is prepared. Cache by the
 * exact durable image, never by a run's age or a prior successful placement. */
async function directoryRefusals(state: StateStore) {
  const raw = (await state.getMeta?.(KEY)) ?? null
  let cached = placementRefusals.get(state)
  if (!cached || cached.raw !== raw) {
    const rows =
      raw === null ? [] : ((await parseDocument(raw, scanScheduling(state))).refused ?? [])
    cached = { raw, paths: new Map(rows.map((row) => [row.path, row])) }
    placementRefusals.set(state, cached)
  }
  return cached.paths
}

export async function hasStoredDirectoryRefusals(state: StateStore): Promise<boolean> {
  return (await directoryRefusals(state)).size > 0
}

export async function storedDirectoryRefusal(
  state: StateStore,
  paths: Iterable<string>,
  hostDestination?: string | null
) {
  const refused = await directoryRefusals(state)
  for (const path of paths) {
    let parent = wirePath(path)
    for (;;) {
      const refusal = refused.get(parent)
      // Host admission constrains a destination, never a previous name or tombstone.
      // Other directory refusals remain authority barriers for every touched path.
      if (refusal && !(refusal.host && hostDestination !== undefined && path !== hostDestination))
        return refusal
      const slash = parent.lastIndexOf('/')
      if (slash < 0) break
      parent = parent.slice(0, slash)
    }
  }
  return undefined
}

/** Scanner protection shares the same durable image as the directory decision. */
export async function heldDirectoryPaths(state: StateStore): Promise<Set<string>> {
  const raw = await state.getMeta?.(KEY)
  if (raw == null) return new Set()
  const doc = await parseDocument(raw, scanScheduling(state))
  return new Set(doc.refused?.filter((row) => row.evidence).map((row) => row.path))
}

export async function waitingDirectories(
  state: StateStore
): Promise<import('./fileRetry.js').WaitingFile[]> {
  const raw = await state.getMeta?.(KEY)
  if (raw == null) return []
  const doc = await parseDocument(raw, scanScheduling(state))
  const refusals = new Map(
    doc.refused?.filter((row) => row.direction === 'pull').map((row) => [row.path, row])
  )
  return (doc.incoming ?? []).map((item) => {
    const refusal = refusals.get(item.path)
    const saved = doc.incomingReasons?.[`i:${item.file_id}`]
    return {
      path: item.path,
      fileId: item.file_id,
      versionId: item.version_id,
      seq: doc.incomingSeq?.[item.file_id] ?? 0,
      reason:
        saved?.versionId === item.version_id && saved.path === item.path
          ? saved.reason
          : (refusal?.message ?? 'awaiting directory placement'),
      phase: 'pull' as const,
      attempts: 1,
      nextAt: 0,
      quarantined: true,
      owner: KEY,
    }
  })
}

// These codes are item refusals in an op result or a host mkdir. HTTP forbidden
// still revokes connection authority and must abort rather than suppress a path.
const refusalCodes = new Set([
  'quota_exceeded',
  'leaves_scope',
  'invalid_path',
  'too_large',
  'scripts_forbidden',
  'path_taken',
  'case_collision',
  'forbidden',
])
function itemRefusal(error: unknown): error is AbeleError {
  return error instanceof AbeleError && refusalCodes.has(error.code)
}

/** Directory operations share the engine's durable state and idempotent commit transport.
 * The journal precedes the request; uncertain responses replay the identical operation.
 * Remote directory deletion only removes empty folders, never unsynced bytes recursively. */
export class V2Directories {
  private refused: DirectoryRefusal[] = []
  private readonly refusedPaths = new Map<string, DirectoryRefusal>()
  constructor(
    private readonly fs: FileSystem,
    private readonly state: StateStore,
    private readonly includes: (path: string) => boolean,
    private readonly commit: (ops: V2CommitOp[], key: string) => Promise<CommitOpResult[]>,
    private readonly signal?: AbortSignal,
    // Cleanup is governed by user exclusions, not live scope/departure membership.
    private readonly cleanupIncludes: (path: string) => boolean = includes,
    private readonly withEffectTurn?: PeerEffectTurn
  ) {}
  private async read(): Promise<Document> {
    const raw = await this.state.getMeta!(KEY)
    const doc =
      raw === null
        ? { directories: [], removals: [] }
        : await parseDocument(raw, { ...scanScheduling(this.state), signal: this.signal })
    if (doc.tombstones?.length) {
      const cursor = await this.state.getCursor()
      doc.tombstones = doc.tombstones.filter((row) => row.seq > cursor)
      if (!doc.tombstones.length) delete doc.tombstones
    }
    await this.indexRefusals(doc.refused ?? [])
    return doc
  }
  private async save(doc: Document, state: StateStore = this.state) {
    const work = new ScanWork({ ...scanScheduling(this.state), signal: this.signal })
    await rememberIncomingReasons(doc, { ...scanScheduling(this.state), signal: this.signal })
    if (doc.incomingSeq) {
      const ids = new Set(doc.incoming?.map((item) => item.file_id))
      for (const id of Object.keys(doc.incomingSeq)) {
        await work.step()
        if (!ids.has(id)) delete doc.incomingSeq[id]
      }
    }
    doc.schemaVersion = 2
    await this.indexRefusals(doc.refused ?? [])
    checkCancellation(this.signal)
    return state.setMeta!(KEY, JSON.stringify(doc))
  }
  async loadRefusals(retry = false, paths?: readonly string[]): Promise<void> {
    const doc = await this.read()
    if (retry && doc.refused?.length) {
      await rememberIncomingReasons(doc, { ...scanScheduling(this.state), signal: this.signal })
      doc.refused = doc.refused.filter(
        (item) => item.evidence || (paths !== undefined && !paths.includes(item.path))
      )
      await this.save(doc)
    }
  }
  refusalFor(path: string): DirectoryRefusal | undefined {
    path = wirePath(path)
    // Cost follows path depth, not the number of refused folders times every file.
    for (;;) {
      const refusal = this.refusedPaths.get(path)
      if (refusal) return refusal
      const slash = path.lastIndexOf('/')
      if (slash < 0) return undefined
      path = path.slice(0, slash)
    }
  }
  private async indexRefusals(items: DirectoryRefusal[]) {
    const work = new ScanWork({ ...scanScheduling(this.state), signal: this.signal })
    this.refused = items
    this.refusedPaths.clear()
    for (const item of items) {
      await work.step()
      this.refusedPaths.set(item.path, item)
    }
  }
  refusals(): readonly DirectoryRefusal[] {
    return this.refused
  }
  private refuse(doc: Document, path: string, error: Refusal, direction: 'push' | 'pull') {
    doc.refused = [
      ...(doc.refused ?? []).filter((item) => item.path !== path),
      { path, code: error.code, message: error.message, direction },
    ]
  }
  /** One immutable ledger read per wire page. Exact versions already recorded by
   * a commit receipt need neither placement nor another durable directory image.
   * A mismatch/departure revokes the page-local proof for that identity, so a
   * later re-entry cannot reuse a baseline changed earlier in this page. */
  async readback(): Promise<DirectoryReadback> {
    const doc = await this.read()
    const known = new Map<string, LocalDirectory>()
    const work = new ScanWork({ ...scanScheduling(this.state), signal: this.signal })
    for (const directory of doc.directories) {
      await work.step()
      known.set(directory.file_id, directory)
    }
    for (const item of doc.incoming ?? []) {
      await work.step()
      known.delete(item.file_id)
    }
    return {
      matches(item) {
        const old = known.get(item.file_id)
        if (
          old?.version_id === item.version_id &&
          old.path === item.path &&
          old.mtime === item.mtime
        )
          return true
        known.delete(item.file_id)
        return false
      },
      invalidate(fileId) {
        known.delete(fileId)
      },
    }
  }
  async receive(item: DirectoryItem, seq?: number) {
    const place = () => this.place(item, seq)
    return this.withEffectTurn ? this.withEffectTurn(place, this.signal) : place()
  }

  private async place(item: DirectoryItem, seq?: number) {
    this.signal?.throwIfAborted()
    if (!this.includes(item.path)) return
    if (!this.fs.mkdir || !this.fs.listDirectories)
      throw new AbeleError('invalid_request', 'host directory filesystem ports are required')
    const doc = await this.read()
    if (seq !== undefined) {
      if ((doc.incomingSeq?.[item.file_id] ?? 0) > seq) return
      ;(doc.incomingSeq ??= {})[item.file_id] = seq
    }
    const previousIncoming = doc.incoming?.find((directory) => directory.file_id === item.file_id)
    if (previousIncoming && previousIncoming.path !== item.path) {
      doc.refused = doc.refused?.filter((entry) => entry.path !== previousIncoming.path)
      await this.indexRefusals(doc.refused ?? [])
    }
    const previousRefusal = this.refusalFor(item.path)
    if (
      previousRefusal?.direction === 'pull' &&
      !(previousRefusal.host && !hostPathRefusal(this.fs, item.path))
    ) {
      // Keep the latest identity without retrying mkdir. A delayed departure of an
      // older directory at this spelling must not retire the replacement's refusal.
      doc.incoming = [
        ...(doc.incoming ?? []).filter((d) => d.file_id !== item.file_id && d.path !== item.path),
        item,
      ]
      await this.save(doc)
      return
    }
    const old = doc.directories.find((d) => d.file_id === item.file_id)
    const admission = hostPathRefusal(this.fs, item.path)
    if (admission) {
      this.refuse(doc, item.path, admission, 'pull')
      doc.refused!.find((row) => row.path === item.path)!.host = true
      doc.incoming = [...(doc.incoming ?? []).filter((d) => d.file_id !== item.file_id), item]
      await this.save(doc)
      return
    }
    // Place the destination, then let file events move only tracked content. Moving
    // the entire source directory would relocate unsent bytes and local-only folders.
    const inventory = await LocalPaths.forPath(this.fs, item.path, this.state)
    if (inventory.blocked(item.path)) {
      doc.incoming = [...(doc.incoming ?? []).filter((d) => d.file_id !== item.file_id), item]
      await this.save(doc)
      return
    }
    const target = inventory.resolve(item.path, 'directory')
    try {
      assertHostPath(this.fs, target)
      await this.fs.mkdir(target)
    } catch (error) {
      if (!itemRefusal(error)) throw error
      this.refuse(doc, item.path, error, 'pull')
      if (error instanceof HostPathAdmissionError)
        doc.refused!.find((row) => row.path === item.path)!.host = true
      doc.incoming = [...(doc.incoming ?? []).filter((d) => d.file_id !== item.file_id), item]
      await this.save(doc)
      return
    }
    let after = await LocalPaths.forPath(this.fs, item.path, this.state)
    let placed = after.directory(after.resolve(item.path, 'directory'))
    if (!placed && old && this.fs.moveDirectory) {
      // On an insensitive host mkdir may address the old case spelling. Only the
      // tracked physical identity authorizes respelling that one directory.
      const alias = after.directoryCaseAlias(target, old.identity)
      if (alias) {
        await this.fs.moveDirectory(alias.path, target)
        after = await LocalPaths.forPath(this.fs, item.path, this.state)
        placed = after.directory(after.resolve(item.path, 'directory'))
      }
    }
    if (!placed) throw new AbeleError('invalid_request', 'created directory missing from inventory')
    const identity = placed.identity!
    if (old && old.path !== item.path && old.identity !== identity)
      doc.removals.push({
        localPath: old.localPath ?? old.path,
        identity: old.identity,
        path: old.path,
      })
    doc.directories = doc.directories.filter((d) => d.file_id !== item.file_id)
    doc.directories.push({ ...item, identity, localPath: placed.path })
    // A remote directory now exists: an earlier refused publication is satisfied.
    doc.refused = doc.refused?.filter((entry) => entry.path !== item.path)
    doc.incoming = (doc.incoming ?? []).filter((d) => d.file_id !== item.file_id)
    await this.save(doc)
  }
  async knows(fileId: string): Promise<boolean> {
    const doc = await this.read()
    return (
      doc.directories.some((directory) => directory.file_id === fileId) ||
      (doc.tombstones?.some((row) => row.fileId === fileId) ?? false) ||
      (doc.incoming?.some((item) => item.file_id === fileId && item.kind === 'directory') ?? false)
    )
  }
  async departed(fileId: string, keep = false, seq?: number) {
    const doc = await this.read()
    if (seq !== undefined && (doc.incomingSeq?.[fileId] ?? 0) > seq) return false
    const waiting = doc.incoming?.find((item) => item.file_id === fileId)
    const old = doc.directories.find((d) => d.file_id === fileId)
    if (
      (waiting && !this.cleanupIncludes(waiting.path)) ||
      (old && (!this.cleanupIncludes(old.path) || !this.cleanupIncludes(old.localPath ?? old.path)))
    )
      return false
    // Classification and removal ownership must be published together. Cleanup
    // may finish before the feed cursor, including for incoming-only directories.
    if (seq !== undefined && (old || waiting?.kind === 'directory')) {
      doc.tombstones = [
        ...(doc.tombstones ?? []).filter((row) => row.fileId !== fileId),
        { fileId, seq },
      ]
    }
    if (waiting?.kind === 'directory')
      doc.refused = doc.refused?.filter((item) => item.path !== waiting.path)
    doc.incoming = (doc.incoming ?? []).filter((d) => d.file_id !== fileId)
    if (!old) {
      await this.save(doc)
      return (
        waiting?.kind === 'directory' ||
        (doc.tombstones?.some((row) => row.fileId === fileId) ?? false)
      )
    }
    doc.directories = doc.directories.filter((d) => d.file_id !== fileId)
    if (!keep)
      doc.removals.push({
        localPath: old.localPath ?? old.path,
        identity: old.identity,
        path: old.path,
      })
    await this.save(doc)
    return true
  }
  async finishPull() {
    const cleanup = () => this.cleanupDeparted()
    return this.withEffectTurn ? this.withEffectTurn(cleanup, this.signal) : cleanup()
  }

  private async cleanupDeparted() {
    if (!this.fs.removeDirectory) return
    const doc = await this.read()
    const work = new ScanWork({ ...scanScheduling(this.state), signal: this.signal })
    const localPath = (removal: Document['removals'][number]) =>
      typeof removal === 'string' ? removal : removal.localPath
    for (const removal of [...doc.removals].sort(
      (a, b) => localPath(b).length - localPath(a).length
    )) {
      await work.step()
      this.signal?.throwIfAborted()
      const path = localPath(removal)
      if (
        !this.cleanupIncludes(path) ||
        (typeof removal !== 'string' && !this.cleanupIncludes(removal.path))
      )
        continue
      // Legacy cleanup lacks identity evidence. Preserve it for review rather than
      // deleting whatever now occupies the spelling after an upgrade.
      if (typeof removal === 'string') continue
      if (doc.directories.some((directory) => directory.identity === removal.identity)) {
        // Older runs may have queued the previous case spelling of this same
        // physical directory. It is still live, including when it is empty.
        doc.removals = doc.removals.filter((entry) => entry !== removal)
        await this.save(doc)
        continue
      }
      const inventory = await LocalPaths.forPath(this.fs, removal.path, this.state)
      if (inventory.blocked(removal.path)) continue
      const identity = inventory.directory(path)?.identity
      if (identity !== undefined && identity !== removal.identity) continue
      if (inventory.resolve(removal.path, 'directory') !== path && identity !== undefined) continue
      try {
        checkCancellation(this.signal)
        await this.fs.removeDirectory(path, removal.identity)
      } catch (error) {
        // Empty-only cleanup is best effort when unsent/local-only children remain.
        const code = (error as { code?: string } | null)?.code
        if (code !== 'ENOTEMPTY' && code !== 'EEXIST') throw error
      }
      doc.removals = doc.removals.filter((p) => p !== removal)
      await this.save(doc)
    }
  }
  /**
   * Publish what became of the folders here. A folder deleted with files in it is not sent as a
   * whole: the server would take what another device has put or changed in it meanwhile. Its
   * files' ids are answered instead. They go as deletes of the versions this device knew, and
   * the folder follows, once empty, in the next scan.
   */
  async scan(): Promise<ReadonlySet<string> | undefined> {
    const leaving = new Set<string>()
    await this.publish(leaving)
    return leaving.size > 0 ? leaving : undefined
  }

  /** Whether the refusal says that a folder sent as empty is not, which is then dealt with. */
  private async emptyRefusal(
    doc: Document,
    pending: NonNullable<Document['pending']>,
    error: Refusal
  ): Promise<boolean> {
    const op = pending.op
    if (!('empty_only' in op) || !op.empty_only || error.code !== 'conflict') return false
    const source = doc.directories.find((dir) => dir.file_id === op.file_id)
    if (op.op === 'delete_directory' && source && this.fs.mkdir) {
      delete doc.pending
      await this.save(doc)
      await this.putBack([source])
      return true
    }
    for (const path of [source?.path, op.op === 'move_directory' ? op.to_path : undefined]) {
      if (path === undefined) continue
      this.refuse(doc, path, error, 'push')
      doc.refused!.find((row) => row.path === path)!.evidence = true
      doc.refused!.find((row) => row.path === path)!.source = source?.path
    }
    delete doc.pending
    await this.save(doc)
    return true
  }

  /** Send the pending operation and record what the server made of it; false when it is not in. */
  private async record(doc: Document, pending: NonNullable<Document['pending']>): Promise<boolean> {
    this.signal?.throwIfAborted()
    let result: CommitOpResult
    try {
      result = (await this.commit([pending.op], pending.key))[0]!
    } catch (error) {
      if (error instanceof AbeleError && (await this.emptyRefusal(doc, pending, error)))
        return false
      // Only a definitive validator rejection retires the immutable request.
      // Network failures and uncertain outcomes keep the original key and bytes.
      if (pending.op.op === 'mkdir' && itemRefusal(error) && error.code !== 'forbidden') {
        this.refuse(doc, pending.op.path, error, 'push')
        delete doc.pending
        await this.save(doc)
        return false
      }
      if (!(error instanceof AbeleError) || error.code !== 'invalid_path') throw error
      delete doc.pending
      await this.save(doc)
      return false
    }
    // The server answer resolves the immutable request, not a newer local
    // directory baseline received while that request was awaiting settlement.
    const latest = await this.read()
    if (latest.pending?.key !== pending.key) return false
    Object.assign(doc, latest)
    if (result.status === 'rejected') {
      if (await this.emptyRefusal(doc, pending, result)) return false
      if (pending.op.op === 'mkdir' && refusalCodes.has(result.code)) {
        this.refuse(doc, pending.op.path, result, 'push')
        delete doc.pending
        await this.save(doc)
        return false
      }
      delete doc.pending
      await this.save(doc)
      if (
        result.code === 'not_found' ||
        result.code === 'invalid_request' ||
        result.code === 'invalid_path'
      )
        return false
      throw new AbeleError(result.code, `${result.message}: ${JSON.stringify(pending.op)}`)
    }
    const current = doc.directories.find((directory) => directory.file_id === result.file_id)
    const identity = (d: typeof current) =>
      d ? { fileId: d.file_id, versionId: d.version_id } : null
    const expected =
      pending.op.op === 'mkdir'
        ? null
        : 'base_version_id' in pending.op
          ? { fileId: result.file_id, versionId: pending.op.base_version_id }
          : null
    const sameBase = replayAuthority(
      result.file_id,
      expected,
      identity(current),
      identity(
        doc.directories.find(
          (d) =>
            d.file_id !== result.file_id &&
            (this.fs.pathKey?.(d.path) ?? caseKey(d.path)) ===
              (this.fs.pathKey?.(result.path) ?? caseKey(result.path))
        ) ?? current
      )
    )
    if (
      current?.version_id === result.version_id ||
      !sameBase ||
      (current === undefined && (await this.state.getCursor()) > result.seq)
    ) {
      delete doc.pending
      await this.save(doc)
      return false
    }
    if (pending.op.op === 'delete_directory') {
      doc.directories = doc.directories.filter((d) => d.file_id !== result.file_id)
    } else {
      doc.directories = doc.directories.filter((d) => d.file_id !== result.file_id)
      // Descendant versions are supplied by the following feed; don't send stale bases.
      if (pending.op.op === 'move_directory' && current)
        for (const child of doc.directories)
          if (child.path.startsWith(current.path + '/'))
            child.path = result.path + child.path.slice(current.path.length)
      doc.directories.push({
        file_id: result.file_id,
        version_id: result.version_id,
        path: result.path,
        kind: 'directory',
        mtime: result.mtime,
        identity: pending.identity,
        localPath: pending.localPath ?? result.path,
      })
    }
    delete doc.pending
    await this.save(doc)
    return true
  }

  /**
   * Put a folder rename or delete whose answer was lost through before anything else: under its
   * own key, so the server answers what it answered or does it now. Left pending, it would look
   * like one of a restored profile as soon as the server has moved on.
   */
  async settle(): Promise<void> {
    if (!this.fs.listDirectories) return
    const doc = await this.read()
    const { pending } = doc
    if (!pending || pending.op.op === 'mkdir') return
    if (!(await authoredDirectory(this.state, pending.key, await this.state.getCursor()))) return
    const path = this.pendingPath(doc)
    if (path && (await LocalPaths.forPath(this.fs, path, this.state)).blocked(path)) return
    await this.record(doc, pending)
  }

  /** Where on this disk the pending operation is about, if that is known. */
  private pendingPath(doc: Document): string | undefined {
    const op = doc.pending?.op
    if (op?.op === 'mkdir') return op.path
    if (op?.op === 'move_directory') return op.to_path
    if (!op || !('file_id' in op)) return undefined
    return doc.directories.find((d) => d.file_id === op.file_id)?.path
  }

  /** File an operation before it is sent, with which ledger it is of. */
  private async begin(doc: Document, pending: NonNullable<Document['pending']>) {
    doc.pending = pending
    await transact(this.state, async (tx) => {
      await markDirectoryOrigin(tx, pending.key)
      await this.save(doc, tx)
    })
  }

  private async publish(leaving: Set<string>): Promise<void> {
    if (!this.fs.listDirectories) return
    let doc = await this.read()
    if (await this.retireRecreatedDelete(doc)) return
    const work = new ScanWork({ ...scanScheduling(this.state), signal: this.signal })
    if (doc.incoming?.length) {
      for (const item of doc.incoming) {
        await work.step()
        if (item.kind === 'directory') await this.receive(item)
      }
      doc = await this.read()
    }
    const beforeReplay = await LocalPaths.read(this.fs, this.state)
    if (doc.pending) {
      const op = doc.pending.op
      const path = this.pendingPath(doc)
      if (path && beforeReplay.blocked(path)) return
      if (
        path &&
        op.op === 'delete_directory' &&
        beforeReplay.directory(beforeReplay.resolve(path, 'directory'))
      ) {
        // The request may already have been submitted. Preserve its exact evidence,
        // but do not replay recursive deletion over a directory that is present now.
        await this.retireRecreatedDelete()
        return
      }
    }
    const pending = doc.pending
    if (
      pending &&
      !(await this.record(doc, pending)) &&
      !(pending.op.op === 'mkdir' && this.refusalFor(pending.op.path))
    )
      return
    const local: Array<{ path: string; identity: string; mtime: number }> = []
    // Folders under a name the wire refuses: never published, and maybe a known one renamed.
    const misnamed: Array<{ path: string; identity: string }> = []
    const inventory = beforeReplay
    for await (const dir of this.fs.listDirectories()) {
      await work.step()
      let path: string
      try {
        path = wirePath(dir.path)
      } catch {
        if (isMisnamed(dir.path)) misnamed.push(dir)
        continue
      }
      if (this.includes(path) && !inventory.blocked(path)) {
        inventory.resolve(path, 'directory')
        local.push(dir)
      }
    }
    // Occupancy owns the wire identity. A host may replace a directory inode while
    // retaining its contents; that is not authority to recursively delete the server tree.
    // Identity is only rename evidence when the canonical source path is absent.
    const localByPath = new Map<string, (typeof local)[number]>()
    const localByIdentity = new Map<string, Array<(typeof local)[number]>>()
    for (const dir of local) {
      localByPath.set(wirePath(dir.path), dir)
      const group = localByIdentity.get(dir.identity) ?? []
      group.push(dir)
      localByIdentity.set(dir.identity, group)
      await work.step()
    }
    const trackedByPath = new Map(doc.directories.map((dir) => [dir.path, dir]))
    const directoryParents = new Set<string>()
    for (const dir of doc.directories) {
      for (const parent of parents(dir.path)) directoryParents.add(parent)
      await work.step()
    }
    const childrenByParent = new Map<string, StateEntry[]>()
    for await (const entry of this.state.all()) {
      for (const parent of parents(entry.wirePath)) {
        const children = childrenByParent.get(parent) ?? []
        children.push(entry)
        childrenByParent.set(parent, children)
      }
      await work.step()
    }
    const previousEvidence = (doc.refused ?? []).filter((row) => row.evidence)
    const evidenceBySource = new Map<string, DirectoryRefusal[]>()
    for (const row of previousEvidence) {
      await work.step()
      const source = row.source ?? row.path
      const rows = evidenceBySource.get(source) ?? []
      rows.push(row)
      evidenceBySource.set(source, rows)
    }
    // Index relative child names once. A suffix only nominates a candidate;
    // content must still corroborate it before any move is authorized.
    const suffixParents = new Map<string, Set<string>>()
    for (const path of inventory.filePaths()) {
      for (const parent of parents(path)) {
        if (!localByPath.has(parent)) continue
        const suffix = path.slice(parent.length)
        const found = suffixParents.get(suffix) ?? new Set<string>()
        found.add(parent)
        suffixParents.set(suffix, found)
      }
      await work.step()
    }
    const candidatesBySource = new Map<string, Array<(typeof local)[number]>>()
    for (const old of doc.directories) {
      await work.step()
      const evidence = evidenceBySource.get(old.path)
      const current = localByPath.get(old.path)
      if (current && !evidence) {
        old.localPath = current.path
        old.identity = current.identity
        continue
      }
      const nominated = new Set(localByIdentity.get(old.identity) ?? [])
      for (const row of evidence ?? []) {
        const candidate = localByPath.get(row.path)
        if (candidate && row.path !== old.path) nominated.add(candidate)
        for (const match of localByIdentity.get(row.candidateIdentity ?? '') ?? [])
          nominated.add(match)
      }
      if (current) nominated.add(current)
      // Saved nominations are hints. Fresh relative-child evidence must be
      // considered even when an old candidate is still visible.
      for (const child of childrenByParent.get(old.path) ?? []) {
        for (const path of suffixParents.get(child.wirePath.slice(old.path.length)) ?? []) {
          const dir = localByPath.get(path)!
          if (path !== old.path && trackedByPath.get(path)?.identity !== dir.identity)
            nominated.add(dir)
          await work.step()
        }
      }
      // With all hints lost we cannot identify which untracked subtree owns
      // these bytes. Protect possible destinations too, without claiming them.
      if (!nominated.size && evidence) {
        for (const [path, dir] of localByPath) {
          if (path !== old.path && trackedByPath.get(path)?.identity !== dir.identity)
            nominated.add(dir)
          await work.step()
        }
      }
      candidatesBySource.set(old.path, [...nominated])
    }
    // Unresolved evidence survives absent/excluded/colliding candidates. Only a
    // corroborated baseline or replacement journal may retire it.
    doc.refused = doc.refused?.filter(
      (item) => item.evidence || item.direction === 'pull' || localByPath.has(item.path)
    )
    const missing = doc.directories.filter(
      (d) =>
        this.includes(d.path) &&
        !inventory.blocked(d.path) &&
        (!localByPath.has(d.path) || evidenceBySource.has(d.path))
    )
    const missingPaths = new Set(missing.map((dir) => dir.path))
    const roots = missing.filter((old) => {
      for (const parent of parents(old.path)) if (missingPaths.has(parent)) return false
      return true
    })
    const evidenceRows = new Map(
      previousEvidence.map((row) => [JSON.stringify([row.source, row.path]), row])
    )
    const digests = new ScanDigests(this.fs, this.state, { hints: true, signal: this.signal })
    const renamed = await this.heldForNames(
      roots,
      childrenByParent,
      inventory,
      misnamed,
      () => misnamedFiles(this.fs, work),
      digests,
      work
    )
    /** What a candidate's file holds; null when it was written to meanwhile. */
    const contentOf = async (info: FileInfo, fresh = false) => {
      try {
        return await digests.of(info, fresh)
      } catch (error) {
        if (error instanceof ChangedDuringScan) return null
        throw error
      }
    }
    /** The candidates that hold a file of the folder, and the files a kept digest answered for. */
    const corroborate = async (old: LocalDirectory, empty: boolean) => {
      const candidates = candidatesBySource.get(old.path) ?? []
      const matches: typeof candidates = []
      const kept: FileInfo[] = []
      for (const candidate of candidates) {
        await work.step()
        const tracked = trackedByPath.get(wirePath(candidate.path))
        if (tracked && tracked.file_id !== old.file_id) continue
        if (empty && candidates.length === 1) {
          matches.push(candidate)
          continue
        }
        for (const child of childrenByParent.get(old.path) ?? []) {
          await work.step()
          const target = wirePath(candidate.path) + child.wirePath.slice(old.path.length)
          if (inventory.blocked(target)) continue
          const path = inventory.resolve(target, 'file')
          const here = await this.fs.stat(path)
          if (!here || here.size !== child.size) continue
          const sha = await contentOf(here)
          if (digests.kept(here.path)) kept.push(here)
          if (sha === child.sha) {
            matches.push(candidate)
            break
          }
        }
      }
      return { matches, kept }
    }
    /** Never reinterpret an ambiguous move as recursive deletion: both subtrees stay. */
    const hold = async (old: LocalDirectory) => {
      const candidates = candidatesBySource.get(old.path) ?? []
      for (const [path, candidateIdentity] of [
        [old.path, undefined],
        ...candidates.map((dir) => [wirePath(dir.path), dir.identity]),
      ] as Array<[string, string | undefined]>) {
        evidenceRows.set(JSON.stringify([old.path, path]), {
          path,
          source: old.path,
          candidateIdentity,
          code: 'conflict',
          message: 'directory move evidence is ambiguous; old and candidate subtrees are held',
          direction: 'push',
          evidence: true,
        })
        await work.step()
      }
    }
    let plans: Array<{ old: LocalDirectory; moved?: (typeof local)[number]; empty: boolean }> = []
    const filesOf = (old: LocalDirectory) => childrenByParent.get(old.path) ?? []
    for (const old of roots.sort((a, b) => a.path.length - b.path.length)) {
      this.signal?.throwIfAborted()
      // Inode equality only nominates candidates. A replacement rename and
      // inode recycling are indistinguishable without descendant evidence.
      const candidates = candidatesBySource.get(old.path) ?? []
      const children = childrenByParent.get(old.path) ?? []
      const empty = children.length === 0 && !directoryParents.has(old.path)
      const { matches } = await corroborate(old, empty)
      const moved = matches.length === 1 ? matches[0] : undefined
      // In particular, replacement of an occupied remote identity needs resolution.
      if (!moved && ((candidates.length > 0 && !empty) || evidenceBySource.has(old.path))) {
        await hold(old)
        continue
      }
      // Still here under a name the wire refuses, or a file of it is: no delete, for as long
      // as it is so. The scan tells the person which name to change.
      if (!moved && renamed.has(old)) continue
      plans.push({ old, moved, empty })
    }
    const blockedTree = (path: string) =>
      this.refusalFor(path) ||
      doc.refused?.some((row) => row.evidence && row.path.startsWith(wirePath(path) + '/'))
    const setRefused = async (rows: DirectoryRefusal[] | undefined) => {
      doc.refused = rows
      await this.indexRefusals(rows ?? [])
    }
    const publishEvidence = () =>
      setRefused([...(doc.refused ?? []).filter((row) => !row.evidence), ...evidenceRows.values()])
    /** Whether nothing bars the operation; its own evidence, which it resolves, is then lifted. */
    const unbarred = async (old: LocalDirectory, moved?: { path: string }): Promise<boolean> => {
      const retained: DirectoryRefusal[] | undefined = doc.refused
      if (moved)
        await setRefused(doc.refused?.filter((row) => !row.evidence || row.source !== old.path))
      // A widened/reset scope needs its snapshot before absence is a deletion.
      // The next ordinary cycle can delete missing folders on a known baseline.
      if (
        !blockedTree(old.path) &&
        (moved ? !blockedTree(moved.path) : (await this.state.getCursor()) !== 0)
      )
        return true
      await setRefused(retained)
      return false
    }
    await publishEvidence()
    // Kept digests have only nominated so far. What is ready to be sent is decided once more by
    // what the files hold now, before anything is sent, as a hold it ends in may bar the others.
    const barred = new Set<LocalDirectory>()
    if (digests.kept()) {
      const refuted = new Set<LocalDirectory>()
      for (const { old, moved, empty } of plans) {
        await work.step()
        if (!moved) continue
        const open = await unbarred(old, moved)
        await publishEvidence()
        if (!open) {
          barred.add(old)
          continue
        }
        let found = await corroborate(old, empty)
        while (found.kept.length > 0) {
          for (const file of found.kept) await contentOf(file, true)
          found = await corroborate(old, empty)
        }
        if (found.matches.length === 1 && found.matches[0] === moved) continue
        refuted.add(old)
        await hold(old)
        await publishEvidence()
      }
      for (const { old, moved } of plans) {
        await work.step()
        if (!moved && !(await unbarred(old))) barred.add(old)
      }
      plans = plans.filter(({ old }) => !refuted.has(old))
    }
    // Keep resolved candidate evidence durable until the replacement move journal
    // is saved: a crash between clearing the hold and saving that journal must
    // not forget a candidate whose inode has since changed.
    // Publish all subtree barriers together before emitting any directory operation.
    // A restart sees the previous complete decision or this recomputed one.
    await this.save(doc)
    const folders: string[] = []
    for (const { old, moved } of plans) {
      if (moved || filesOf(old).length === 0 || barred.has(old) || !(await unbarred(old))) continue
      folders.push(old.path)
      for (const child of filesOf(old)) {
        await work.step()
        leaving.add(child.fileId)
      }
    }
    await this.noteLeaving(folders)
    for (const { old: planned, moved, empty } of plans) {
      // record() reloads the document after each commit. Plans retain evidence,
      // never ownership of a mutable entry in that earlier document snapshot.
      const old = doc.directories.find((entry) => entry.file_id === planned.file_id)
      if (!old || old.path !== planned.path || old.version_id !== planned.version_id) continue
      // Freed only by an operation of this scan: the next one reads what it is decided by.
      if (barred.has(planned)) continue
      if (!(await unbarred(old, moved))) continue
      if (!moved) {
        if (filesOf(planned).length > 0) continue
        if (!(await this.deleteWithin(doc, old, work))) {
          doc = await this.read()
          continue
        }
      }
      if (moved && wirePath(moved.path) === old.path) {
        // Returning the verified tree resolves locally. Persist its baseline
        // and removal of every source nomination together, without a wire move.
        old.localPath = moved.path
        old.identity = moved.identity
        await this.save(doc)
        continue
      }
      const op: V2CommitOp = moved
        ? {
            op: 'move_directory',
            file_id: old.file_id,
            base_version_id: old.version_id,
            to_path: wirePath(moved.path),
            ...(empty ? { empty_only: true as const } : {}),
          }
        : {
            op: 'delete_directory',
            file_id: old.file_id,
            base_version_id: old.version_id,
            empty_only: true as const,
          }
      const pending = {
        key: crypto.randomUUID(),
        op,
        identity: moved?.identity ?? old.identity,
        localPath: moved?.path ?? old.localPath ?? old.path,
      }
      await this.begin(doc, pending)
      if (!(await this.record(doc, pending))) return
      if (moved) continue
      doc.directories = doc.directories.filter((d) => !d.path.startsWith(old.path + '/'))
      await this.save(doc)
    }
    const published = new Set(doc.directories.map((dir) => dir.path))
    for (const dir of local.sort((a, b) => a.path.length - b.path.length)) {
      await work.step()
      if (this.refusalFor(dir.path)) continue
      const path = wirePath(dir.path)
      if (published.has(path)) continue
      doc.pending = {
        key: crypto.randomUUID(),
        op: { op: 'mkdir', path: wirePath(dir.path), mtime: dir.mtime },
        identity: dir.identity,
        localPath: dir.path,
      }
      await this.save(doc)
      await this.record(doc, doc.pending)
      if (doc.directories.some((entry) => entry.path === path)) published.add(path)
    }
  }

  /** Record which folders the missing files went with for restart reconciliation. */
  private async noteLeaving(folders: string[]): Promise<void> {
    if (folders.length === 0) {
      if ((await this.state.getMeta!(LEAVING_KEY)) !== null)
        await this.state.setMeta!(LEAVING_KEY, null)
      return
    }
    const generation = (await this.state.getMeta!(GENERATION_KEY)) ?? null
    const saved = { cursor: await this.state.getCursor(), generation, folders }
    await this.state.setMeta!(LEAVING_KEY, JSON.stringify(saved))
  }

  /**
   * Delete the folders inside one that went, innermost first and each only if it is empty.
   * False when one of them is not: another device has put something there, so it stays, and so
   * does all it lies in. No journal: after a lost answer the feed tells which of them are gone.
   */
  private async deleteWithin(doc: Document, root: LocalDirectory, work: ScanWork) {
    const inside: LocalDirectory[] = []
    for (const dir of doc.directories) {
      await work.step()
      if (dir.path.startsWith(root.path + '/') && this.includes(dir.path)) inside.push(dir)
    }
    inside.sort((a, b) => b.path.length - a.path.length)
    const gone = new Set<string>()
    const kept: LocalDirectory[] = []
    for (let at = 0; at < inside.length; at += PUSH_BATCH_LIMITS.operations) {
      this.signal?.throwIfAborted()
      const batch = inside.slice(at, at + PUSH_BATCH_LIMITS.operations)
      const results = await this.commit(
        batch.map((dir) => ({
          op: 'delete_directory' as const,
          file_id: dir.file_id,
          base_version_id: dir.version_id,
          empty_only: true as const,
        })),
        crypto.randomUUID()
      )
      for (const [n, dir] of batch.entries()) {
        const result = results[n]
        if (result?.status === 'applied') gone.add(dir.file_id)
        else if (result?.status === 'rejected' && result.code === 'conflict') kept.push(dir)
      }
    }
    if (gone.size > 0) {
      doc.directories = doc.directories.filter((dir) => !gone.has(dir.file_id))
      await this.save(doc)
    }
    if (kept.length === 0) return true
    if (this.fs.mkdir) await this.putBack([root, ...kept])
    return false
  }

  /**
   * Folders deleted here that the server kept, since they hold what this device had not seen:
   * they are put back, and the pull brings what is in them. Left missing, each would be asked
   * for again at every sync, and refused again.
   */
  private async putBack(folders: LocalDirectory[]): Promise<void> {
    for (const dir of folders.sort((a, b) => a.path.length - b.path.length)) {
      const { file_id, version_id, path, kind, mtime } = dir
      await this.receive({ file_id, version_id, path, kind, mtime })
    }
  }

  /**
   * The missing folders that are still here, whole or in part, under a name the wire refuses:
   * the folder itself, by its identity or its name, or any file the scan would hold a delete
   * for. Kept digests may tell it here: the scan reads what they stand for once more before it
   * sends the delete of a file, and a folder goes only when it is empty.
   */
  private async heldForNames(
    roots: readonly LocalDirectory[],
    childrenByParent: ReadonlyMap<string, StateEntry[]>,
    inventory: LocalPaths,
    misnamed: ReadonlyArray<{ path: string; identity: string }>,
    listed: () => Promise<Misnamed[]>,
    digests: ScanDigests,
    work: ScanWork
  ): Promise<Set<LocalDirectory>> {
    const kept = new Set<LocalDirectory>()
    if (roots.length === 0) return kept
    const identities = new Set(misnamed.map((dir) => dir.identity))
    const names = new Set(misnamed.map((dir) => neutralPath(dir.path)))
    const lost: StateEntry[] = []
    for (const old of roots) {
      if (identities.has(old.identity) || names.has(neutralPath(old.path))) {
        kept.add(old)
        continue
      }
      for (const child of childrenByParent.get(old.path) ?? []) {
        await work.step()
        if (inventory.hasPhysicalFile(child.wirePath, child.path)) continue
        lost.push(child)
      }
    }
    if (lost.length === 0) return kept
    const files = await listed()
    const { held } = await holdRenamed(
      files,
      [],
      lost,
      (info) => digests.of(info),
      work,
      this.signal
    )
    for (const old of roots)
      if ((childrenByParent.get(old.path) ?? []).some((child) => held.has(child))) kept.add(old)
    return kept
  }
  /**
   * An earlier version recorded the delete of a folder with all in it. Sent again it could take
   * what others have put there since, so it is set aside: if the server took it, the feed says
   * so, and if not, the folder is still missing here and its files go one by one.
   */
  private async dropRecursive(doc: Document): Promise<false> {
    const pending = doc.pending
    if (pending?.op.op !== 'delete_directory' || pending.op.empty_only) return false
    const review = JSON.parse((await this.state.getMeta!(REVIEW_KEY)) ?? '[]') as unknown[]
    delete doc.pending
    await transact(this.state, async (tx) => {
      const reason = 'recursive directory deletion replaced by deletes of its known files'
      await tx.setMeta!(
        REVIEW_KEY,
        JSON.stringify([...review, { pending, path: pending.localPath, reason }])
      )
      await this.save(doc, tx)
    })
    return false
  }

  /** A recreated directory revokes the old recursive-delete intent, never current bytes. */
  async retireRecreatedDelete(snapshot?: Document): Promise<boolean> {
    const doc = snapshot ?? (await this.read()),
      pending = doc.pending
    if (pending?.op.op !== 'delete_directory' || !this.fs.listDirectories) return false
    const fileId = pending.op.file_id
    const old = doc.directories.find((dir) => dir.file_id === fileId)
    if (!old) return this.dropRecursive(doc)
    if (old.version_id !== pending.op.base_version_id) {
      // A later remote version is not a recreated local directory. Retire only
      // the obsolete delete request, keeping its newer identity and baseline.
      delete doc.pending
      await this.save(doc)
      return true
    }
    const inventory = await LocalPaths.forPath(this.fs, old.path, this.state)
    if (inventory.blocked(old.path)) return false
    if (!inventory.directory(inventory.resolve(old.path, 'directory')))
      return this.dropRecursive(doc)
    const within = (path: string) => path === old.path || path.startsWith(old.path + '/')
    const entries: StateEntry[] = []
    const work = new ScanWork({ signal: this.signal })
    for await (const entry of this.state.all()) {
      await work.step()
      if (within(entry.wirePath)) entries.push(entry)
    }
    const review = JSON.parse((await this.state.getMeta!(REVIEW_KEY)) ?? '[]') as unknown[]
    delete doc.pending
    doc.directories = doc.directories.filter((dir) => !within(dir.path))
    doc.incoming = doc.incoming?.filter((item) => !within(item.path))
    doc.removals = doc.removals.filter(
      (item) => !within(typeof item === 'string' ? item : item.path)
    )
    await transact(this.state, async (tx) => {
      checkCancellation(this.signal)
      await tx.setMeta!(
        REVIEW_KEY,
        JSON.stringify([
          ...review,
          {
            pending,
            path: old.path,
            reason: 'directory recreated before pending deletion was reconciled',
          },
        ])
      )
      for (const entry of entries) {
        await work.step()
        await tx.delete(entry.path)
      }
      checkCancellation(this.signal)
      await tx.setCursor(0)
      checkCancellation(this.signal)
      await tx.setMeta!('pull-manifest-progress', null)
      checkCancellation(this.signal)
      await tx.setMeta!('pull-manifest-page', null)
      await this.save(doc, tx)
    })
    return true
  }
}
