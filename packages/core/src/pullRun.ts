import { ConflictCopyError, moveToCopy } from './conflictCopy.js'
import { MANIFEST_PAGE, readCurrentHeads } from './currentHeadInventory.js'
import {
  currentHeadOwners,
  passiveHandoff,
  planRecovery,
  type RecoveryFacts,
  reconciliationById,
  reconciliationByPath,
  recoveryObjectOwnership,
  releaseReconciliation,
  saveCurrentHeadOwners,
  writeReconciliation,
  type ReconciliationRecord,
} from './pullReconciliation.js'
import {
  isAdoptedPeerMove,
  PeerBaselines,
  peerOwnershipAllowed,
  peerPullAllowed,
  publishPeerSettlement,
} from './peerPublications.js'
import { chain, ScanWork, scanScheduling } from './scanWork.js'
import { prepareCaptureCohort, retainRemoval } from './removalRetention.js'
import {
  placementLimit,
  placementState,
  placementWaves,
  placementFootprints,
  placeWave,
} from './placement.js'
import { pathOccupant } from './pathOccupant.js'
import { decodePullIntent } from './pullRecovery.js'
import { hasStoredDirectoryRefusals } from './v2Directories.js'
import { placementRefusal } from './placementRefusal.js'
import { hostPathRefusal } from './pathAdmission.js'
import {
  generationOf,
  olderPull,
  pullHistoryKey,
  recordKnown,
  recordPull,
  recordWalk,
  walkedHead,
} from './pullHistory.js'
import { transact } from './stateTransaction.js'
import { commitAppliedSettlement } from './settlement.js'
import { captureDepartures, dispatchDepartures } from './departureSettlement.js'
import { DEPARTURE_MARK, writeDepartureMark } from './departureMarks.js'
import { replayAuthority } from './replayAuthority.js'
import { isFileFailure } from './fileRetry.js'
import {
  AbeleError,
  caseKey,
  type ChangeItem,
  type ManifestItem,
  type ManifestResponse,
} from '@abele/sync-protocol'
import { EngineError } from './errors.js'
import {
  changeProblem,
  DEFAULT_PREFETCH_BYTES,
  bytesFor,
  pool,
  runsWithin,
  shaIndex,
} from './apply.js'
import type { EngineClient } from './engineClient.js'
import { deferredSource, readStaged, stageFrom, touchesDeferred, type Staged } from './defer.js'
import type { FileSystem } from './fs.js'
import { changedUnderRead, freshFingerprintFile, proveAgain } from './fs.js'
import { sha256 } from './hash.js'
import {
  PullPlacer,
  adoptExistingWithFallback,
  type PageAdoption,
  bindRemovalCohort,
} from './pullPlace.js'
import type { PullOptions, PullReport } from './puller.js'
import { isEngineOwn } from './selective.js'
import type { StateEntry, StateStore } from './state.js'
import { checkCancellation } from './cancellation.js'
import { MAX_CHUNK_BYTES } from './streaming.js'
import { GENERATION_KEY } from './restoreGeneration.js'
import { expiredManifestCursor } from './continuation.js'

import { PullHolds, importLegacyPullHolds } from './pullHolds.js'
interface TakeAttempt {
  placer: PullPlacer
  report: PullReport
  held: boolean
  moveOnly: boolean
  settle: () => Promise<void>
}
const MANIFEST_PROGRESS = 'pull-manifest-progress'
const MANIFEST_PAGE_DATA = 'pull-manifest-page'
const MAX_MANIFEST_RESTARTS = 8
interface ManifestProgress {
  generation: string | null
  scope: string | null
  recheck: string[]
  page: ManifestResponse
  head: number
  completed: string[]
  seen: string[]
  firstHeld: number | null
  heldChanges?: ChangeItem[]
  coverageComplete?: boolean
  /** Whether a page of this walk passed over a change nothing else has on file. An earlier build
   * did not say, and then it may have. */
  passed?: boolean
}
type CachedManifestPage = ManifestResponse &
  Pick<ManifestProgress, 'heldChanges' | 'seen' | 'recheck'>
const progressHeader = (progress: ManifestProgress) =>
  JSON.stringify({
    ...progress,
    page: undefined,
    heldChanges: undefined,
    seen: undefined,
    recheck: undefined,
  })
const progressPage = (progress: ManifestProgress, page: ManifestResponse) =>
  JSON.stringify({
    ...page,
    heldChanges: progress.heldChanges ?? [],
    seen: progress.seen,
    recheck: progress.recheck,
  })

/**
 * How far this ledger has followed the server. The cursor says it, except while a walk of the
 * manifest is unfinished: that puts the cursor at 0, which says nothing about how old the ledger
 * is. A walk started over keeps the cursor it left; a first one keeps the head it began at.
 */
export async function followedTo(state: StateStore): Promise<number> {
  const cursor = await state.getCursor()
  if (cursor > 0) return cursor
  const generation = (await state.getMeta?.(GENERATION_KEY)) ?? null
  const read = async (key: string) =>
    JSON.parse((await state.getMeta?.(key)) ?? 'null') as {
      generation?: string | null
      since?: number
      head?: number
    } | null
  const rewind = await read('pull-rewind-frontier')
  const saved = rewind ?? (await read(MANIFEST_PROGRESS))
  if (saved === null || (saved.generation ?? null) !== generation) return cursor
  const reached = rewind === null ? saved.head : saved.since
  return Number.isSafeInteger(reached) && reached! > 0 ? reached! : cursor
}

/** Repeated scope marks describe the walk already in progress, not a new rewind. */
export async function resumesScopeRecheck(
  state: StateStore,
  recheck: ReadonlySet<string>
): Promise<boolean> {
  const progress = JSON.parse(
    (await state.getMeta?.(MANIFEST_PROGRESS)) ?? 'null'
  ) as ManifestProgress | null
  const raw = await state.getMeta?.(MANIFEST_PAGE_DATA)
  if (progress === null || raw == null) return false
  const payload = JSON.parse(raw) as CachedManifestPage
  const covered = new Set(progress.recheck ?? payload.recheck ?? [])
  return (
    progress !== null &&
    progress.scope === ((await state.getMeta?.('marked-scope')) ?? null) &&
    (progress.generation ?? null) === ((await state.getMeta?.(GENERATION_KEY)) ?? null) &&
    [...recheck].every((id) => covered.has(id))
  )
}

/**
 * One run of the puller (see `puller.ts`): the manifest or the feed read page by page, each
 * page's changes sorted into taken, staged, passed over and held, and the cursor saved behind
 * them. Putting a taken change onto the disk is `pullPlace.ts`.
 */

/** The largest pages the feed and the manifest hand out. */
const CHANGES_PAGE = 1000

/** How many blobs one page fetches at a time when the caller names no number. */
const DEFAULT_CONCURRENCY = 4

/** What a change will download: at most its size; a delete, none. */
const downloads = (change: ChangeItem): number =>
  change.op === 'delete' || change.sha === null ? 0 : (change.size ?? 0)

/** What the version of a delete the feed never carried starts with. */
const GONE = 'gone:'

/**
 * A delete the feed never carried: a file back in scope that the manifest walk found gone from
 * the server (`PullOptions.recheck`), as a change to stage. Its version is none the server ever
 * gave, so nothing mistakes it for the version the entry already has.
 */
function goneFrom(entry: StateEntry, seq: number): ChangeItem {
  return {
    seq,
    file_id: entry.fileId,
    op: 'delete',
    path: entry.wirePath,
    prev_path: null,
    sha: null,
    size: null,
    mtime: null,
    version_id: GONE + entry.versionId,
    kind: 'settings',
    actor: { kind: 'system', id: 'manifest', name: 'the server' },
    at: '',
  }
}

/** What a manifest item is, read as the change that would have created the file. */
function asCreate(item: ManifestItem): ChangeItem {
  return {
    seq: item.seq,
    file_id: item.file_id,
    op: 'create',
    path: item.path,
    prev_path: null,
    sha: item.sha,
    size: item.size,
    mtime: item.mtime,
    version_id: item.version_id,
    kind: item.kind,
    // The manifest says what a file is, not who last touched it or when.
    // Preserve the observation time for review of a newly received staged file;
    // this is not its authored mtime or an inferred server commit timestamp.
    actor: { kind: 'system', id: 'manifest', name: 'manifest' },
    at: new Date().toISOString(),
  }
}

/**
 * The last change to each file on a page, in the order those last changes came. Everything
 * a change carries — path, sha, version — describes the file as it stands after it, so the
 * last one says all there is to say and the ones before it only move the cursor.
 */
function lastPerFile(changes: ChangeItem[]): ChangeItem[] {
  const last = new Map<string, ChangeItem>()
  for (const change of changes) last.set(change.file_id, change)
  return changes.filter((change) => last.get(change.file_id) === change)
}

/** A destination can be reused by another identity; retain each identity's tombstone. */
function newest(changes: ChangeItem[]): ChangeItem[] {
  return lastPerFile(changes)
}

/** One run of the puller: the adapters, the options and the report it is filling in. */
export class Puller {
  private localReuseIndex?: Map<string, StateEntry>
  private readonly hash: (bytes: Uint8Array) => Promise<string>
  /** Where a taken change is put onto the disk; see `pullPlace.ts`. */
  private readonly placer: PullPlacer
  /** The highest seq this run has read through, held changes aside. */
  private reached = 0
  /** The seq of the earliest held change: where the next run must start again. */
  private firstHeld: number | null = null
  private inventoryComplete = false
  private heldHead: number | null = null
  private manifestHead: number | null = null
  private readonly holds: PullHolds
  private readonly refused: PullHolds
  /** Earliest event in the current page which has not finished its durable handling. */
  private pendingSeq: number | null = null
  /** Every file id a manifest page or a feed page of this run named, applied or not. */
  private readonly seen = new Set<string>()
  private get heldFiles() {
    return this.holds.files
  }
  /**
   * Files the manifest walk has to find on the server, or take away here. Every tracked file
   * when the walk starts from nothing, and always the ones back in scope (`opts.recheck`).
   * Only those last ones may also be downloaded again when their file is missing from the
   * disk: a file that never left the scope is missing because somebody here moved or deleted
   * it, and the scan has that to send.
   */
  private readonly confirm: Set<string>
  /** Where the last finished walk stood, while the feed is still read from before it. */
  private walked: number | null = null
  private bootstrapContext: ManifestProgress | null = null
  /** Set while the manifest is walked. */
  private walking = false
  private followedCheckpoint = false
  private latestSnapshot = false
  private readonly manifestWrites = new Set<string>()
  private currentHeadPlacement = false
  private validatePreparedHead?: () => Promise<boolean>
  private validatePreparedAuthority?: (fileId: string) => Promise<boolean>
  private peerCapturePlacement: {
    fileId: string
    revision: string
    target: string
    replacing: boolean
    beforeCapture: boolean
    adoptedMove?: boolean
    uninstalledMove?: boolean
    installation?: { sha: string; receipt: string }
  } | null = null
  private recoveryOwners = new Map<string, string>()
  private passiveOwners = new Map<string, ReconciliationRecord>()

  private wantsCurrentHead(id: string): boolean {
    return this.recoveryOwners.has(id)
  }
  private stagedReplay = false
  private lastCompleted: ChangeItem | null = null
  private feedCache: {
    since: number
    items: ChangeItem[]
    history: ChangeItem[]
    head: number
    firsts: Map<string, number>
    complete: boolean
  } | null = null
  private coverage = new Map<string, number>()

  constructor(
    private readonly client: EngineClient,
    private readonly fs: FileSystem,
    private readonly state: StateStore,
    private readonly opts: PullOptions,
    private readonly report: PullReport
  ) {
    const peers = opts.peerPublications
    if (peers?.lookupReconciliation) {
      this.opts = {
        ...opts,
        peerPublications: {
          withEffectTurn: peers.withEffectTurn.bind(peers),
          lookup: peers.lookup.bind(peers),
          lookupPage: peers.lookupPage?.bind(peers),
          lookupReconciliationPage: peers.lookupReconciliationPage
            ? async (keys) =>
                this.peerCapturePlacement
                  ? Promise.all(
                      keys.map((key) => this.opts.peerPublications!.lookupReconciliation!(key))
                    )
                  : peers.lookupReconciliationPage!(keys)
            : undefined,
          lookupInstallationHistory: peers.lookupInstallationHistory?.bind(peers),
          record: peers.record?.bind(peers),
          reconciliationOwner: peers.reconciliationOwner,
          lookupReconciliation: async (key) => {
            const result = await peers.lookupReconciliation!(key)
            if (result.status !== 'unresolved' || result.records.length !== 1) return result
            const record = result.records[0]
            // Only the selected current-head placement may pass its matching
            // restriction. The owning ledger keeps its recovery artifacts.
            return record &&
              this.peerCapturePlacement?.fileId === record.fileId &&
              this.peerCapturePlacement.revision === record.revision &&
              record.generation === (await generationOf(this.state)) &&
              (!this.peerCapturePlacement.adoptedMove ||
                (await isAdoptedPeerMove(this.fs, this.state, record))) &&
              (!this.peerCapturePlacement.uninstalledMove ||
                (record.movedObject &&
                  (await this.fs.fileIdentity?.(record.movedObject.target)) !==
                    record.movedObject.identity &&
                  (await this.peerMovedBaseline(record)))) &&
              (!this.peerCapturePlacement.installation ||
                (record.baseline &&
                  (await this.fs.stat(record.baseline.path)) === null &&
                  record.artifacts.some(
                    ({ id }) => id === this.peerCapturePlacement?.installation?.receipt
                  ) &&
                  (await this.fs.installedFile?.(
                    this.peerCapturePlacement.installation.receipt,
                    this.peerCapturePlacement.target,
                    this.peerCapturePlacement.installation.sha
                  )) === true)) &&
              (!this.peerCapturePlacement.beforeCapture ||
                (await this.captureHasNoVictim(record.revision))) &&
              (!this.peerCapturePlacement.replacing ||
                !(await this.state.byFileId(record.fileId))) &&
              (this.peerCapturePlacement.replacing ||
                this.peerCapturePlacement.adoptedMove ||
                this.peerCapturePlacement.uninstalledMove ||
                record.paths[0] === this.peerCapturePlacement.target ||
                (record.paths[0] !== undefined && (await this.fs.stat(record.paths[0])) === null))
              ? { status: 'none' }
              : result
          },
        },
      }
    }
    this.confirm = new Set(opts.recheck)
    placementLimit(opts.placementConcurrency)
    if ((opts.placementConcurrency ?? 1) > 1) this.state = state = placementState(state)
    this.holds = new PullHolds(state)
    this.refused = new PullHolds(
      state,
      'pull-refused-progress',
      (id) => `pull-refused:${encodeURIComponent(id)}`
    )
    this.hash = opts.hash ?? sha256
    this.placer = new PullPlacer(
      client,
      fs,
      state,
      { ...this.opts, cleanupOwner: 'pull' },
      this.hash
    )
  }

  /** Staged changes, one page's worth of work with no cursor to move. */
  async apply(changes: ChangeItem[]): Promise<void> {
    await this.finishWithCleanup(async () => {
      this.stagedReplay = true
      const owners = await currentHeadOwners(this.state)
      for (const change of changes) {
        if (!owners.has(change.file_id)) continue
        const record = await reconciliationById(this.state, change.file_id)
        if (record?.schema === 2) this.passiveOwners.set(change.file_id, record)
      }
      if (this.passiveOwners.size)
        this.validatePreparedAuthority = async (id) => {
          const record = this.passiveOwners.get(id)
          return (
            !record ||
            ((await generationOf(this.state)) === record.generation &&
              (await currentHeadOwners(this.state)).get(id) === record.revision &&
              (await reconciliationById(this.state, id))?.schema === 2)
          )
        }
      await this.refused.load()
      const cursor = await this.state.getCursor()
      await this.page(changes, async () => {
        await transact(this.state, (tx) => this.refused.persist(cursor, cursor > 0, tx))
      })
      this.syncHeld()
      await this.placer.pending.recoverCleanup(false)
    })
  }

  async run(): Promise<void> {
    await this.placer.pending.recoverCleanup(false)
    await this.placer.pending.flushCleanup()
    await this.finishWithCleanup(() => this.runFeed())
  }

  private async finishWithCleanup(work: () => Promise<void>): Promise<void> {
    try {
      await work()
    } catch (error) {
      // Preserve the pull failure. If cleanup also fails, its durable owners
      // remain available for recovery.
      await this.placer.pending.flushCleanup().catch(() => {})
      throw error
    }
    await this.placer.pending.flushCleanup()
  }

  private async runFeed(): Promise<void> {
    await this.dispatchDepartures()
    await importLegacyPullHolds(this.state, this.client)
    this.reached = this.report.cursor
    this.recoveryOwners = await currentHeadOwners(this.state)
    this.inventoryComplete = this.report.cursor > 0
    const generation = await generationOf(this.state)
    if (this.recoveryOwners.size) await this.finishCurrentHeadOwners(new Map(), generation, true)
    await this.holds.load(generation)
    await this.refused.load(generation)
    const durable = this.holds.header
    if (durable !== null) {
      this.heldHead = durable.head
      // A rewind must still inventory; a normal restart follows the saved head.
      const first = this.holds.earliest()
      const savedCursor = first === null ? durable.head : Math.min(durable.head, first - 1)
      this.inventoryComplete = durable.inventoryComplete && this.report.cursor === savedCursor
      // Ordinary feed retries start at the published cursor. Manifest resumes
      // use their saved snapshot head inside bootstrap(), without rewalking zero.
      this.syncHeld()
      await this.client.rememberManifest?.(
        [...this.heldFiles.values()]
          .filter((change) => change.sha !== null)
          .map((change) => ({
            ...change,
            sha: change.sha!,
            size: change.size ?? 0,
            mtime: change.mtime ?? 0,
          }))
      )
    }
    this.walked = await walkedHead(this.state)
    if (this.walked !== null && this.report.cursor >= this.walked) {
      this.walked = null
      await recordWalk(this.state, null)
    }
    const checkpoint = await this.state.getMeta?.(MANIFEST_PROGRESS)
    if (this.report.cursor === 0 && this.opts.protectMissing) {
      // A crash can leave committed publication entries before the first pull
      // cursor. The live manifest omits a later deletion of one of those files;
      // inventory must reconcile every retained identity, not only scope returns.
      const work = new ScanWork(scanScheduling(this.state))
      for await (const entry of this.state.all()) {
        await work.step()
        this.confirm.add(entry.fileId)
      }
    }
    if (checkpoint || this.report.cursor === 0) await this.bootstrap()
    if (!this.inventoryComplete) {
      // An expired inventory may yield its partial result. Neither following
      // the feed nor rechecking unseen files can prove coverage of its tail.
      this.syncHeld()
      return
    }
    if (!this.followedCheckpoint) {
      await this.follow()
      if (await this.retryObligations()) await this.save()
    }
    if (this.report.bootstrapped && this.confirm.size) {
      await this.recheck()
      // Recheck can add obligations after follow() has saved the frontier.
      await this.save()
    }
    if (this.opts.protectMissing && (await this.state.getMeta?.('pull-rewind-frontier')) != null)
      await this.state.setMeta?.('pull-rewind-frontier', null)
    const selected = new Set(this.recoveryOwners.keys())
    for (const change of this.heldFiles.values()) {
      if (await this.reserveDisplacedSource(change)) selected.add(change.file_id)
      if (
        change.op === 'modify' &&
        !(await this.state.byFileId(change.file_id)) &&
        (await this.state.getMeta?.(`pull-write:${change.file_id}`)) != null &&
        (await this.fs.stat(change.path)) === null
      )
        selected.add(change.file_id)

      if (await this.peerCaptureRevision(change)) selected.add(change.file_id)
      if (await this.peerMoveInstallation(change)) selected.add(change.file_id)
      if (await this.adoptedMoveRevision(change.file_id)) selected.add(change.file_id)
      if (await this.peerInterruptedMove(change.file_id)) selected.add(change.file_id)
      const predecessor = await this.replacementCapture(change)
      if (predecessor) {
        selected.add(predecessor.fileId)
        selected.add(change.file_id)
      }
    }
    if (selected.size) await this.placeCurrentHead(selected)
    this.syncHeld()
  }

  /** Feed evidence can explain a missing source or a case alias without a local intent. */
  private async reserveDisplacedSource(change: ChangeItem): Promise<boolean> {
    const peers = this.opts.peerPublications
    if (
      (peers &&
        (!peers.withEffectTurn || !peers.reconciliationOwner || !this.opts.protectMissing)) ||
      (!peers &&
        (change.op !== 'move' ||
          change.prev_path === null ||
          this.fs.pathKey === undefined ||
          this.fs.pathKey(change.prev_path) !== this.fs.pathKey(change.path))) ||
      this.recoveryOwners.has(change.file_id) ||
      change.sha === null ||
      change.size === null
    )
      return false
    const { file_id: id, path: target, sha, size } = change
    const generation = await generationOf(this.state)
    const reserve = () =>
      transact(this.state, async (tx) => {
        const base = await tx.byFileId(id)
        const source = base?.path ?? change.prev_path
        const aliases =
          source !== null &&
          source !== target &&
          this.fs.pathKey !== undefined &&
          this.fs.pathKey(source) === this.fs.pathKey(target)
        if (
          source === null ||
          (!peers && (base !== null || !aliases)) ||
          (!base && (change.op !== 'move' || !aliases)) ||
          base?.wirePath === target ||
          (await generationOf(tx)) !== generation ||
          (await olderPull(tx, change, base)) ||
          (await tx.getJournal()) ||
          (await tx.getMeta?.(`pull-write:${id}`)) != null ||
          (await reconciliationById(tx, id)) ||
          this.defers(target) ||
          this.defers(base?.wirePath ?? source) ||
          this.opts.filter.excluded(target, size) ||
          this.opts.filter.excluded(base?.wirePath ?? source, base?.size ?? size) ||
          hostPathRefusal(this.fs, target) ||
          (await placementRefusal(this.client, tx, change, base))
        )
          return null
        for (const path of [source, target])
          if ((await reconciliationByPath(tx, path)).length) return null
        if (peers && !(await peerPullAllowed(peers, tx, change, base))) return null
        const sourcePresent = !aliases && (await this.fs.stat(source)) !== null
        if (sourcePresent) return null
        if ((await this.fs.stat(target)) === null) {
          if (
            !base ||
            !aliases ||
            change.op !== 'move' ||
            change.prev_path !== base.wirePath ||
            this.isNoted(change, base)
          )
            return null
          if (
            planRecovery({
              evidence: 'pending',
              scope: 'included',
              head: 'live',
              source: { kind: 'absent' },
              target: { kind: 'absent' },
              absenceExplained: true,
            }) !== 'restore head'
          )
            return null
        }
        this.assertClaim()
        const revision = crypto.randomUUID()
        await writeReconciliation(tx, id, {
          schema: 1,
          connection: peers?.reconciliationOwner ?? 'local',
          generation,
          revision,
          fileId: id,
          paths: [target, source],
          interruptedMove: true,
          baseline: base,
          incoming: { versionId: change.version_id, sha, size },
          artifacts: [],
        })
        const owners = await currentHeadOwners(tx)
        owners.set(id, revision)
        await saveCurrentHeadOwners(tx, owners)
        return revision
      })
    const revision = peers?.withEffectTurn
      ? await peers.withEffectTurn(reserve, this.opts.signal)
      : await reserve()
    if (!revision) return false
    this.recoveryOwners.set(id, revision)
    return true
  }

  private async peerMoveInstallation(change: ChangeItem, generation?: string | null) {
    const peers = this.opts.peerPublications
    if (!peers?.record || !peers.lookupReconciliation || change.sha === null) return null
    const lookup = await peers.lookupReconciliation({ fileId: change.file_id })
    if (lookup.status !== 'unresolved' || lookup.records.length !== 1) return null
    const [record] = lookup.records
    if (
      !record?.baseline ||
      record.generation !==
        (generation === undefined ? await generationOf(this.state) : generation) ||
      record.paths[0] !== change.path ||
      record.baseline.path === change.path ||
      record.incoming?.versionId !== change.version_id ||
      record.incoming.sha !== change.sha ||
      record.incoming.size !== change.size
    )
      return null
    const entry = await this.state.byFileId(change.file_id)
    if (
      entry?.path !== record.baseline.path ||
      entry.versionId !== record.baseline.versionId ||
      (await this.fs.stat(entry.path)) !== null
    )
      return null
    for (const artifact of record.artifacts) {
      if (
        (artifact.kind === 'receipt' || artifact.kind === 'stage') &&
        (await this.fs.installedFile?.(artifact.id, change.path, change.sha))
      )
        return { entry, revision: record.revision, sha: change.sha, receipt: artifact.id }
    }
    return null
  }

  private async replacementCapture(change: ChangeItem, generation?: string | null) {
    const peers = this.opts.peerPublications
    if (!peers?.record || !peers.lookupReconciliation) return null
    const entry = await this.state.byFileId(change.file_id)
    if (change.op === 'delete' && !entry) return null
    const path = entry?.path ?? change.path
    const lookup = await peers.lookupReconciliation({ path })
    if (lookup.status !== 'unresolved' || lookup.records.length !== 1) return null
    const [record] = lookup.records
    if (
      !record ||
      record.fileId === change.file_id ||
      record.paths.length !== 1 ||
      record.paths[0] !== path ||
      record.generation !==
        (generation === undefined ? await generationOf(this.state) : generation) ||
      !record.artifacts.some((artifact) => artifact.kind === 'capture')
    )
      return null
    return record
  }

  private async adoptedMoveRevision(id: string, generation?: string | null) {
    const lookup = await this.opts.peerPublications?.lookupReconciliation?.({ fileId: id })
    if (lookup?.status !== 'unresolved' || lookup.records.length !== 1) return null
    const [record] = lookup.records
    return record &&
      record.generation ===
        (generation === undefined ? await generationOf(this.state) : generation) &&
      (await isAdoptedPeerMove(this.fs, this.state, record))
      ? record.revision
      : null
  }

  private async peerMovedBaseline(record: ReconciliationRecord) {
    const base = record.baseline
    if (!base || !record.movedObject || base.path === record.movedObject.target) return false
    const entry = await this.state.byFileId(record.fileId)
    return (
      entry !== null &&
      entry.path === base.path &&
      entry.versionId === base.versionId &&
      entry.sha === base.sha &&
      (await this.fs.stat(base.path)) === null
    )
  }

  private async peerInterruptedMove(id: string, generation?: string | null) {
    const peers = this.opts.peerPublications
    if (!peers?.withEffectTurn || !peers.record || !this.fs.fileIdentity) return null
    const lookup = await peers.lookupReconciliation?.({ fileId: id })
    if (lookup?.status !== 'unresolved' || lookup.records.length !== 1) return null
    const [record] = lookup.records
    return record?.movedObject &&
      record.baseline &&
      record.generation ===
        (generation === undefined ? await generationOf(this.state) : generation) &&
      (await this.peerMovedBaseline(record))
      ? record
      : null
  }

  private async retainPeerMovedBaseline(id: string, generation: string | null) {
    const peers = this.opts.peerPublications
    if (!peers?.withEffectTurn) return null
    return peers.withEffectTurn(async () => {
      const record = await this.peerInterruptedMove(id, generation)
      if (!record?.movedObject || !record.baseline) return null
      const { target, identity } = record.movedObject
      if (this.defers(target) || this.opts.filter.excluded(target, record.baseline.size))
        return null
      if ((await this.state.getJournal()) || (await this.state.getMeta?.(`pull-write:${id}`)))
        return null
      if ((await pathOccupant(this.fs, this.state, target, id)) !== null) return null
      const stat = await this.fs.stat(target)
      if (!stat) return record.revision
      if ((await this.fs.fileIdentity?.(target)) !== identity) return null
      const authority = {
        ...peers,
        lookupReconciliation: async (
          key: Parameters<NonNullable<typeof peers.lookupReconciliation>>[0]
        ) => {
          const found = await peers.lookupReconciliation!(key)
          return found.status === 'unresolved' &&
            found.records.length === 1 &&
            found.records[0]?.fileId === id &&
            found.records[0].revision === record.revision
            ? { status: 'none' as const }
            : found
        },
      }
      const base = record.baseline
      const retained = await retainRemoval(
        this.fs,
        {
          path: target,
          expected: { ...record.baseline, identity, mtime: stat.mtime },
          effect: { kind: 'remove' },
          authorize: async () => {
            this.assertClaim()
            return (
              (await this.peerInterruptedMove(id, generation))?.revision === record.revision &&
              (await pathOccupant(this.fs, this.state, target, id)) === null &&
              (await peerOwnershipAllowed(
                authority,
                this.state,
                [{ fileId: id }, { path: base.path }, { path: target }],
                { row: base }
              ))
            )
          },
        },
        { peerAware: true, keepCaptured: true }
      )
      return retained ? record.revision : null
    }, this.opts.signal)
  }

  private async peerCaptureRevision(change: ChangeItem, generation?: string | null) {
    const peers = this.opts.peerPublications
    if (!peers?.withEffectTurn || !peers.lookupReconciliation || !peers.record) return null
    const lookup = await peers.lookupReconciliation({ fileId: change.file_id })
    if (lookup.status !== 'unresolved' || lookup.records.length !== 1) return null
    const [record] = lookup.records
    if (
      !record ||
      record.generation !==
        (generation === undefined ? await generationOf(this.state) : generation) ||
      record.paths.length !== 1 ||
      !record.artifacts.some((artifact) => artifact.kind === 'capture')
    )
      return null
    if (change.op === 'delete' && record.paths[0] !== change.path) return null
    const entry = await this.state.byFileId(change.file_id)
    if (
      !entry ||
      (entry.path === record.paths[0] && entry.versionId === record.baseline?.versionId)
    )
      return record.revision
    return null
  }

  private async captureHasNoVictim(revision: string): Promise<boolean> {
    return (
      /^[a-f0-9-]{36}$/i.test(revision) &&
      (await this.fs.stat(`.abele-sync/retained-removals/${revision}/victim`)) === null
    )
  }

  private async settlePeerCapture(change: ChangeItem, generation: string | null): Promise<boolean> {
    const peers = this.opts.peerPublications
    const revision = await this.peerCaptureRevision(change, generation)
    if (!revision || !peers?.withEffectTurn) return false
    return peers.withEffectTurn(
      () =>
        transact(this.state, async (tx) => {
          checkCancellation(this.opts.signal)
          const entry = await tx.byFileId(change.file_id)
          if (
            !entry ||
            entry.path !== change.path ||
            (await tx.getJournal()) ||
            (await tx.getMeta?.('pull-write:' + entry.fileId)) != null ||
            (await generationOf(tx)) !== generation ||
            (await olderPull(tx, change, entry)) ||
            (await reconciliationById(tx, change.file_id)) ||
            (await this.peerCaptureRevision(change, generation)) !== revision ||
            (await this.fs.stat(entry.path)) !== null
          )
            return false
          await tx.delete(entry.path)
          await recordPull(tx, change, true)
          await publishPeerSettlement(peers, tx, entry, change, { status: 'removed' })
          return true
        }),
      this.opts.signal
    )
  }

  private async placeCurrentHead(ids: ReadonlySet<string>): Promise<void> {
    const generation = await generationOf(this.state)
    const head = this.reached
    const selected = await readCurrentHeads(
      this.client,
      ids,
      head,
      this.opts.signal,
      this.assertClaim
    )
    if (selected === null || (await generationOf(this.state)) !== generation) {
      this.report.currentHeadUnavailable = true
      return
    }
    this.report.currentHeadAbsent = [...ids].filter((id) => !selected.has(id))
    const items = [...selected.values()]
    const changes: ChangeItem[] = []
    const captures: {
      change: ChangeItem
      fileId: string
      revision: string
      adoptedMove?: true
      uninstalledMove?: true
    }[] = []
    for (const row of items) {
      const change = asCreate(row)
      const owner = this.recoveryOwners.get(row.file_id)
      // Keep the current-head restriction through disposal of the old hand-off.
      if (owner) await this.placer.pending.retireSupersededHandoff(change, owner)
      const passive = await this.protectAliases(row.file_id, row, generation)
      if (passive !== null) {
        if (passive) {
          await this.placer.pending.resumeCurrentHeadStage(change, owner!)
          changes.push(change)
        } else this.hold(change)
        continue
      }
      const adopted = await this.adoptedMoveRevision(change.file_id, generation)
      if (adopted) {
        captures.push({ change, fileId: change.file_id, revision: adopted, adoptedMove: true })
        continue
      }
      const installation = await this.peerMoveInstallation(change, generation)
      if (installation) {
        this.peerCapturePlacement = {
          fileId: change.file_id,
          revision: installation.revision,
          target: change.path,
          replacing: false,
          beforeCapture: false,
          installation,
        }
        try {
          if ((await this.placer.adoptExisting(change, installation.entry, true)) === true) {
            this.resolve(change)
            this.report.applied++
            continue
          }
        } finally {
          this.peerCapturePlacement = null
        }
      }
      const interrupted =
        !this.opts.filter.excluded(row.path, row.size) && !this.defers(row.path)
          ? await this.retainPeerMovedBaseline(row.file_id, generation)
          : null
      if (interrupted) {
        captures.push({
          change,
          fileId: change.file_id,
          revision: interrupted,
          uninstalledMove: true,
        })
        continue
      }
      const revision = await this.peerCaptureRevision(change, generation)
      const entry = revision ? await this.state.byFileId(row.file_id) : null
      if (
        revision &&
        (!entry || (await this.fs.stat(entry.path)) === null) &&
        (await this.fs.stat(row.path)) === null
      )
        captures.push({ change, fileId: change.file_id, revision })
      else {
        const predecessor = await this.replacementCapture(change, generation)
        if (predecessor && ids.has(predecessor.fileId) && !selected.has(predecessor.fileId))
          captures.push({ change, fileId: predecessor.fileId, revision: predecessor.revision })
        else if (await this.preserveRecoveryEdits(row.file_id, row, generation)) {
          if (owner) await this.placer.pending.resumeCurrentHeadStage(change, owner)
          changes.push(change)
        } else this.hold(change)
      }
    }
    let clearedAbsentHold = false
    for (const id of this.report.currentHeadAbsent) {
      const held = this.holds.records.get(id)
      if (held?.change.op === 'delete' && (await this.settlePeerCapture(held.change, generation))) {
        this.resolve(held.change)
        clearedAbsentHold = true
        continue
      }
      const entry = await this.state.byFileId(id)
      // The sequenced deletion can finish an empty peer allocation through
      // ordinary conditional capture. Process it before any replacement.
      if (entry && held?.change.op === 'delete' && held.change.seq > 0 && held.change.seq <= head) {
        const adopted = await this.adoptedMoveRevision(id, generation)
        if (adopted) {
          captures.push({ change: held.change, fileId: id, revision: adopted, adoptedMove: true })
          continue
        }
        const revision = await this.peerCaptureRevision(held.change, generation)
        if (
          revision &&
          entry.path === held.change.path &&
          (await this.captureHasNoVictim(revision))
        ) {
          captures.unshift({ change: held.change, fileId: id, revision })
          continue
        }
      }
      if (
        held &&
        (held.change.op === 'delete' || this.passedOver(held.change)) &&
        held.change.seq > 0 &&
        held.change.seq <= head
      ) {
        const predecessor = await this.replacementCapture(held.change, generation)
        if (predecessor && ids.has(predecessor.fileId) && !selected.has(predecessor.fileId)) {
          captures.push({
            change: held.change,
            fileId: predecessor.fileId,
            revision: predecessor.revision,
          })
          continue
        }
      }
      // An absent head confirms a held tombstone. Without a tombstone the
      // inventory alone can only retire a baseline whose path is missing.
      if (
        entry &&
        this.recoveryOwners.has(id) &&
        held?.change.op === 'delete' &&
        held.change.seq > 0 &&
        held.change.seq <= head
      ) {
        if (await this.preserveRecoveryEdits(id, null, generation)) changes.push(held.change)
      } else if (entry && (await this.fs.stat(entry.path)) === null) {
        if (await this.accountForMissingHead(entry, generation)) changes.push(goneFrom(entry, head))
      } else if (!entry) {
        if (!(await this.preserveRecoveryEdits(id, null, generation))) continue
        const held = this.holds.records.get(id)
        if (held && held.change.seq <= head) {
          if (!this.recoveryOwners.has(id)) {
            if ((await this.fs.stat(held.change.path)) !== null) continue
            const retired = await this.placer.pending.retireDecision(held.change)
            if (retired.held.length) continue
          }
          this.holds.resolve(held.change)
          clearedAbsentHold = true
        }
      }
    }
    if (items.length) await this.client.rememberManifest?.(items)
    this.currentHeadPlacement = true
    const invalidateHead = () => {
      this.report.currentHeadUnavailable = true
      this.report.currentHeadAbsent = undefined
      return false
    }
    this.validatePreparedHead = async () => {
      if (this.report.currentHeadUnavailable) return false
      if (
        (await this.client.state()).head_seq === head &&
        (await generationOf(this.state)) === generation
      )
        return true
      return invalidateHead()
    }
    this.validatePreparedAuthority = async (id) => {
      this.assertClaim()
      if (this.report.currentHeadUnavailable) return false
      if ((await generationOf(this.state)) !== generation) return invalidateHead()
      const expected = this.recoveryOwners.get(id)
      const owners = await currentHeadOwners(this.state)
      const record = expected === undefined ? null : await reconciliationById(this.state, id)
      if (
        owners.get(id) !== expected ||
        (expected !== undefined && record?.revision !== expected) ||
        (this.passiveOwners.has(id) && (record?.schema !== 2 || record.generation !== generation))
      )
        return invalidateHead()
      return true
    }
    try {
      if (changes.length) await this.page(changes)
      if (this.report.currentHeadUnavailable) return
      for (const { change, fileId, revision, adoptedMove, uninstalledMove } of captures) {
        if (
          fileId !== change.file_id &&
          ((await this.state.byFileId(fileId)) ||
            (!(await this.state.byFileId(change.file_id)) &&
              (await this.fs.stat(change.path)) !== null))
        ) {
          this.hold(change)
          continue
        }
        this.peerCapturePlacement = {
          fileId,
          revision,
          target: change.path,
          replacing: fileId !== change.file_id,
          beforeCapture: !adoptedMove && fileId === change.file_id && change.op === 'delete',
          adoptedMove,
          uninstalledMove,
        }
        try {
          await this.page([change])
          if (this.report.currentHeadUnavailable) return
        } finally {
          this.peerCapturePlacement = null
        }
      }
      // Standalone stages keep a retirement alias until the cleanup ack.
      if (this.passiveOwners.size) await this.placer.pending.flushCleanup()
      await this.finishCurrentHeadOwners(selected, generation)
      if (items.length || changes.length || clearedAbsentHold) await this.save()
    } finally {
      this.currentHeadPlacement = false
      this.validatePreparedHead = undefined
      this.validatePreparedAuthority = undefined
    }
  }

  private async accountForMissingHead(entry: StateEntry, generation: string | null) {
    const id = entry.fileId
    const revision = this.recoveryOwners.get(id)
    if (!revision) return true
    if (!(await this.preserveRecoveryEdits(id, null, generation))) return false
    const record = await reconciliationById(this.state, id)
    if (record?.revision !== revision || (await generationOf(this.state)) !== generation)
      return false
    const source = (await this.fs.stat(entry.path))
      ? ({ kind: 'present', ownership: 'unverified' } as const)
      : ({ kind: 'absent' } as const)
    let target: RecoveryFacts['target'] = { kind: 'absent' }
    for (const path of record.schema === 2 ? [] : record.paths) {
      if (path === entry.path || record.preservedCopies?.includes(path)) continue
      const observed = await this.fs.stat(path)
      if (!observed || this.opts.filter.excluded(path.normalize('NFC'), observed.size)) continue
      const occupant = await this.state.get(path)
      if (!occupant || occupant.fileId === id) {
        target = { kind: 'present', ownership: 'unverified' }
        break
      }
    }
    return (
      planRecovery({
        evidence: 'pending',
        scope: 'included',
        head: 'absent',
        source,
        target,
      }) === 'retire private work'
    )
  }

  /** Preserve distinct bytes under the same restriction that protects the move. */
  private async preserveRecoveryEdits(
    id: string,
    row: ManifestItem | null,
    generation: string | null
  ): Promise<boolean> {
    const revision = this.recoveryOwners.get(id)
    if (!revision) return true
    const passive = await this.protectAliases(id, row, generation)
    if (passive !== null) return passive
    const peers = this.opts.peerPublications
    const preserve = async () => {
      const record = await reconciliationById(this.state, id)
      if (!record) return true
      if (
        record.schema === 2 ||
        record.revision !== revision ||
        (await generationOf(this.state)) !== generation
      )
        return false
      if (
        (row && this.opts.filter.excluded(row.path, row.size)) ||
        record.paths.some((path) => this.defers(path.normalize('NFC')))
      )
        return true
      const moveTarget = record.movedObject?.target ?? record.paths[0]
      const observedMoveTarget =
        record.interruptedMove && moveTarget ? await this.fs.stat(moveTarget) : null
      const peerMoveSource =
        peers &&
        record.interruptedMove &&
        record.baseline &&
        record.baseline.sha === record.incoming?.sha &&
        record.baseline.size === record.incoming?.size &&
        row &&
        moveTarget &&
        row.path === moveTarget &&
        row.sha !== record.baseline.sha &&
        caseKey(record.baseline.path) !== caseKey(moveTarget)
          ? record.baseline.path
          : undefined
      // Account for an independent source before retiring its equal old destination.
      const paths = peerMoveSource
        ? [peerMoveSource, ...record.paths.filter((path) => path !== peerMoveSource)]
        : record.paths
      for (const path of paths) {
        if (record.preservedCopies?.includes(path)) continue
        this.assertClaim()
        const stat = await this.fs.stat(path)
        if (!stat) continue
        const base = await this.state.byFileId(id)
        if (this.opts.filter.excluded(path.normalize('NFC'), stat.size)) {
          if (!row && !base) continue
          return false
        }
        const occupant = await pathOccupant(this.fs, this.state, path, id)
        if (occupant && occupant.fileId !== id) {
          if (
            !row ||
            (occupant.path === path &&
              base?.versionId === row.version_id &&
              base.wirePath === row.path &&
              caseKey(path) !== caseKey(base.path))
          )
            continue
          return false
        }
        // A peer may have placed the head after our preservation move and
        // before this restart. Leave that installation for page() to adopt
        // through its normal publication and filesystem rechecks.
        if (peers && row && row.path === path) {
          const publication = await peers.lookup({ fileId: id })
          if (
            publication.status === 'published' &&
            publication.generation === generation &&
            publication.entry.path === path &&
            publication.entry.versionId === row.version_id &&
            publication.entry.sha === row.sha &&
            publication.entry.size === row.size &&
            publication.observed?.path === path
          )
            continue
        }
        if (
          !(await peerOwnershipAllowed(peers, this.state, [{ fileId: id }, { path }], {
            row: base,
          }))
        )
          return false
        const identity = (await this.fs.fileIdentity?.(path)) ?? undefined
        const fingerprint = async () => {
          if (this.fs.verifiedInstallation)
            for (const candidate of [row, record.baseline, record.incoming]) {
              if (!candidate?.sha || candidate.size !== stat.size) continue
              const expected = { sha: candidate.sha, size: candidate.size }
              if (await this.fs.verifiedInstallation(path, expected)) return expected
            }
          return freshFingerprintFile(this.fs, path, this.hash, this.opts.signal)
        }
        const proof = await fingerprint().catch(async (error: unknown) => {
          if (!(error instanceof EngineError) || error.code !== 'io') throw error
          if (!(await this.fs.stat(path))) return null
          throw new ConflictCopyError(error.message)
        })
        if (!proof) continue
        const movedBaseline =
          record.generation === generation &&
          identity !== undefined &&
          record.movedObject?.target === path &&
          record.movedObject.identity === identity &&
          (record.baseline?.versionId === base?.versionId || (!row && !base)) &&
          record.baseline?.sha === proof.sha &&
          record.baseline.size === proof.size
        if (movedBaseline) {
          // A matching stage still needs the old base at its destination.
          if (
            row?.version_id === record.incoming?.versionId &&
            row?.path === path &&
            record.artifacts.some(({ kind }) => kind === 'stage')
          )
            continue
        }
        const alias = record.paths[1]
        if (
          !peers &&
          !base &&
          !record.baseline &&
          record.interruptedMove &&
          row?.kind === 'attachment' &&
          row.path === path &&
          row.version_id === record.incoming?.versionId &&
          proof.sha !== row.sha &&
          stat.mtime > (row.mtime ?? 0) &&
          alias !== undefined &&
          alias !== path &&
          this.fs.pathKey !== undefined &&
          this.fs.pathKey(alias) === this.fs.pathKey(path) &&
          this.fs.conditionalFile
        ) {
          const moved = await transact(this.state, async (tx) => {
            if (
              (await generationOf(tx)) !== generation ||
              (await currentHeadOwners(tx)).get(id) !== revision ||
              (await reconciliationById(tx, id))?.revision !== revision ||
              (await tx.byFileId(id)) ||
              (await tx.getJournal()) ||
              (await tx.getMeta?.(`pull-write:${id}`)) != null ||
              (await pathOccupant(this.fs, tx, path, id)) !== null
            )
              return false
            for await (const listed of this.fs.list()) {
              if (listed.path !== alias && listed.path !== path) continue
              if (
                listed.path === alias &&
                !(await this.fs.conditionalFile!({
                  path: alias,
                  expected: { ...proof, identity, mtime: stat.mtime },
                  effect: { kind: 'move', to: path },
                }))
              )
                return false
              // The server revision is the comparison base. The newer bytes
              // on disk remain dirty so ordinary push updates this identity.
              if (!(await this.fs.stat(path))) return false
              await tx.put({
                path,
                wirePath: row.path,
                fileId: id,
                versionId: row.version_id,
                sha: row.sha,
                size: row.size,
                mtime: row.mtime ?? 0,
              })
              await recordPull(tx, asCreate(row))
              return true
            }
            return false
          })
          return moved
        }
        let oneCopyAlreadyPreserved = false
        if (
          identity === undefined &&
          record.interruptedMove &&
          row?.path === path &&
          row.version_id === record.incoming?.versionId &&
          record.paths[0] === path &&
          record.baseline &&
          caseKey(record.baseline.path) !== caseKey(path) &&
          row.sha !== proof.sha &&
          record.baseline.sha === proof.sha &&
          record.baseline.size === proof.size &&
          record.artifacts.some(({ kind }) => kind === 'stage') &&
          (await this.fs.stat(record.baseline.path)) !== null
        ) {
          // Both names survive. Keep the source recreation and retain the
          // matching old destination body instead of uploading it again.
          const source = await freshFingerprintFile(
            this.fs,
            record.baseline.path,
            this.hash,
            this.opts.signal
          )
          oneCopyAlreadyPreserved = source.sha === proof.sha && source.size === proof.size
        }
        if (
          identity === undefined &&
          record.interruptedMove &&
          record.paths[0] === path &&
          row !== null &&
          base?.versionId === row.version_id &&
          base.wirePath === row.path &&
          caseKey(path) !== caseKey(base.path) &&
          record.baseline?.sha === proof.sha &&
          record.baseline.size === proof.size &&
          record.artifacts.some(({ kind }) => kind === 'stage')
        ) {
          for (const copy of record.preservedCopies ?? []) {
            if (!(await this.fs.stat(copy))) continue
            const saved = await freshFingerprintFile(this.fs, copy, this.hash, this.opts.signal)
            if (saved.sha === proof.sha && saved.size === proof.size) {
              oneCopyAlreadyPreserved = true
              break
            }
          }
        }
        if (
          peerMoveSource &&
          path === moveTarget &&
          proof.sha === record.baseline?.sha &&
          proof.size === record.baseline.size
        ) {
          const sourceCopies = (await reconciliationById(this.state, id))?.preservedCopies ?? []
          for (const copy of sourceCopies) {
            if (!(await this.fs.stat(copy))) continue
            const saved = await freshFingerprintFile(this.fs, copy, this.hash, this.opts.signal)
            if (saved.sha === proof.sha && saved.size === proof.size) {
              oneCopyAlreadyPreserved = true
              break
            }
          }
        }
        const exactUnsettledArrival =
          record.uninstalledCreate === true &&
          record.baseline === null &&
          record.paths[0] === path &&
          record.incoming?.sha === proof.sha &&
          record.incoming.size === proof.size
        if (
          oneCopyAlreadyPreserved ||
          ((movedBaseline || exactUnsettledArrival) &&
            (!row ||
              row.sha !== proof.sha ||
              row.size !== proof.size ||
              caseKey(path) !== caseKey(row.path)))
        ) {
          const retained = await retainRemoval(
            this.fs,
            {
              path,
              expected: { ...proof, identity, mtime: stat.mtime },
              effect: { kind: 'remove' },
              authorize: async () => {
                checkCancellation(this.opts.signal)
                this.assertClaim()
                return (
                  (await generationOf(this.state)) === generation &&
                  (await reconciliationById(this.state, id))?.revision === revision &&
                  (await currentHeadOwners(this.state)).get(id) === revision &&
                  (await peerOwnershipAllowed(peers, this.state, [{ fileId: id }, { path }], {
                    row: base,
                  }))
                )
              },
            },
            { peerAware: !!peers, keepCaptured: true }
          )
          if (!retained) return false
          this.opts.log?.(`pull: retained obsolete moved bytes from ${path}`)
          continue
        }
        const unprovenStagedSource =
          identity === undefined &&
          row !== null &&
          row.version_id === record.incoming?.versionId &&
          (row.sha !== proof.sha || row.size !== proof.size) &&
          record.artifacts.some(({ kind }) => kind === 'stage')
        // Two public names on a host without identity are ambiguous even
        // when they have equal content. Keep the source in a visible copy.
        const committedHead =
          base !== null &&
          row?.version_id === base.versionId &&
          path === base.path &&
          row.path === base.wirePath &&
          row.sha === proof.sha &&
          row.size === proof.size &&
          record.baseline?.versionId !== base.versionId
        const replacedBaseline =
          !committedHead &&
          record.baselineIdentity !== undefined &&
          path === record.baseline?.path &&
          identity !== undefined &&
          identity !== record.baselineIdentity
        let preservedMoveTarget = false
        if (
          record.interruptedMove &&
          path === record.baseline?.path &&
          observedMoveTarget === null &&
          identity === undefined
        ) {
          for (const copy of record.preservedCopies ?? []) {
            if (!(await this.fs.stat(copy))) continue
            const saved = await freshFingerprintFile(this.fs, copy, this.hash, this.opts.signal)
            if (saved.sha === record.baseline.sha && saved.size === record.baseline.size) {
              preservedMoveTarget = true
              break
            }
          }
        }
        const recreatedSource =
          record.interruptedMove &&
          path === record.baseline?.path &&
          moveTarget !== undefined &&
          caseKey(path) !== caseKey(moveTarget) &&
          (identity !== undefined && record.movedObject
            ? identity !== record.movedObject.identity
            : unprovenStagedSource || observedMoveTarget !== null || preservedMoveTarget)
        // A recreated destination can match an old version byte for byte
        // without belonging to the ledger. Preserve it when placing the head
        // would otherwise overwrite that untracked object.
        const occupiesHead = row && caseKey(path) === caseKey(row.path) && base?.path !== path
        // A tombstone can retire the unchanged tracked source. Elsewhere,
        // unproven bytes must stay visible before the restriction is released.
        const aliasesBase =
          base !== null &&
          this.fs.pathKey !== undefined &&
          this.fs.pathKey(path) === this.fs.pathKey(base.path)
        const replacedMoveAlias =
          aliasesBase &&
          record.baseline?.versionId === base?.versionId &&
          record.movedObject !== undefined &&
          this.fs.pathKey?.(record.movedObject.target) === this.fs.pathKey?.(path) &&
          identity !== undefined &&
          identity !== record.movedObject.identity
        const knownBytes = row
          ? [
              record.movedObject?.target === path &&
              base &&
              base.versionId !== record.baseline?.versionId
                ? null
                : record.baseline,
              record.interruptedMove ? record.incoming : null,
            ]
          : [path === base?.path || aliasesBase ? record.baseline : null]
        const matchesHead =
          row?.sha === proof.sha &&
          row.size === proof.size &&
          (record.baseline !== null ||
            (this.fs.pathKey?.(path) ?? caseKey(path)) ===
              (this.fs.pathKey?.(row.path) ?? caseKey(row.path)))
        // A committed head can coexist with an intermediate name after a
        // second crash. Equal bytes cannot account for both physical files.
        const besideInstalledHead =
          record.interruptedMove &&
          row !== null &&
          base?.versionId === row.version_id &&
          base.wirePath === row.path &&
          (this.fs.pathKey?.(path) ?? caseKey(path)) !==
            (this.fs.pathKey?.(base.path) ?? caseKey(base.path)) &&
          (await this.fs.stat(base.path)) !== null
        const ownership = recoveryObjectOwnership({
          installed:
            !!matchesHead &&
            !recreatedSource &&
            !besideInstalledHead &&
            (replacedBaseline || replacedMoveAlias) &&
            (await this.fs.verifiedInstallation?.(path, proof)) === true,
          independent: !!(
            recreatedSource ||
            replacedBaseline ||
            replacedMoveAlias ||
            besideInstalledHead
          ),
          matchesHead: !!matchesHead,
          matchesBaseline:
            (!occupiesHead || aliasesBase) &&
            knownBytes.some((item) => item?.sha === proof.sha && item.size === proof.size),
        })
        if (
          planRecovery({
            evidence: 'pending',
            scope: 'included',
            head: row ? 'live' : 'absent',
            source: { kind: 'absent' },
            target: { kind: 'present', ownership },
          }) !== 'preserve'
        )
          continue
        const copy = await moveToCopy(
          this.client,
          this.fs,
          this.opts.filter,
          { path, label: 'local ', content: { ...proof, identity, mtime: stat.mtime } },
          async (name) => {
            if (
              (row && caseKey(name) === caseKey(row.path)) ||
              (await pathOccupant(this.fs, this.state, name, id)) ||
              !(await peerOwnershipAllowed(peers, this.state, [{ path: name }], { row: null }))
            )
              throw new ConflictCopyError('conflict copy path occupied')
            await transact(this.state, async (tx) => {
              const current = await reconciliationById(tx, id)
              if (
                current?.revision !== revision ||
                (await generationOf(tx)) !== generation ||
                (await currentHeadOwners(tx)).get(id) !== revision ||
                (await reconciliationByPath(tx, name)).some((other) => other.fileId !== id) ||
                current.paths.some(
                  (path) =>
                    caseKey(path) === caseKey(name) && !current.preservedCopies?.includes(path)
                )
              )
                throw new ConflictCopyError('pull recovery changed during preservation')
              await writeReconciliation(tx, id, {
                ...current,
                paths: [...new Set([...current.paths, name])],
                preservedCopies: [...new Set([...(current.preservedCopies ?? []), name])],
              })
            })
          },
          async () => {
            checkCancellation(this.opts.signal)
            this.assertClaim()
            return true
          }
        )
        if (!copy) return false
        this.opts.log?.(`pull: preserved local bytes from ${path} as ${copy}`)
      }
      return true
    }
    try {
      return peers?.withEffectTurn
        ? await peers.withEffectTurn(preserve, this.opts.signal)
        : await preserve()
    } catch (error) {
      if (!(error instanceof ConflictCopyError) && !changedUnderRead(error)) throw error
      this.opts.log?.(
        `pull: holding ${row?.path ?? id}: ${error instanceof Error ? error.message : String(error)}`
      )
      return false
    }
  }

  private async protectAliases(id: string, row: ManifestItem | null, generation: string | null) {
    const revision = this.recoveryOwners.get(id)
    if (!revision) return null
    const initial = await reconciliationById(this.state, id)
    if (initial?.schema !== 2 && !initial?.interruptedMove) return null
    const protect = () =>
      transact(this.state, async (tx) => {
        this.assertClaim()
        const record = await reconciliationById(tx, id)
        if (record?.revision !== revision || JSON.stringify(record) !== JSON.stringify(initial))
          return false
        const passive = await passiveHandoff(
          this.fs,
          tx,
          record,
          row?.path ?? null,
          row?.version_id ?? null,
          generation
        )
        if (passive === null) return null
        if (passive === 'held') return false
        const raw = await tx.getMeta?.(`pull-write:${id}`)
        if (raw != null) {
          const intent = decodePullIntent(raw, id)
          if (
            !intent.compatibilityHandoff &&
            (record.schema === 1 || intent.base !== null || intent.from !== null || intent.rollback)
          )
            return false
        }
        if (record.schema === 1) await writeReconciliation(tx, id, passive)
        return passive
      })
    const peers = this.opts.peerPublications
    const result = peers?.withEffectTurn
      ? await peers.withEffectTurn(protect, this.opts.signal)
      : await protect()
    if (result === null || result === false) return result
    this.passiveOwners.set(id, result)
    return true
  }

  private async finishCurrentHeadOwners(
    selected: Map<string, ManifestItem>,
    generation: string | null,
    committedOnly = false
  ) {
    for (const [id, revision] of this.recoveryOwners) {
      if (committedOnly && (await reconciliationById(this.state, id))?.schema !== 2) continue
      const finish = () =>
        transact(this.state, async (tx) => {
          this.assertClaim()
          if ((await generationOf(tx)) !== generation) return
          const owners = await currentHeadOwners(tx)
          if (owners.get(id) !== revision || this.heldFiles.has(id)) return
          const record = await reconciliationById(tx, id)
          if (record && record.revision !== revision) return
          if (committedOnly && record?.schema !== 2) return
          if (record?.schema === 2) {
            if (record.generation !== generation) return
            const raw = await tx.getMeta?.(`pull-write:${id}`)
            if (raw != null && !decodePullIntent(raw, id).compatibilityHandoff) return
            if ((await readStaged(tx)).some(({ file_id }) => file_id === id)) return
          }
          const row = selected.get(id)
          const entry = await tx.byFileId(id)
          if (
            record?.schema === 2 &&
            (await passiveHandoff(
              this.fs,
              tx,
              record,
              row?.path ?? entry?.wirePath ?? null,
              row?.version_id ?? entry?.versionId ?? null,
              generation
            )) === 'held'
          )
            return
          const excludedHead = row && this.opts.filter.excluded(row.path, row.size)
          const settledExclusion =
            excludedHead && (!entry || this.opts.filter.excluded(entry.path, entry.size))
          if (committedOnly) {
            if (
              !entry ||
              !(await olderPull(tx, { file_id: id, seq: 0 }, entry, true)) ||
              !(await this.fs.stat(entry.path))
            )
              return
          } else if (
            !settledExclusion &&
            (row ? entry?.versionId !== row.version_id : entry !== null)
          )
            return
          if (
            row &&
            !settledExclusion &&
            (!entry || entry.wirePath !== row.path || (await this.fs.stat(entry.path)) === null)
          )
            return
          for (const path of record?.schema === 2 ? [] : (record?.paths ?? [])) {
            if (path === entry?.path || record?.preservedCopies?.includes(path)) continue
            const info = await this.fs.stat(path)
            if (!info) continue
            // The former spelling can still resolve to the installed file.
            if (row && !settledExclusion && entry && caseKey(path) === caseKey(entry.path)) {
              if (this.fs.pathKey) {
                if (this.fs.pathKey(path) === this.fs.pathKey(entry.path)) continue
              } else {
                const identity = await this.fs.fileIdentity?.(path)
                if (identity != null && identity === (await this.fs.fileIdentity?.(entry.path)))
                  continue
                if (identity == null) {
                  // stat accepts aliases on a case-insensitive host. The
                  // listing exposes the exact names when identity is absent.
                  const work = new ScanWork(scanScheduling(tx))
                  let onlyTarget = false
                  for await (const listed of this.fs.list()) {
                    await work.step()
                    if (caseKey(listed.path) !== caseKey(entry.path)) continue
                    onlyTarget = listed.path === entry.path
                    if (!onlyTarget) break
                  }
                  if (onlyTarget) continue
                }
              }
            }
            // A completed departure leaves excluded public bytes in place.
            if (
              (!row || excludedHead) &&
              this.opts.filter.excluded(path.normalize('NFC'), info.size)
            )
              continue
            if (
              row &&
              entry &&
              !record?.interruptedMove &&
              record?.baseline?.path === path &&
              caseKey(path) !== caseKey(entry.path)
            )
              continue
            // A separately published identity can own this path after the
            // original intent settles at the current head.
            const occupant = await tx.get(path)
            if (!occupant || occupant.fileId === id) return
          }
          this.assertClaim()
          if (record) await releaseReconciliation(tx, id, revision)
          await this.placer.pending.retireCompatibilityHandoff(tx, id)
          owners.delete(id)
          await saveCurrentHeadOwners(tx, owners)
          return owners
        })
      const peers = this.opts.peerPublications
      const remaining = peers?.withEffectTurn
        ? await peers.withEffectTurn(finish, this.opts.signal)
        : await finish()
      if (remaining) this.recoveryOwners = remaining
    }
  }

  private async changeRefusal(change: ChangeItem) {
    const host = change.op === 'delete' ? undefined : hostPathRefusal(this.fs, change.path)
    if (host) return host
    if (!this.client.pathRefusal && !(await hasStoredDirectoryRefusals(this.state))) return
    const entry = await this.state.byFileId(change.file_id)
    return placementRefusal(this.client, this.state, change, entry)
  }

  private async retryObligations(): Promise<boolean> {
    // An older refusal/hold must never become a clean base beneath a newer hold
    // for the same path. Coalesce the two durable collections as one snapshot.
    const changes = [...this.heldFiles.values(), ...this.refused.files.values()].sort(
      (a, b) => a.seq - b.seq
    )
    const retry: ChangeItem[] = []
    for (const change of newest(lastPerFile(changes))) {
      if (
        !(await this.changeRefusal(change)) ||
        this.heldFiles.has(change.file_id) ||
        (this.opts.defer &&
          touchesDeferred(
            this.opts.defer,
            change.path,
            change.prev_path,
            (await this.state.byFileId(change.file_id))?.wirePath
          ))
      )
        retry.push(change)
    }
    await this.page(retry, async () => {
      await this.save()
    })
    // follow() already published the frontier and checkpoints. An empty retry
    // pass changes no owner and needs no second settlement transaction.
    return retry.length > 0
  }

  /**
   * The files back in scope that neither the manifest nor the feed after it named: the server
   * deleted them while they were out of scope here. The manifest is read in path order and
   * the feed from the head its first page reported, so a file moved or restored while the
   * walk ran is in the feed, and only a file that is truly gone is in neither.
   */
  private async recheck(): Promise<void> {
    for (const fileId of this.confirm) {
      checkCancellation(this.opts.signal)
      if (this.seen.has(fileId) || this.wantsCurrentHead(fileId)) continue
      const entry = await this.state.byFileId(fileId)
      if (entry === null) continue
      if (isEngineOwn(entry.wirePath) || this.opts.filter.excluded(entry.wirePath, entry.size)) {
        continue
      }
      const gone = goneFrom(entry, this.reached)
      if (await this.placer.refusal(gone, entry)) {
        this.holds.put({ change: gone, base: entry.versionId, firstSeq: gone.seq })
        continue
      }
      if (this.opts.dirty.has(entry.wirePath) || (await this.placer.edited(entry))) {
        // Scope rechecks are one-shot. Keep the observed remote deletion as a
        // durable obligation until local publication settles the dirty hint.
        this.holds.put({ change: gone, base: entry.versionId, firstSeq: gone.seq })
        this.opts.log?.(
          `pull: ${entry.path} was deleted elsewhere while this device did not sync it; ` +
            'the edit made here goes back'
        )
        continue
      }
      if (this.defers(entry.wirePath)) {
        await this.stageAll([{ change: goneFrom(entry, this.reached), base: entry.versionId }])
        continue
      }
      if (await this.placer.drop(entry, this.opts.peerPublications ? gone : undefined)) {
        this.report.applied++
        this.opts.log?.(
          `pull: ${entry.path} was deleted elsewhere while this device did not sync it`
        )
      } else this.holds.put({ change: gone, base: entry.versionId, firstSeq: gone.seq })
    }
  }

  /** Whether the host stages changes to this path rather than have them written. */
  private defers(wirePath: string): boolean {
    this.assertClaim()
    return this.opts.defer?.(wirePath) ?? false
  }

  private assertClaim = (): void => {
    if (this.opts.stillHeld?.() === false)
      throw new EngineError('lost', 'runtime lost its vault claim')
  }

  /** Hand staged changes to the host, and count them. */
  private async stageAll(staged: Staged[]): Promise<void> {
    if (staged.length === 0) return
    for (const { change } of staged) {
      this.opts.log?.(`pull: staged ${change.op} of ${change.path} at ${change.seq}`)
    }
    const fresh = await this.opts.onDefer?.(staged)
    this.report.deferred += typeof fresh === 'number' ? fresh : staged.length
  }

  /**
   * A device that has never synced walks the live files rather than the whole history,
   * and then follows the feed from the head the first page reported: anything committed
   * while the walk ran comes through the feed and lands on top.
   *
   * Until coverage is complete, reached stays zero. Each inventory checkpoint can
   * persist holds without publishing a cursor that skips the remaining inventory.
   */
  private async bootstrap(): Promise<void> {
    this.report.bootstrapped = true
    this.inventoryComplete = false
    this.reached = 0
    let cursor: string | null = null
    let head: number | null = null
    let ahead: ChangeItem[] | null = null
    const handled = new Set<string>()
    const identity = (item: ManifestItem | ChangeItem) =>
      JSON.stringify([item.file_id, item.version_id])
    let restarts = 0,
      handledAtRestart = 0
    let rewindSince: number | null = null
    /** Whether a page an earlier run read passed over a change, or may have. */
    let passed = false
    this.walking = true
    try {
      const generation = (await this.state.getMeta?.(GENERATION_KEY)) ?? null
      const rewind = JSON.parse((await this.state.getMeta?.('pull-rewind-frontier')) ?? 'null')
      if (rewind?.generation === generation) {
        if (!Number.isSafeInteger(rewind.since) || rewind.since < 0)
          throw new EngineError('protocol', 'invalid manifest rewind frontier')
        rewindSince = rewind.since
      }
      const scope = (await this.state.getMeta?.('marked-scope')) ?? null
      const recheck = [...this.confirm]
      let progress: ManifestProgress | null = JSON.parse(
        (await this.state.getMeta?.(MANIFEST_PROGRESS)) ?? 'null'
      ) as ManifestProgress | null
      if (progress !== null && (progress.generation ?? null) !== generation) {
        await transact(this.state, async (tx) => {
          await tx.setMeta?.(MANIFEST_PROGRESS, null)
          await tx.setMeta?.(MANIFEST_PAGE_DATA, null)
        })
        progress = null
      }
      if (progress !== null) {
        progress.page = JSON.parse(
          (await this.state.getMeta?.(MANIFEST_PAGE_DATA)) ?? 'null'
        ) as ManifestResponse
        if (progress.page === null) throw new Error('missing manifest checkpoint page')
        const payload = progress.page as CachedManifestPage
        progress.heldChanges ??= payload.heldChanges
        progress.seen ??= payload.seen ?? []
        progress.recheck ??= payload.recheck ?? []
        if (progress.firstHeld !== null && !Array.isArray(progress.heldChanges)) progress = null
      }
      const coveredRecheck = new Set(progress?.recheck ?? [])
      const currentPageIds = new Set(progress?.page.items.map((item) => item.file_id) ?? [])
      if (
        progress !== null &&
        recheck.some((id) => !coveredRecheck.has(id) && !currentPageIds.has(id))
      ) {
        // Earlier pages may have named these entries before they joined recheck.
        // Only the current page can prove that a new recheck identity is present;
        // the saved `seen` set cannot prove absence over earlier pages.
        await transact(this.state, async (tx) => {
          await tx.setMeta?.(MANIFEST_PROGRESS, null)
          await tx.setMeta?.(MANIFEST_PAGE_DATA, null)
        })
        progress = null
      }
      if (progress !== null) {
        // Under another scope an earlier page may have left out what is wanted now.
        passed = progress.passed !== false || progress.scope !== scope
        progress.recheck = recheck
        await this.client.rememberManifest?.([
          ...progress.page.items,
          ...(progress.heldChanges ?? [])
            .filter((change) => change.sha !== null)
            .map((change) => ({
              ...change,
              sha: change.sha!,
              size: change.size ?? 0,
              mtime: change.mtime ?? 0,
            })),
        ])
        this.syncHeld()
        for (const id of progress.seen) this.seen.add(id)
        if (progress.coverageComplete) {
          this.bootstrapContext = progress
          // Manifest coverage is complete: guarded deletes may only be noted
          // during inventory, never while following or retrying feed changes.
          this.walking = false
          this.inventoryComplete = true
          // Newer feed events can settle an old hold, but a changed ledger base
          // alone cannot prove that the held remote version was applied.
          this.reached = progress.head
          await this.follow()
          this.followedCheckpoint = true
          if (await this.retryObligations()) await this.save()
          return
        }
      }
      for (;;) {
        checkCancellation(this.opts.signal)
        const page: ManifestResponse & { membershipPaths?: string[] } =
          progress?.page ??
          (await this.client.manifest(cursor, MANIFEST_PAGE, this.opts.signal, this.assertClaim))
        head ??= progress?.head ?? page.head_seq
        this.manifestHead = head
        progress ??= {
          page,
          head,
          generation,
          scope,
          recheck,
          completed: [],
          seen: [],
          firstHeld: this.firstHeld,
          heldChanges: [],
        }
        const checkpoint = progress
        this.bootstrapContext = checkpoint
        const saveProgress = (tx: StateStore) => {
          checkpoint.firstHeld = null
          checkpoint.passed = passed || !!this.report.noted
          return tx.setMeta?.(MANIFEST_PROGRESS, progressHeader(checkpoint))
        }
        await this.commit(async (tx) => {
          if (this.client.publishManifestMembership)
            await this.client.publishManifestMembership(tx, page.items)
          else
            for (const path of page.membershipPaths ?? [])
              await writeDepartureMark(tx, DEPARTURE_MARK, path, false)
          await tx.setMeta?.(MANIFEST_PAGE_DATA, progressPage(checkpoint, page))
          await saveProgress(tx)
        })
        // Retain the snapshot boundary before awaiting the tail. A crash followed
        // by a rewind must not turn later feed changes into initial-inventory notes.
        if (ahead === null) {
          const tail = await this.readFeed(head)
          this.feedCache = { since: head, ...tail }
          ahead = tail.items
        }
        const laterFiles = new Set(ahead.map((change) => change.file_id))
        const completed = new Set(checkpoint.completed)
        const pending = page.items.map(asCreate)
        for (const item of page.items) this.seen.add(item.file_id)
        // Only the manifest's own head is known when the cached tail is empty.
        // A later feed page must not acknowledge an intermediate offline edit.
        this.latestSnapshot = this.feedCache?.complete === true && ahead.length === 0
        await this.page(
          pending.filter(
            (item) =>
              !completed.has(item.file_id) &&
              !laterFiles.has(item.file_id) &&
              !handled.has(identity(item))
          ),
          async (change) => {
            if (this.heldFiles.get(change.file_id) !== change) {
              checkpoint.completed.push(change.file_id)
            }
            await this.commit(async (tx) => {
              await saveProgress(tx)
            })
          }
        )
        for (const item of page.items) handled.add(identity(item))
        checkpoint.heldChanges = []
        checkpoint.seen = [...this.seen].filter((id) => this.confirm.has(id))
        // The feed will be read again from before this walk: whatever is here as the server has
        // it is put on record, or an old event would take its place until a later page.
        const replayed = rewindSince !== null || this.heldHead !== null
        await this.commit(async (tx) => {
          if (replayed) {
            const work = new ScanWork(scanScheduling(this.state))
            for (const item of page.items) {
              const pause = work.step()
              if (pause) await pause
              await recordKnown(tx, item)
            }
          }
          await tx.setMeta?.(MANIFEST_PAGE_DATA, progressPage(checkpoint, page))
          await saveProgress(tx)
        })
        cursor = page.next
        if (cursor !== null) {
          checkCancellation(this.opts.signal)
          let next: ManifestResponse
          try {
            next = await this.client.manifest(
              cursor,
              MANIFEST_PAGE,
              this.opts.signal,
              this.assertClaim
            )
          } catch (error) {
            if (!expiredManifestCursor(error)) throw error
            checkCancellation(this.opts.signal)
            // Retain the earliest feed boundary, including across a crash in
            // this restart. Completed files keep their exact durable ledgers.
            this.heldHead = Math.min(this.heldHead ?? Infinity, head ?? 0)
            if (handled.size === handledAtRestart || restarts >= MAX_MANIFEST_RESTARTS) {
              // Keep the incomplete checkpoint and its holds for the next pull.
              // A bad cursor or endlessly changing inventory cannot monopolize
              // this invocation, even when every attempt sees new identities.
              await this.commit()
              return
            }
            handledAtRestart = handled.size
            restarts++
            await this.commit(async (tx) => {
              await tx.setMeta?.(MANIFEST_PROGRESS, null)
              await tx.setMeta?.(MANIFEST_PAGE_DATA, null)
            })
            cursor = null
            head = null
            progress = null
            ahead = null
            this.bootstrapContext = null
            this.feedCache = null
            this.latestSnapshot = false
            this.seen.clear()
            continue
          }
          progress = {
            page: next,
            generation,
            scope,
            recheck,
            head,
            completed: [],
            seen: checkpoint.seen,
            firstHeld: this.firstHeld,
            heldChanges: [],
            passed: passed || !!this.report.noted,
          }
          await transact(this.state, async (tx) => {
            await tx.setMeta?.(MANIFEST_PAGE_DATA, progressPage(progress!, next))
            await tx.setMeta?.(MANIFEST_PROGRESS, progressHeader(progress!))
          })
        } else break
      }
    } finally {
      this.walking = false
    }
    this.inventoryComplete = true
    // Re-inventorying cannot skip the feed interval where an older hold may
    // have been resolved (notably by a deletion absent from the live manifest).
    this.reached = this.heldHead !== null ? Math.min(head ?? 0, this.heldHead) : (head ?? 0)
    if (rewindSince !== null) this.reached = Math.min(this.reached, rewindSince)
    // A change passed over for a held delete is on file nowhere yet: the feed has to bring it.
    const answered = !passed && !this.report.noted
    const walked = answered && head !== null && this.reached < head ? head : null
    if (walked !== null || this.walked !== null) {
      this.walked = walked
      await transact(this.state, (tx) => recordWalk(tx, walked))
    }
    await this.save()
  }

  /** The feed, page after page, until the last one handed out reaches the head. */
  private async follow(): Promise<void> {
    for (;;) {
      const page =
        this.feedCache?.since === this.reached ? this.feedCache : await this.readFeed(this.reached)
      this.feedCache = null
      this.latestSnapshot = page.complete
      this.coverage = page.firsts
      await this.page(
        await this.unwalked(await this.undecided(page.items)),
        async (change) => {
          this.reached = Math.max(this.reached, change.seq)
          await this.save()
        },
        page.history
      )
      this.coverage.clear()
      this.reached = page.head
      await this.save()
      if (page.complete) return
    }
  }

  /**
   * Without the events older than what already waits for the host about the same file: taken, one
   * would replace it, and the walk that staged the newer one may be all that brings it. A delete
   * a walk inferred is no event of the server's, and bars none.
   */
  private async undecided(changes: ChangeItem[]): Promise<ChangeItem[]> {
    if (this.opts.defer === undefined) return changes
    const work = new ScanWork(scanScheduling(this.state))
    const waiting = new Map<string, number>()
    for (const { file_id, seq, version_id } of await readStaged(this.state)) {
      const pause = work.step()
      if (pause) await pause
      if (!version_id.startsWith(GONE)) waiting.set(file_id, seq)
    }
    if (waiting.size === 0) return changes
    return work.collect(changes, (change) => {
      if (change.seq >= (waiting.get(change.file_id) ?? 0)) return true
      this.seen.add(change.file_id)
      this.report.skipped++
      return false
    })
  }

  /**
   * Without the old events of files that are not here and that a finished walk did not bring:
   * they were deleted since, and would be fetched only to go again on a later page.
   */
  private async unwalked(changes: ChangeItem[]): Promise<ChangeItem[]> {
    const walked = this.walked
    if (walked === null) return changes
    const news: ChangeItem[] = []
    const work = new ScanWork(scanScheduling(this.state))
    for (const change of changes) {
      const pause = work.step()
      if (pause) await pause
      if (
        change.seq > walked ||
        change.op === 'delete' ||
        change.sha === null ||
        this.isNoted(change, null) ||
        (await this.state.byFileId(change.file_id)) !== null
      )
        news.push(change)
      else {
        this.seen.add(change.file_id)
        this.report.skipped++
      }
    }
    return news
  }

  private async readFeed(since: number): Promise<{
    items: ChangeItem[]
    history: ChangeItem[]
    head: number
    firsts: Map<string, number>
    complete: boolean
  }> {
    const firsts = new Map<string, number>()
    checkCancellation(this.opts.signal)
    const page = await this.client.changes(since, CHANGES_PAGE)
    await captureDepartures(this.state, page.departures ?? [], this.fs, page.memberships)
    await this.dispatchDepartures()
    for (const change of page.items)
      firsts.set(change.file_id, Math.min(firsts.get(change.file_id) ?? change.seq, change.seq))
    const complete =
      page.next_since >= page.head_seq || (page.items.length === 0 && page.next_since <= since)
    if (!complete && page.next_since <= since) throw new Error('feed made no progress')
    const ordered = [...page.items].sort((a, b) => a.seq - b.seq)
    return {
      items: newest(ordered),
      history: this.opts.peerPublications ? ordered : [],
      head: page.next_since,
      firsts,
      complete,
    }
  }

  private async dispatchDepartures(): Promise<void> {
    const peers = this.opts.peerPublications
    let revoked = false
    await dispatchDepartures(
      this.state,
      this.client,
      this.opts.signal,
      1000,
      this.opts.retries,
      peers?.withEffectTurn?.bind(peers),
      async (tx, row) => {
        if (
          await this.placer.pending.revokeDeparted(
            tx,
            row.event.file_id,
            row.event.cursor,
            row.generation
          )
        ) {
          revoked = true
          await this.opts.retries?.succeeded(
            row.event.path,
            'recovery',
            tx,
            `pull-write:${row.event.file_id}`
          )
        }
      }
    )
    if (revoked) {
      await this.placer.pending.recoverCleanup(false)
      await this.placer.pending.flushCleanup()
    }
  }

  /** A feed can route a permutation through an unoccupied temporary name.
   * Keep that departure when coalescing would deadlock ordinary guarded moves.
   * Peer adoption runs first, so an already published permutation never replays
   * its temporary names. These writes use the normal durable pull intents. */
  private async releaseMoveCycles(
    changes: ChangeItem[],
    history: ChangeItem[],
    peers: PeerBaselines
  ): Promise<void> {
    if (history.length === 0) return
    const finals = new Map(
      changes.filter((change) => change.op !== 'delete').map((change) => [change.file_id, change])
    )
    const departures = history.filter(
      (move) => move.op === 'move' && move.seq < (finals.get(move.file_id)?.seq ?? 0)
    )
    if (departures.length === 0) return
    const next = new Map<string, string>()
    for (const [id, change] of finals) {
      if (peers.blocks(change) || !this.acceptable(change) || this.passedOver(change)) continue
      const base = await this.state.byFileId(id)
      if (
        base === null ||
        this.isDirty(change, base) ||
        this.isNoted(change, base) ||
        touchesDeferred(this.opts.defer, change.path, change.prev_path, base.wirePath) ||
        (await this.changeRefusal(change))
      )
        continue
      const owner = await pathOccupant(this.fs, this.state, change.path, id)
      if (owner && owner.fileId !== id && finals.has(owner.fileId)) next.set(id, owner.fileId)
    }
    const visited = new Set<string>()
    const cyclic = new Set<string>()
    for (const id of next.keys()) {
      const chain = new Set<string>()
      let member: string | undefined = id
      while (member !== undefined && !visited.has(member)) {
        chain.add(member)
        visited.add(member)
        member = next.get(member)
      }
      if (member === undefined || !chain.has(member)) continue
      const start = member
      do {
        cyclic.add(member)
        member = next.get(member)!
      } while (member !== start)
    }
    const planned = new Set(departures.filter((move) => cyclic.has(move.file_id)))
    if (planned.size === 0) return
    // A temporary name can itself have been vacated earlier on this page.
    // Select that departure even if it is the other file's final event.
    for (const move of planned) {
      if (move.op !== 'move') continue
      const owner = await pathOccupant(this.fs, this.state, move.path, move.file_id)
      if (!owner) continue
      const vacancy = history.find(
        (event) =>
          event.seq < move.seq &&
          event.file_id === owner.fileId &&
          ((event.op === 'move' && event.prev_path === owner.wirePath) ||
            (event.op === 'delete' && event.path === owner.wirePath))
      )
      if (vacancy) planned.add(vacancy)
    }
    for (const move of [...planned].sort((a, b) => a.seq - b.seq)) {
      if (peers.blocks(move) || !this.acceptable(move)) continue
      const base = await this.state.byFileId(move.file_id)
      if (
        base === null ||
        base.wirePath !== (move.op === 'delete' ? move.path : move.prev_path) ||
        this.passedOver(move) ||
        this.isDirty(move, base) ||
        this.isNoted(move, base) ||
        touchesDeferred(this.opts.defer, move.path, move.prev_path, base.wirePath) ||
        (await this.changeRefusal(move)) ||
        (move.op === 'move' &&
          ((await pathOccupant(this.fs, this.state, move.path, move.file_id)) !== null ||
            (await this.fs.stat(move.path)) !== null))
      )
        continue
      try {
        await this.pageItems([move], peers, undefined, move.op === 'move' && base.sha === move.sha)
      } finally {
        // Only the final obligations advance the feed frontier.
        this.lastCompleted = null
      }
    }
  }

  /**
   * One page: the last change to each file, its paths checked; then the blobs those will
   * want, fetched a few at a time; and then every change in seq order. Fetching first is
   * what keeps the downloads parallel and the writes ordered. The page is taken in runs whose
   * bytes fit `prefetchBytes`, each fetched, written and let go before the next, so what is
   * held at once is bounded by bytes and not by the page's thousand files.
   */
  private async page(
    changes: ChangeItem[],
    completed?: (change: ChangeItem) => Promise<void>,
    history: ChangeItem[] = []
  ): Promise<void> {
    this.lastCompleted = null
    if (!this.currentHeadPlacement && this.recoveryOwners.size) {
      for (const change of changes) {
        if (!this.wantsCurrentHead(change.file_id) || changeProblem(change) !== null) continue
        this.seen.add(change.file_id)
        this.hold(change)
      }
      changes = changes.filter((change) => !this.wantsCurrentHead(change.file_id))
      history = history.filter((change) => !this.wantsCurrentHead(change.file_id))
    }
    const readyForPage = (change: ChangeItem) =>
      !this.isNoted(change, null) &&
      (!this.opts.retries ||
        (this.opts.retries.ready(change.path, 'pull') &&
          !this.opts.retries.copying(change.file_id)))
    const adoption: PageAdoption = {
      adopted: new Set(),
      unreadable: new Map(),
      assertClaim: this.assertClaim,
      ready: readyForPage,
      localChanges: async () =>
        chain(this.manifestWrites, (await this.opts.localChanges?.()) ?? []),
    }
    if (
      this.walking &&
      this.latestSnapshot &&
      !this.stagedReplay &&
      this.recoveryOwners.size === 0 &&
      this.heldFiles.size === 0 &&
      this.refused.files.size === 0 &&
      changes.length > 1 &&
      changes.every(
        (change) =>
          changeProblem(change) === null && !this.passedOver(change) && readyForPage(change)
      ) &&
      !(await hasStoredDirectoryRefusals(this.state)) &&
      (await this.placer.adoptPage(changes, adoption)) &&
      adoption.adopted.size === changes.length
    ) {
      for (const change of changes) {
        this.seen.add(change.file_id)
        this.resolve(change)
      }
      this.report.applied += changes.length
      this.lastCompleted = changes.at(-1)!
      this.localReuseIndex = undefined
      return
    }
    if (adoption.adopted.size > 0) this.localReuseIndex = undefined
    const peers = this.opts.peerPublications
      ? new PeerBaselines(
          this.opts.peerPublications,
          this.fs,
          this.state,
          this.opts.filter,
          this.opts.signal
        )
      : undefined
    if (peers) {
      const keys = []
      for (const change of lastPerFile(changes)) {
        checkCancellation(this.opts.signal)
        if (changeProblem(change) !== null) continue
        keys.push({ fileId: change.file_id }, { path: change.path })
        if (change.prev_path) keys.push({ path: change.prev_path })
      }
      await peers.reconcilePage(
        keys,
        this.walking &&
          this.latestSnapshot &&
          !this.stagedReplay &&
          !this.currentHeadPlacement &&
          !this.recoveryOwners.size
      )
      if (peers.changed) this.localReuseIndex = undefined
      await this.releaseMoveCycles(changes, history, peers)
    }
    const bases: StateEntry[] = []
    const work = new ScanWork(scanScheduling(this.state))
    for (const change of changes) {
      const pause = work.step()
      if (pause) await pause
      if (peers?.blocks(change)) continue
      if (change.op !== 'delete' && change.sha !== null) continue
      const base = await this.state.byFileId(change.file_id)
      if (base) bases.push(base)
    }
    const cohort =
      bases.length && !this.opts.peerPublications?.withEffectTurn
        ? await prepareCaptureCohort(this.fs, this.state, bases, {
            signal: this.opts.signal,
            peerPublications: this.opts.peerPublications,
          })
        : undefined
    bindRemovalCohort(this.placer, cohort)
    try {
      await this.pageItems(changes, peers, completed, false, adoption)
    } catch (error) {
      // Cancellation acknowledges the just-finished file, not the remaining page.
      // A crashed/revoked process has no signal permission to publish here.
      if (this.opts.signal?.aborted && this.lastCompleted !== null)
        await completed?.(this.lastCompleted)
      throw error
    } finally {
      bindRemovalCohort(this.placer, undefined)
      await cohort?.close()
    }
  }

  private async pageItems(
    changes: ChangeItem[],
    peers: PeerBaselines | undefined,
    completed?: (change: ChangeItem) => Promise<void>,
    moveOnly = false,
    adoption?: PageAdoption
  ): Promise<void> {
    checkCancellation(this.opts.signal)
    if (changes.length === 0) return
    for (const change of changes) this.seen.add(change.file_id)
    const latest = lastPerFile(changes)
    this.report.skipped += changes.length - latest.length
    const wanted = latest.filter((change) => this.acceptable(change)).sort((a, b) => a.seq - b.seq)
    if (wanted.length === 0) return
    // Every completion path shares this barrier, including staging and refusal.
    // Out-of-order preparation may persist work, but cannot publish past earlier work.
    const pending = new Set(wanted.map((change) => change.file_id))
    const ordered = [...wanted].sort(
      (a, b) => (this.coverage.get(a.file_id) ?? a.seq) - (this.coverage.get(b.file_id) ?? b.seq)
    )
    let next = 0
    const firstSequence = () =>
      ordered[next] === undefined
        ? null
        : (this.coverage.get(ordered[next]!.file_id) ?? ordered[next]!.seq)
    this.pendingSeq = firstSequence()
    const finish = async (change: ChangeItem) => {
      pending.delete(change.file_id)
      while (next < ordered.length && !pending.has(ordered[next]!.file_id)) next++
      this.pendingSeq = firstSequence()
      this.lastCompleted = change
      // Clean writes already have a durable ledger entry. A crash may replay
      // this cached page, but skips those versions without another download.
      // Holds/refusals are not inferable from the ledger: acknowledge them now.
      if (this.holds.dirty || this.refused.dirty) await completed?.(change)
    }
    // Staged before anything is fetched: a staged change wants no bytes yet.
    const taking: ChangeItem[] = []
    const staged: Staged[] = []
    const destinations = new Map(wanted.filter((c) => c.op !== 'delete').map((c) => [c.path, c]))
    for (const change of wanted) {
      checkCancellation(this.opts.signal)
      if (adoption?.adopted.has(change.file_id)) {
        this.report.applied++
        this.resolve(change)
        await finish(change)
        continue
      }
      const unreadable = adoption?.unreadable.get(change.file_id)
      if (unreadable && (await this.retryFailure(change, unreadable))) {
        await finish(change)
        continue
      }
      if (
        this.opts.retries &&
        (!this.opts.retries.ready(change.path, 'pull') || this.opts.retries.copying(change.file_id))
      ) {
        this.hold(change)
        await finish(change)
        continue
      }
      if (this.passedOver(change)) {
        const base = await this.state.byFileId(change.file_id)
        // No public path is affected when both ends are outside the selection.
        // A peer restriction still fences placement, but cannot require it here.
        if (!base || this.opts.filter.excluded(base.path, base.size)) {
          try {
            if (await this.passOver(change, base)) this.hold(change)
            else {
              await this.releaseExcludedMove(change)
              this.resolve(change)
            }
          } catch (error) {
            if (!(await this.retryFailure(change, error))) throw error
          }
          await finish(change)
          continue
        }
      }
      if (
        change.op === 'delete' &&
        ((await this.publishRecoveredDeletion(change)) ||
          (peers?.blocks(change) &&
            (await this.settleDeletionUnderReplacement(change, destinations.get(change.path)))))
      ) {
        this.resolve(change)
        await finish(change)
        continue
      }
      if (peers?.blocks(change)) {
        this.hold(change)
        await finish(change)
        continue
      }
      // Retain the identity as an obligation until the later occupant is actually
      // installed. Do not install an obsolete occupant (or adopt its local edit).
      const occupant = destinations.get(change.path)
      if (change.op !== 'delete' && occupant && occupant.seq > change.seq) {
        this.hold(change)
        await finish(change)
        continue
      }
      // A directory hold forbids placement, not recording incoming metadata for
      // review. Approval still takes the ordinary refusal path below.
      try {
        const stage =
          change.op !== 'delete' && hostPathRefusal(this.fs, change.path)
            ? null
            : await this.staging(change)
        if (stage !== null) {
          staged.push(stage)
          continue
        }
      } catch (error) {
        if (!(await this.retryFailure(change, error))) throw error
        await finish(change)
        continue
      }
      const refusal = await this.changeRefusal(change)
      if (refusal) {
        ;(this.report.rejected ??= []).push({
          change,
          code: refusal.code,
          message: refusal.message,
        })
        this.report.skipped++
        if (this.state.getMeta && this.state.setMeta) {
          this.refused.put({
            change,
            reason: refusal.message,
            base: (await this.state.byFileId(change.file_id))?.versionId ?? null,
            firstSeq: this.coverage.get(change.file_id) ?? change.seq,
          })
          if (this.stagedReplay) this.hold(change)
          else this.holds.resolve(change)
        } else {
          // Legacy stores cannot retain an inbox: leave the feed cursor before it.
          this.hold(change)
        }
        await finish(change)
        continue
      }
      taking.push(change)
    }
    await this.stageAll(staged)
    for (const { change } of staged) {
      this.resolve(change)
      await finish(change)
    }
    if (taking.length === 0) {
      this.firstHeld = this.holds.earliest()
      return
    }
    const local = (this.localReuseIndex ??= await shaIndex(this.state))
    const budget = this.opts.prefetchBytes ?? DEFAULT_PREFETCH_BYTES
    // Streaming stages retain chunks under the shared transfer budget, not a
    // whole prefetched body. A zero prefetch budget must not serialize stages.
    const retainedBytes = (change: ChangeItem) =>
      this.fs.beginAtomicWrite &&
      this.fs.reopenStage &&
      this.client.openVersion &&
      (!this.fs.conditionalFile || (change.size ?? 0) > Math.min(MAX_CHUNK_BYTES, budget))
        ? 0
        : downloads(change)
    for (const run of runsWithin(taking, retainedBytes, budget)) {
      checkCancellation(this.opts.signal)
      const fetched = moveOnly ? new Map<string, Uint8Array>() : await this.prefetch(run, local)
      const footprints =
        (this.opts.placementConcurrency ?? 1) === 1
          ? new Map(run.map((change) => [change, { paths: [], identities: [], exclusive: true }]))
          : await placementFootprints(run, this.state, this.fs, this.opts.signal)
      for (const wave of placementWaves(
        run,
        placementLimit(this.opts.placementConcurrency),
        footprints
      )) {
        await placeWave(wave, this.opts.signal, async (change, settle, signal) => {
          // Default serial pulls historically drain the one issued successful
          // file into the ledger on pause. Preserve that checkpoint guarantee;
          // concurrent cancellations retain intents instead. Neither emits a
          // post-cancellation applied callback.
          const serial = (this.opts.placementConcurrency ?? 1) === 1
          const report: PullReport = {
            applied: 0,
            skipped: 0,
            held: [],
            deferred: 0,
            cursor: this.report.cursor,
            bootstrapped: this.report.bootstrapped,
          }
          const attempt: TakeAttempt = {
            report,
            held: false,
            moveOnly,
            settle,
            placer: new PullPlacer(
              this.client,
              this.fs,
              this.state,
              {
                ...this.opts,
                cleanupOwner: 'pull',
                signal,
                plannedPeerScreen:
                  this.walking &&
                  this.latestSnapshot &&
                  !this.stagedReplay &&
                  !this.currentHeadPlacement &&
                  !this.recoveryOwners.size &&
                  !this.heldFiles.size &&
                  !this.refused.files.size &&
                  !peers?.changed &&
                  peers?.screenedPlainCreate(change) === true,
                validatePreparedHead: this.validatePreparedHead,
                validatePreparedAuthority: this.validatePreparedAuthority,
                passiveAliases:
                  this.currentHeadPlacement || this.stagedReplay
                    ? this.passiveOwners.get(change.file_id)?.paths
                    : undefined,
              },
              this.hash,
              true,
              () => settle(serial),
              this.placer,
              serial
            ),
          }
          const observedBase = (await this.state.byFileId(change.file_id))?.versionId ?? null
          const held = this.holds.records.get(change.file_id)
          const base = held?.change.version_id === change.version_id ? held.base : observedBase
          let succeeded = false
          if (this.opts.retries && !this.opts.retries.ready(change.path, 'pull'))
            attempt.held = true
          else {
            try {
              await this.take(change, fetched, local, attempt)
              succeeded = true
            } catch (error) {
              if (!this.opts.retries || !isFileFailure(error)) throw error
              await settle()
              await this.opts.retries.failed(change.path, 'pull', error)
              attempt.held = true
            }
          }
          await settle(serial && report.applied > 0)
          if (succeeded) await this.opts.retries?.succeeded(change.path, 'pull')
          if (!(serial && report.applied > 0)) checkCancellation(signal)
          if (this.walking && report.applied > 0 && change.op !== 'create') {
            this.manifestWrites.add(change.path)
            if (change.prev_path) this.manifestWrites.add(change.prev_path)
          }
          this.report.applied += report.applied
          this.report.skipped += report.skipped
          if (attempt.held) {
            this.hold(change)
            this.holds.setBase(change.file_id, base)
          } else this.resolve(change)
          await finish(change)
        })
      }
    }
    this.firstHeld = this.holds.earliest()
  }

  private async retryFailure(change: ChangeItem, error: unknown): Promise<boolean> {
    checkCancellation(this.opts.signal)
    if (!this.opts.retries || !isFileFailure(error)) return false
    await this.opts.retries.failed(change.path, 'pull', error)
    this.hold(change)
    return true
  }

  /**
   * The change as the host stages it, or null when it is taken as usual: the host stages
   * nothing there, this device does not sync it, already has it, or already holds its bytes
   * where they belong — then taking it writes nothing, and only files what is already here.
   * An event older than what is here is not staged either: it would be filed against a version
   * that came after it, and no later event would clear it. Taking it passes over it.
   */
  private async staging(change: ChangeItem): Promise<Staged | null> {
    if (this.opts.defer === undefined) return null
    const entry = await this.state.byFileId(change.file_id)
    if (await olderPull(this.state, change, entry)) return null
    if (this.passedOver(change)) {
      return deferredSource(this.opts.defer, change, entry) ? stageFrom(change, entry) : null
    }
    const touches = touchesDeferred(this.opts.defer, change.path, change.prev_path, entry?.wirePath)
    if (!touches) return null
    if (entry?.versionId === change.version_id) return null
    if (await this.inPlace(change, entry)) return null
    return stageFrom(change, entry)
  }

  /** Whether the disk already holds this change's bytes at its path, with nothing to move. */
  private async inPlace(change: ChangeItem, entry: StateEntry | null): Promise<boolean> {
    if (change.op === 'delete' || change.sha === null) return false
    if (entry !== null) {
      if (entry.wirePath !== change.path || entry.sha !== change.sha) return false
      if (this.opts.dirty.has(entry.wirePath)) return false
      return !(await this.placer.edited(entry)) && (await this.fs.stat(entry.path)) !== null
    }
    if ((await this.state.get(change.path)) !== null) return false
    if (this.opts.dirty.has(change.path)) return false
    const there = await this.fs.stat(change.path)
    if (there === null) return false
    try {
      const found = await proveAgain(() => freshFingerprintFile(this.fs, change.path, this.hash))
      return found.sha === change.sha
    } catch (error) {
      // Still being saved, it is not known to hold these bytes: the change is staged.
      if (!changedUnderRead(error)) throw error
      return false
    }
  }

  /**
   * Whether the change names paths this device will touch a disk with. One that does not
   * is a server not keeping to the protocol, or someone speaking for it; it is passed over
   * and said so, and the cursor moves past it like any other change this device wants no
   * part of. Holding it would only have the next pull refuse it again.
   */
  private acceptable(change: ChangeItem): boolean {
    const problem = changeProblem(change)
    if (problem === null) return true
    this.report.skipped++
    this.opts.log?.(`pull: skipped ${change.op} at ${change.seq}: ${problem}`)
    return false
  }

  /**
   * Where the cursor stands after a page: at what was read, or just before the earliest
   * change this run held, so the next run fetches that change again.
   * The shared commit owns the transaction, unresolved patches and cursor publication.
   */
  private async commit(publish?: (tx: StateStore) => Promise<void>): Promise<void> {
    this.report.cursor = await commitAppliedSettlement(
      this.state,
      () => {
        this.firstHeld = this.holds.earliest()
        const first = Math.min(this.firstHeld ?? Infinity, this.pendingSeq ?? Infinity)
        return { reached: this.reached, firstUnresolved: first === Infinity ? null : first }
      },
      async (tx) => {
        await this.holds.persist(
          this.walking
            ? Math.min(this.manifestHead ?? this.reached, this.heldHead ?? Infinity)
            : this.coveredHead,
          this.inventoryComplete,
          tx
        )
        await this.refused.persist(this.coveredHead, this.inventoryComplete, tx)
        await publish?.(tx)
      }
    )
  }

  /** A checkpoint is another resume position: it cannot skip unrepresented work
   * any more than the public cursor can. Durable holds may lie below this head. */
  private get coveredHead(): number {
    return Math.min(this.reached, this.pendingSeq === null ? this.reached : this.pendingSeq - 1)
  }

  private async save(): Promise<void> {
    await this.commit(async (tx) => {
      if (!this.report.bootstrapped || this.walking) return
      if (this.heldFiles.size && this.bootstrapContext !== null) {
        const progress = this.bootstrapContext
        Object.assign(progress, {
          head: this.coveredHead,
          firstHeld: null,
          completed: [],
          heldChanges: [],
          coverageComplete: true,
        })
        progress.seen = progress.recheck.filter((id) => this.seen.has(id))
        await tx.setMeta?.(MANIFEST_PROGRESS, progressHeader(progress))
        await tx.setMeta?.(
          MANIFEST_PAGE_DATA,
          progressPage(progress, { items: [], next: null, head_seq: this.coveredHead })
        )
      } else {
        await tx.setMeta?.(MANIFEST_PROGRESS, null)
        await tx.setMeta?.(MANIFEST_PAGE_DATA, null)
      }
    })
  }

  private resolve(change: ChangeItem): void {
    this.holds.resolve(change)
    this.refused.resolve(change)
    this.holds.resolvePath(change)
    this.refused.resolvePath(change)
  }

  /* ── One change ──────────────────────────────────────────────────────── */

  private async rebasePeerUpdate(change: ChangeItem, entry: StateEntry | null) {
    const peers = this.opts.peerPublications
    const first = this.coverage.get(change.file_id)
    if (
      !entry ||
      entry.versionId === change.version_id ||
      !peers?.withEffectTurn ||
      !peers.lookupInstallationHistory ||
      !(
        (change.op === 'modify' && entry.wirePath === change.path) ||
        (change.op === 'move' && entry.wirePath === change.prev_path)
      ) ||
      this.opts.filter.excluded(entry.wirePath, entry.size) ||
      touchesDeferred(this.opts.defer, entry.wirePath)
    )
      return entry
    return peers.withEffectTurn(async () => {
      const history = await peers.lookupInstallationHistory!(entry.fileId)
      // The exact published update is also a baseline when the file has
      // since been edited back to the bytes of this ledger's older version.
      const exactUpdate =
        change.op === 'modify' &&
        history?.seq === change.seq &&
        history.entry.versionId === change.version_id &&
        history.entry.wirePath === change.path &&
        history.entry.sha === change.sha &&
        history.entry.size === change.size
      if (
        !history ||
        (!exactUpdate &&
          (first === undefined || history.seq < first || history.seq >= change.seq)) ||
        history.entry.fileId !== entry.fileId ||
        history.entry.path !== entry.path ||
        history.entry.versionId === entry.versionId ||
        (history.entry.sha === entry.sha && history.entry.size === entry.size) ||
        history.generation !== (await generationOf(this.state)) ||
        (await olderPull(this.state, { file_id: entry.fileId, seq: history.seq }, entry))
      )
        return entry
      if ((await this.fs.stat(entry.path)) === null) return entry
      const observed = await freshFingerprintFile(this.fs, entry.path, this.hash, this.opts.signal)
      if (observed.sha !== entry.sha || observed.size !== entry.size) return entry
      return transact(this.state, async (tx) => {
        if (
          (await tx.getJournal()) ||
          (await tx.getMeta?.(`pull-write:${entry.fileId}`)) != null ||
          (await reconciliationById(tx, entry.fileId)) !== null ||
          !replayAuthority(entry.fileId, entry, await tx.byFileId(entry.fileId), null) ||
          (peers.lookupReconciliation &&
            (await peers.lookupReconciliation({ fileId: entry.fileId })).status !== 'none')
        )
          return entry
        const base = { ...history.entry, ctime: undefined }
        await tx.put(base)
        await recordKnown(
          tx,
          { file_id: base.fileId, version_id: base.versionId, seq: history.seq },
          history.generation
        )
        return base
      })
    }, this.opts.signal)
  }

  private async take(
    change: ChangeItem,
    fetched: Map<string, Uint8Array>,
    local: Map<string, StateEntry>,
    attempt: TakeAttempt
  ): Promise<void> {
    const entry = await this.rebasePeerUpdate(change, await this.state.byFileId(change.file_id))
    if (entry && this.opts.retries?.hasPullRecovery(entry.wirePath)) {
      attempt.held = true
      return
    }
    if (await olderPull(this.state, change, entry)) {
      attempt.report.skipped++
      return
    }
    if (
      this.opts.peerPublications &&
      !(await peerPullAllowed(this.opts.peerPublications, this.state, change, entry))
    ) {
      attempt.held = true
      return
    }
    if (!(await attempt.placer.pending.superseded(change, !!this.opts.peerPublications))) {
      attempt.held = true
      return
    }
    if (this.stagedReplay && change.op !== 'delete') {
      let target: string
      try {
        target = await attempt.placer.targetOf(change, entry)
      } catch (error) {
        if (!(error instanceof AbeleError && error.code === 'path_taken')) throw error
        attempt.held = true
        return
      }
      if (
        !replayAuthority(
          change.file_id,
          entry,
          entry,
          await pathOccupant(this.fs, this.state, target, change.file_id)
        )
      ) {
        attempt.held = true
        return
      }
    }
    if (this.passedOver(change)) {
      await attempt.settle()
      attempt.held = await this.passOver(change, entry)
      return
    }
    const placeAgain =
      this.currentHeadPlacement && entry !== null && (await this.fs.stat(entry.path)) === null
    // Already here: a change re-read on the way back to the head, or one this device made.
    if (
      change.op !== 'delete' &&
      change.sha !== null &&
      entry?.versionId === change.version_id &&
      !placeAgain &&
      !(this.opts.recheck?.has(entry.fileId) && (await this.fs.stat(entry.path)) === null)
    ) {
      await attempt.placer.settled(change)
      attempt.report.skipped++
      return
    }
    // A recorded installation can settle even on an intermediate page. Check
    // its provenance before treating equal untracked bytes as an offline edit.
    if (await attempt.placer.adopt(change, entry)) {
      attempt.report.applied++
      return
    }
    const adoption =
      !attempt.moveOnly &&
      (await adoptExistingWithFallback(
        attempt.placer,
        this.state,
        change,
        entry,
        this.latestSnapshot ||
          (entry === null && this.currentHeadPlacement && this.wantsCurrentHead(change.file_id)),
        placeAgain && this.recoveryOwners.has(change.file_id),
        this.latestSnapshot && !this.currentHeadPlacement && !this.stagedReplay,
        this.opts.signal
      ))
    if (adoption === 'held') {
      // An untracked equal file may be an offline edit. Only the actual head can
      // acknowledge it; an intermediate page cannot establish its clean base.
      attempt.held = true
      return
    }
    if (adoption) {
      attempt.report.applied++
      return
    }
    if (touchesDeferred(this.opts.defer, change.path, change.prev_path, entry?.wirePath)) {
      // The equality probe above permits metadata adoption only, never a later disk write.
      await attempt.settle()
      await this.stageAll([stageFrom(change, entry)])
      return
    }
    if (
      entry === null &&
      change.op === 'delete' &&
      this.isDirty(change, entry) &&
      (await attempt.placer.dropCoveredUntracked(change))
    ) {
      attempt.report.applied++
      return
    }
    const coveredMove =
      entry === null &&
      change.op === 'move' &&
      change.prev_path !== null &&
      this.isDirty(change, entry) &&
      (await attempt.placer.dropCoveredUntracked(change, change.prev_path))
    // A tracked source edit is preserved by PullPlacer.place() while the remote
    // identity moves. Dirty target bytes still hold the change.
    const splitTrackedMove =
      entry !== null &&
      change.op === 'move' &&
      change.prev_path === entry.wirePath &&
      this.opts.dirty.has(entry.wirePath) &&
      !this.opts.dirty.has(change.path) &&
      (await this.fs.stat(entry.path)) !== null
    // The scan's missing-name hint predates recovery. Once the affected
    // names are accounted for, the verified head may settle the restriction.
    if (
      this.isDirty(change, entry) &&
      !coveredMove &&
      !splitTrackedMove &&
      !(
        this.currentHeadPlacement &&
        this.wantsCurrentHead(change.file_id) &&
        (change.op === 'delete' || (placeAgain && !this.isNoted(change, entry))) &&
        entry !== null &&
        (await this.fs.stat(entry.path)) === null &&
        (entry.path === change.path || (await this.fs.stat(change.path)) === null)
      )
    ) {
      await attempt.settle()
      if (await this.goneBoth(change, entry)) return
      if (this.walking && !this.heldFiles.has(change.file_id) && this.isNoted(change, entry))
        this.note(change)
      else attempt.held = true
      return
    }

    if (
      this.opts.protectMissing &&
      entry !== null &&
      change.sha !== null &&
      change.op !== 'delete' &&
      !placeAgain &&
      !this.opts.recheck?.has(entry.fileId) &&
      !this.opts.filter.excluded(entry.wirePath, entry.size) &&
      (await this.fs.stat(entry.path)) === null &&
      (await attempt.placer.pending.matching(change, entry)) === null
    ) {
      attempt.held = true
      return
    }
    if (change.op === 'delete' || change.sha === null) {
      await attempt.settle()
      // A delete of a file this device never had is nothing to do, not something done.
      if (entry === null) attempt.report.skipped++
      else if (await attempt.placer.edited(entry)) attempt.held = true
      else if (
        await attempt.placer.drop(
          entry,
          change,
          (this.coverage.get(change.file_id) ?? change.seq) < change.seq
        )
      )
        attempt.report.applied++
      else attempt.held = true
      return
    }
    if (attempt.placer.lying.has(change.sha)) {
      attempt.held = true
      return
    }
    const placed = await attempt.placer.place(
      change,
      change.sha,
      entry,
      fetched,
      local,
      attempt.moveOnly
    )
    if (placed === 'aside') attempt.report.skipped++
    else if (placed) {
      attempt.report.applied++
      // A later change in this page may need the bytes just installed here.
      // The page's SHA index predates placement, so give it the durable entry.
      const installed = await this.state.byFileId(change.file_id)
      if (installed?.sha === change.sha) local.set(change.sha, installed)
    } else attempt.held = true
  }

  /** Settle only a ledger entry when the feed and peer agree that a later
   * identity already owns its public path. No filesystem removal is needed. */
  private async settleDeletionUnderReplacement(change: ChangeItem, replacement?: ChangeItem) {
    const peers = this.opts.peerPublications
    if (
      !peers?.withEffectTurn ||
      !replacement ||
      replacement.seq <= change.seq ||
      replacement.file_id === change.file_id ||
      this.defers(change.path)
    )
      return false
    return peers.withEffectTurn(
      () =>
        transact(this.state, async (tx) => {
          const base = await tx.byFileId(change.file_id)
          if (
            !base ||
            base.path !== change.path ||
            base.wirePath !== change.path ||
            (await tx.getJournal()) ||
            (await tx.getMeta?.(`pull-write:${change.file_id}`)) != null ||
            (await reconciliationById(tx, change.file_id)) ||
            (await olderPull(tx, change, base)) ||
            (await readStaged(tx)).some(({ file_id }) => file_id === change.file_id)
          )
            return false
          for (const key of [{ fileId: base.fileId }, { path: base.path }]) {
            const restriction = await peers.lookupReconciliation?.(key)
            if (restriction && restriction.status !== 'none') return false
          }
          const proof = await peers.lookup({ path: base.path })
          const generation = await generationOf(tx)
          if (
            proof.status !== 'published' ||
            proof.generation !== generation ||
            proof.seq !== replacement.seq ||
            proof.entry.fileId !== replacement.file_id ||
            proof.entry.versionId !== replacement.version_id ||
            proof.entry.sha !== replacement.sha ||
            proof.entry.size !== replacement.size ||
            proof.entry.wirePath !== replacement.path ||
            proof.observed?.path !== base.path
          )
            return false
          this.assertClaim()
          await tx.delete(base.path)
          await recordPull(tx, change, true, generation)
          await publishPeerSettlement(peers, tx, base, change, { status: 'removed' })
          return true
        }),
      this.opts.signal
    )
  }

  /** A capture recovered against the manifest may retire its ledger entry
   * before the feed supplies a sequenced tombstone peers can adopt. */
  private async publishRecoveredDeletion(change: ChangeItem): Promise<boolean> {
    const peers = this.opts.peerPublications
    if (!peers?.record || !peers.withEffectTurn) return false
    const eligible = async (tx: StateStore) =>
      (await tx.byFileId(change.file_id)) === null &&
      (await tx.getMeta?.(pullHistoryKey(change.file_id))) != null &&
      (await tx.getMeta?.(`pull-write:${change.file_id}`)) == null &&
      !(await reconciliationById(tx, change.file_id)) &&
      !(await olderPull(tx, change, null))
    if (!(await eligible(this.state))) return false
    return peers.withEffectTurn(
      () =>
        transact(this.state, async (tx) => {
          if (!(await eligible(tx))) return false
          this.assertClaim()
          const generation = await generationOf(tx)
          await peers.record!(tx, {
            status: 'removed',
            fileId: change.file_id,
            path: change.path,
            wirePath: change.path,
            versionId: change.version_id,
            seq: change.seq,
            generation,
          })
          await recordPull(tx, change, true, generation)
          return true
        }),
      this.opts.signal
    )
  }

  private async releaseExcludedMove(change: ChangeItem): Promise<void> {
    const peers = this.opts.peerPublications
    if (!peers?.withEffectTurn || !peers.reconciliationOwner) return
    const observed = await reconciliationById(this.state, change.file_id)
    if (!observed || observed.connection !== peers.reconciliationOwner || observed.artifacts.length)
      return
    await peers.withEffectTurn(
      () =>
        transact(this.state, async (tx) => {
          const record = await reconciliationById(tx, change.file_id)
          if (
            !record ||
            record.revision !== observed.revision ||
            record.artifacts.length ||
            (await currentHeadOwners(tx)).has(change.file_id) ||
            (await generationOf(tx)) !== record.generation
          )
            return
          for (const path of record.paths) {
            const stat = await this.fs.stat(path)
            if (this.defers(path) || !this.opts.filter.excluded(path, stat?.size ?? 0)) return
          }
          if (record.incoming)
            await this.placer.pending.publishCleanup(
              tx,
              { ...change, version_id: record.incoming.versionId },
              false,
              'retain'
            )
          await this.placer.pending.retireCompatibilityHandoff(tx, record.fileId)
          if ((await tx.getMeta?.(`pull-write:${record.fileId}`)) == null)
            await releaseReconciliation(tx, record.fileId, record.revision)
        }),
      this.opts.signal
    )
  }

  /**
   * A change this device does not sync. Usually there is nothing to do — but a file the
   * server moved out of the synced set takes the file with it, even when a later edit on the
   * same page hides the move: to this device it has gone,
   * and its entry goes with it, or the next scan would push it straight back at its old path.
   */
  private async passOver(change: ChangeItem, entry: StateEntry | null): Promise<boolean> {
    if (deferredSource(this.opts.defer, change, entry)) {
      await this.stageAll([stageFrom(change, entry)])
      return false
    }
    // Exclusion ends both ordinary held pulls and exact deferred decisions.
    // Publish that revocation before cleanup; staging.tidy may never run after a crash.
    // Keep only a still-deferred source's decision.
    if ((await this.placer.pending.retireDecision(change)).held.length) return true
    // A move the entry already stands at is this device's own coming back — a copy kept here
    // under a head over the cap, moved here — not a file leaving the synced set.
    if (
      entry === null ||
      entry.wirePath === change.path ||
      this.opts.filter.excluded(entry.path, entry.size)
    ) {
      this.report.skipped++
      return false
    }
    // Not over a local edit, though: that is the engine's to push and settle first.
    if (this.isDirty(change, entry) || (await this.placer.edited(entry))) {
      return true
    }
    if (await this.placer.drop(entry, change)) this.report.applied++
    else return true
    return false
  }

  /** A change for a file this device does not sync, or for the engine's own state. */
  private passedOver(change: ChangeItem): boolean {
    // The filter owns the engine's own paths too; the guard is here so no filter can lose them.
    return isEngineOwn(change.path) || this.opts.filter.excluded(change.path, change.size ?? 0)
  }

  /**
   * Whether applying the change would write over an edit this device has not pushed: the
   * file it names has one, or the path it lands on has one, or the path it is leaving does.
   */
  private isDirty(change: ChangeItem, entry: StateEntry | null): boolean {
    const dirty = this.opts.dirty
    if (entry !== null && dirty.has(entry.wirePath)) return true
    if (dirty.has(change.path)) return true
    return change.prev_path !== null && dirty.has(change.prev_path)
  }

  /** Whether the change touches a path whose delete the guard holds. */
  private isNoted(change: ChangeItem, entry: StateEntry | null): boolean {
    const noted = this.opts.noted
    if (noted === undefined || noted.size === 0) return false
    if (entry !== null && noted.has(entry.wirePath)) return true
    return noted.has(change.path) || (change.prev_path !== null && noted.has(change.prev_path))
  }

  /**
   * A delete from the server of a file whose own delete the guard holds here, and which is still
   * gone from this disk: both sides agree, so there is nothing to hold the change for. The entry
   * goes and the id is reported settled, so the engine takes it out of the hold. Held instead,
   * the change would pin the cursor until someone decided, and every sync would read the feed
   * again from there.
   */
  private async goneBoth(change: ChangeItem, entry: StateEntry | null): Promise<boolean> {
    if (change.op !== 'delete' && change.sha !== null) return false
    if (entry === null || !this.isNoted(change, entry)) return false
    const held = this.holds.records.get(change.file_id)
    if (held?.change.version_id === change.version_id && held.base !== entry.versionId) return false
    if ((await this.fs.stat(entry.path)) !== null) return false
    let settled = false
    const peers = this.opts.peerPublications
    const acknowledge = () =>
      this.commit(async (tx) => {
        const current = await tx.byFileId(entry.fileId)
        if (
          current?.path !== entry.path ||
          !replayAuthority(
            entry.fileId,
            entry,
            current,
            await pathOccupant(this.fs, tx, entry.path, entry.fileId)
          ) ||
          (await this.fs.stat(entry.path)) !== null ||
          (await this.changeRefusal(change)) ||
          (peers && !(await peerPullAllowed(peers, tx, change, current, entry.path)))
        )
          return
        await tx.delete(entry.path)
        await recordPull(tx, change, true)
        await publishPeerSettlement(peers, tx, entry, change, {
          status: 'removed',
        })
        settled = true
      })
    if (peers?.withEffectTurn) await peers.withEffectTurn(acknowledge, this.opts.signal)
    else await acknowledge()
    if (!settled) return false
    this.opts.expected.clear(entry.path)
    this.report.settled = [...(this.report.settled ?? []), entry.fileId]
    this.opts.log?.(`pull: ${entry.path} was deleted elsewhere too; its held delete is settled`)
    return true
  }

  /** Passed over for a held delete, and said so: see `PullOptions.noted`. */
  private note(change: ChangeItem): void {
    this.report.noted = (this.report.noted ?? 0) + 1
    this.opts.log?.(`pull: passing over ${change.op} of ${change.path}: its delete is held`)
  }

  private hold(change: ChangeItem): void {
    this.holds.put({
      change,
      base: this.holds.records.get(change.file_id)?.base ?? null,
      firstSeq: this.coverage.get(change.file_id) ?? change.seq,
    })
    this.firstHeld = this.holds.earliest()
    this.opts.log?.(`pull: holding ${change.op} of ${change.path} at ${change.seq}`)
  }
  private syncHeld(): void {
    this.report.held = [...this.heldFiles.values()]
    this.firstHeld = this.holds.earliest()
  }

  /* ── Bytes ───────────────────────────────────────────────────────────── */

  /**
   * The blobs this page will want, fetched `concurrency` at a time and held until the
   * changes are applied in order. The verdicts here are only a guess at what the apply
   * will need — a change held for a reason only the disk knows costs one wasted fetch,
   * and one that turns out to need bytes nobody fetched simply fetches them itself.
   *
   * It is handed one run of a page at a time (`runsWithin`), so what it holds is at most
   * `prefetchBytes`, or the one file of a run bigger than that.
   */
  private async prefetch(
    changes: ChangeItem[],
    local: Map<string, StateEntry>
  ): Promise<Map<string, Uint8Array>> {
    const wanted = new Map<string, ChangeItem>()
    const seen = new Set<string>()
    for (const change of changes) {
      checkCancellation(this.opts.signal)
      try {
        const sha = change.sha
        if (sha === null || change.op === 'delete') continue
        if (this.fs.beginAtomicWrite && this.fs.reopenStage && this.client.openVersion) continue
        if (seen.has(sha) || local.has(sha) || this.placer.lying.has(sha)) continue
        if (this.passedOver(change)) continue
        const entry = await this.state.byFileId(change.file_id)
        if (entry?.versionId === change.version_id || entry?.sha === sha) continue
        if (await olderPull(this.state, change, entry)) continue
        if (this.isDirty(change, entry)) continue
        if (entry !== null && (await this.placer.edited(entry))) continue
        if (
          entry !== null &&
          this.opts.protectMissing &&
          !this.currentHeadPlacement &&
          !this.opts.recheck?.has(entry.fileId) &&
          (await this.fs.stat(entry.path)) === null
        )
          continue
        // Something on disk that nothing has synced: a device syncing over a copy of the vault
        // it was handed, or somebody's unsynced work. The apply adopts the first and holds the
        // second, and wants no bytes from the server for either.
        let target: string
        try {
          target = await this.placer.targetOf(change, entry)
        } catch (error) {
          // A known collision is held by take(); it needs no content prefetch.
          if (error instanceof AbeleError && error.code === 'path_taken') continue
          if (
            error instanceof EngineError &&
            error.code === 'conflict' &&
            error.cause === undefined
          )
            continue
          throw error
        }
        if ((await this.fs.stat(target)) !== null) {
          if ((await pathOccupant(this.fs, this.state, target, change.file_id)) === null) continue
          if (await this.placer.matchesTarget(change, entry)) continue
        }
        seen.add(sha)
        wanted.set(sha, change)
      } catch (error) {
        if (!(await this.retryFailure(change, error))) throw error
      }
    }

    const fetched = new Map<string, Uint8Array>()
    await pool([...wanted], this.opts.concurrency ?? DEFAULT_CONCURRENCY, async ([sha, change]) => {
      checkCancellation(this.opts.signal)
      // A resumed manifest page already names immutable versions. A fresh token client
      // must not rediscover their SHA-to-version mapping by walking the manifest from 0.
      let bytes: Uint8Array | null
      try {
        bytes = await bytesFor(
          {
            getBlob: () =>
              this.client.readEffects && this.client.versionBytes
                ? this.client.versionBytes(change.file_id, change.version_id, this.opts.signal)
                : this.client.getBlob(sha, this.opts.signal),
          },
          this.fs,
          sha,
          local,
          this.hash,
          change.size ?? undefined,
          this.opts.signal
        )
      } catch (error) {
        checkCancellation(this.opts.signal)
        // A local copy may have arrived while the content request was in flight.
        // Refresh spelling inventory as well as bytes; a cached absence is stale.
        if (
          await this.placer.matchesTarget(change, await this.state.byFileId(change.file_id), true)
        )
          return
        if (await this.retryFailure(change, error)) return
        throw error
      }
      if (bytes === null) this.placer.disbelieve(sha)
      else fetched.set(sha, bytes)
    })
    return fetched
  }
}
