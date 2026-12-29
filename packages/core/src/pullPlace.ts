import { GENERATION_KEY } from './restoreGeneration.js'
import { fileErrors, FileOperationError, isFileFailure } from './fileRetry.js'
import { DEFERRED_KEY } from './deferredFile.js'
import { DIRECTORY_STATE_KEY, hasStoredDirectoryRefusals } from './v2Directories.js'
import {
  peerOwnershipAllowed,
  peerPullAllowed,
  publishPeerSettlement,
  type PeerPublicationAccess,
} from './peerPublications.js'
import { hostPathRefusal, assertHostPath } from './pathAdmission.js'
import {
  captureRemoval,
  commitRemoval,
  recoverRemovals,
  type RemovalCohort,
} from './removalRetention.js'
import { pathOccupant } from './pathOccupant.js'
import { retireConflictResidue } from './conflictResidue.js'
import { ConflictCopyError, moveToCopy } from './conflictCopy.js'
import { generationOf, olderPull, pullHistoryKey, recordPull } from './pullHistory.js'
import { currentHeadOwners, lookupReconciliationPage } from './pullReconciliation.js'
import { replayAuthority } from './replayAuthority.js'
import { afterStateCommit, transact } from './stateTransaction.js'
import { SETTLEMENT_INDEX_ROOT } from './settlementIndex.js'
import { commitAppliedSettlement, commitScopedSettlement } from './settlement.js'
import { AbeleError, caseKey, normalisePath, type ChangeItem } from '@abele/sync-protocol'
import { notifyApplied } from './applied.js'
import { bytesFor, ctimeOfVerifiedIdentity, localContentSource, snapshotOf } from './apply.js'
import type { EngineClient } from './engineClient.js'
import { EngineError } from './errors.js'
import type { FileInfo, FileSystem, ConditionalFileOperation } from './fs.js'
import { changedUnderRead, proveAgain, pullFingerprintFile } from './fs.js'
import {
  chunks,
  MAX_CHUNK_BYTES,
  downloadToStage,
  receiveToStage,
  TransferBudget,
  type ChunkSource,
  type AtomicStage,
} from './streaming.js'
import type { PullOptions } from './puller.js'
import { isUnreceiptedMove, PendingPullWrites, pullWriteKey } from './pullWrite.js'
import { POINT_SETTLEMENT, type StateEntry, type StateStore } from './state.js'
import { LocalPaths, rememberedCollisions, resolveLocalFile, type Candidate } from './localPaths.js'
import { checkCancellation } from './cancellation.js'
import { discardPullStage, provenUninstalled, stageMissing } from './pullStages.js'
import { evictionKey } from './pullEvictions.js'
import { scanHintKey } from './scanHints.js'
import { sourceRecreation, sourceRecreationKey } from './sourceRecreation.js'

/**
 * A change put onto this disk: its file carried to where the change says, its bytes written or
 * found already there, and what is then on the disk recorded. Whatever stands in the way — a
 * local edit, a file nothing synced, something that is not a file — is said, and the change held.
 */

/**
 * What the target of a change turned out to be: free to write, held, or already the bytes —
 * with the stat those bytes were hashed under, which is what adopting the file records.
 */
type Target =
  | { free: FileInfo | null; removed?: true }
  | 'held'
  | 'aside'
  | { have: FileInfo; verified: FileInfo | null }

const sameStat = (a: FileInfo | null, b: FileInfo | null): boolean =>
  a === null || b === null ? a === b : a.size === b.size && a.mtime === b.mtime

const sameIndexedStat = (a: FileInfo | null, b: FileInfo | null): boolean =>
  sameStat(a, b) && (a === null || b === null || a.ctime === b.ctime)

const removalCohorts = new WeakMap<PullPlacer, () => RemovalCohort | undefined>()
/** Internal page scope, inherited by placement lanes without adding a public
 * placement entry point or changing any pending-owner admission checks. */
export function bindRemovalCohort(placer: PullPlacer, cohort: RemovalCohort | undefined): void {
  removalCohorts.set(placer, () => cohort)
}

/** The disk half of one pull: the adapters and the options it runs over. */
interface RecoveryPlacement {
  recreatedSource: boolean
  preservedTarget?: FileInfo & { sha: string }
  ensureCopy?: () => Promise<void>
}

export interface PageAdoption {
  adopted: Set<string>
  unreadable: Map<string, FileOperationError>
  assertClaim: () => void
  ready?: (change: ChangeItem) => boolean
  localChanges?: () => Promise<Iterable<string>>
}

class PointSettlementDeclined extends Error {}

// Keep retries outside the public method: hosts can hold a non-reentrant
// path lease until that method returns.
export async function adoptExistingWithFallback(
  placer: PullPlacer,
  state: StateStore,
  change: ChangeItem,
  entry: StateEntry | null,
  newest: boolean,
  reconciledMissingSource = false,
  pointSettlement = true,
  signal?: AbortSignal
): Promise<boolean | 'held'> {
  const result = await placer.adoptExisting(
    change,
    entry,
    newest,
    reconciledMissingSource,
    pointSettlement
  )
  if (result !== 'retry-adoption') return result
  checkCancellation(signal)
  const current = await state.byFileId(change.file_id)
  if (current !== null) return 'held'
  const ordinary = await placer.adoptExisting(
    change,
    current,
    newest,
    reconciledMissingSource,
    false
  )
  return ordinary === 'retry-adoption' ? 'held' : ordinary
}

export class PullPlacer {
  private readonly budget: TransferBudget
  /** Shas the server answered with bytes that do not hash to them; nothing of theirs is written. */
  readonly lying: Set<string>
  readonly pending: PendingPullWrites
  private readonly paths: (path: string) => Promise<LocalPaths>

  constructor(
    private readonly client: Pick<
      EngineClient,
      'getBlob' | 'openVersion' | 'pathRefusal' | 'includes'
    >,
    private readonly fs: FileSystem,
    private readonly state: StateStore,
    private readonly opts: Pick<
      PullOptions,
      | 'signal'
      | 'dirty'
      | 'expected'
      | 'filter'
      | 'defer'
      | 'onAside'
      | 'log'
      | 'preserveMissing'
      | 'transferBudget'
      | 'onApplied'
      | 'prefetchBytes'
      | 'heldStageLimits'
    > & {
      cleanupOwner?: 'pull'
      peerPublications?: PeerPublicationAccess
      plannedPeerScreen?: boolean
      validatePreparedHead?: () => Promise<boolean>
      validatePreparedAuthority?: (fileId: string) => Promise<boolean>
      passiveAliases?: readonly string[]
    },
    private readonly hash: (bytes: Uint8Array) => Promise<string>,
    private readonly sequenceKnown = true,
    private readonly settlement: () => Promise<void> = async () => {},
    private readonly shared?: PullPlacer,
    private readonly drainCompletedSerial = true
  ) {
    if (shared) removalCohorts.set(this, () => removalCohorts.get(shared)?.())
    this.pending =
      shared?.pending ?? new PendingPullWrites(state, fs, sequenceKnown, client, opts.signal)
    this.paths = shared?.paths ?? LocalPaths.filePass(fs, state)
    this.budget = shared?.budget ?? opts.transferBudget ?? new TransferBudget()
    this.lying = shared?.lying ?? new Set<string>()
  }

  /**
   * Whether a synced file holds an edit nobody has pushed, by the test the pusher uses to
   * call a file touched: its size or mtime no longer match its entry. The engine's `dirty`
   * set says the same from what the watcher reported; this asks the file itself, for the
   * edit made before a watcher was listening or on a host that has none. A file that is
   * gone is a delete the normal scan will send. Staged approval marks tracked sources whose
   * absence must instead hold the write, even in a fresh engine with no watcher history.
   *
   * The bytes the change carries do not enter into it. A move of the very bytes the file was
   * synced with would still carry the edited file across and then, finding its stat changed,
   * write the synced bytes over the edit — and record the disk as it then is, so no scan would
   * ever send the edit. A touch that changed no bytes is held once: the scan hashes it, the
   * push repairs the entry's mtime, and the pull after that writes through.
   */
  async edited(entry: StateEntry, target = entry.path): Promise<boolean> {
    if (await this.pending.refused(entry.fileId, [target], entry)) return true
    let path = entry.path
    let have = await this.fs.stat(path)
    // A missing source can be an offline rename. Its untracked destination must
    // prove the old base, not merely equality with an intermediate remote version.
    if (have === null && target !== path) {
      path = target
      have = await this.fs.stat(path)
    }
    if (have === null) return this.opts.preserveMissing?.has(entry.fileId) ?? false
    if (have.size !== entry.size || have.mtime !== entry.mtime) return true
    // Metadata can be preserved by an editor (or rounded by a filesystem).
    // Never overwrite a target on that evidence alone.
    try {
      const found = await proveAgain(() => pullFingerprintFile(this.fs, path, entry, this.hash))
      if (found.sha !== entry.sha) return true
    } catch (error) {
      // An unproven large file without a bounded reader is local work to hold,
      // never permission to fall back to a whole-file read or overwrite it.
      // So is a file being saved right now.
      if (!changedUnderRead(error) && !(error instanceof EngineError && error.code === 'io'))
        throw error
      return true
    }
    if (path !== entry.path && (await this.fs.stat(entry.path)) !== null) {
      await this.state.setMeta?.(
        sourceRecreationKey(entry.fileId),
        JSON.stringify({ base: entry, target: path })
      )
      return true
    }
    return false
  }

  private async proof(path: string, expected: { sha: string; size: number }) {
    try {
      return await proveAgain(() => pullFingerprintFile(this.fs, path, expected, this.hash))
    } catch (error) {
      if (changedUnderRead(error) || (error instanceof EngineError && error.code === 'io'))
        return null
      throw error
    }
  }
  async settled(change: ChangeItem): Promise<void> {
    if (await this.refusal(change, await this.state.byFileId(change.file_id))) return
    await this.pending.settled(change, (id) => discardPullStage(this.fs, id))
  }

  /**
   * Recover only a write this pull recorded before touching the disk. Content equality alone
   * can be an offline edit matching an intermediate feed version, not a completed pull.
   * The intent must name this exact version and the still-current pre-write ledger entry,
   * and the host must prove publication by a stage, a receipt, or the moved source's identity.
   */
  async adopt(
    change: ChangeItem,
    entry: StateEntry | null,
    evidenceOnly = false
  ): Promise<boolean> {
    if (await this.refusal(change, entry)) return false
    if (change.op === 'delete' || change.sha === null) return false
    if ((await this.paths(change.path)).blocked(change.path)) return false
    const pending = await this.pending.matching(change, entry)
    if (pending === null) return false
    const unreceiptedMove = isUnreceiptedMove(pending) ? pending : null
    try {
      const resolved = await resolveLocalFile(this.fs, this.state, change.path, pending.target)
      if (resolved !== pending.target) return false
    } catch (error) {
      if (!this.inTheWay(error) && !(error instanceof AbeleError && error.code === 'path_taken'))
        throw error
      return false
    }
    const notWritten = async (): Promise<false> => {
      if (evidenceOnly || pending.stageId !== undefined) return false
      if (
        this.opts.peerPublications &&
        unreceiptedMove &&
        ((await this.fs.stat(unreceiptedMove.from)) === null ||
          (await this.fs.stat(pending.target)) !== null)
      )
        return false
      if (pending.from !== null && (await this.fs.stat(pending.from)) === null) return false
      // Once the planned result is absent or edited, the intent cannot authorize a later save.
      await this.pending.clear(change.file_id, !!this.opts.peerPublications?.reconciliationOwner)
      if (this.opts.cleanupOwner !== 'pull') await this.pending.flushCleanup()
      return false
    }
    if (normalisePath(pending.target) !== change.path) return notWritten()
    const occupant = await pathOccupant(this.fs, this.state, pending.target, change.file_id)
    if (!replayAuthority(change.file_id, pending.base, entry, occupant)) return false
    const moved =
      unreceiptedMove &&
      pending.sourceIdentity !== undefined &&
      (await this.fs.fileIdentity?.(pending.target)) === pending.sourceIdentity
    const have = await this.fs.stat(pending.target)
    if (have === null) return notWritten()
    let installed = false
    try {
      installed =
        (pending.receiptId !== undefined
          ? await this.fs.installedFile?.(pending.receiptId, pending.target, change.sha)
          : pending.stageId !== undefined
            ? await (await this.fs.reopenStage?.(pending.stageId))?.installed?.()
            : false) === true
    } catch (error) {
      if (!stageMissing(error)) throw error
    }
    // A moved source recreated since the crash belongs to the user; do not remove it.
    if (
      !installed &&
      !moved &&
      pending.from !== null &&
      (await this.fs.stat(pending.from)) !== null
    )
      return notWritten()
    if (evidenceOnly && ((!installed && !moved) || have.size !== change.size)) return false
    // A failed read is not evidence that this installation did not happen.
    // Keep the exact intent/receipt so a later recovery can retry verification.
    const fingerprint =
      installed && have.size === change.size
        ? { sha: change.sha, size: change.size ?? -1 }
        : await this.proof(pending.target, { sha: change.sha, size: change.size ?? -1 })
    if (fingerprint === null) return false
    const sha = fingerprint.sha
    // The rename landed, but the following write did not. Keep its exact intent so
    // recovery can replace only the proven old base at the new target.
    if (sha !== change.sha && pending.from !== null && pending.base?.sha === sha) return false
    if (sha !== change.sha || fingerprint.size !== have.size || have.size !== change.size)
      return notWritten()
    if (!installed && !moved) return notWritten()
    // Both names can resolve to the original object before a case-only move.
    // The destination spelling must have reached disk before adoption.
    if (moved && unreceiptedMove && caseKey(unreceiptedMove.from) === caseKey(pending.target)) {
      let listedTarget = false
      for await (const file of this.fs.list()) {
        checkCancellation(this.opts.signal)
        if (file.path === pending.target) {
          listedTarget = true
          break
        }
      }
      if (!listedTarget) return notWritten()
    }
    const after = await this.fs.stat(pending.target)
    if (
      !sameStat(have, after) ||
      (moved && (await this.fs.fileIdentity?.(pending.target)) !== pending.sourceIdentity)
    )
      return notWritten()
    return this.remember(
      change,
      change.sha,
      pending.target,
      have,
      pending.from,
      entry,
      null,
      undefined,
      sameIndexedStat(have, after) ? have : null
    )
  }

  async settleVerifiedMove(
    change: ChangeItem,
    entry: StateEntry,
    target: FileInfo,
    allowRespelling: boolean,
    destinationEdited = false
  ): Promise<boolean> {
    if (await this.refusal(change, entry)) return false
    const pending = await this.pending.matching(change, entry)
    if (
      !pending?.from ||
      pending.target !== target.path ||
      change.sha === null ||
      !(await this.pending.authorizes(change, entry, target.path))
    )
      return false
    if (!sameIndexedStat(target, await this.fs.stat(target.path))) return false
    // Stat can address the same object through either spelling. Resolve that
    // ambiguity before publishing the destination name to the ledger.
    if (caseKey(pending.from) === caseKey(target.path) && pending.from !== target.path) {
      let actualTarget = false
      let actualSource = false
      for await (const file of this.fs.list()) {
        actualTarget ||= file.path === target.path
        actualSource ||= file.path === pending.from
      }
      if (
        !actualTarget &&
        (!allowRespelling ||
          !actualSource ||
          !(await this.effect({
            path: pending.from,
            expected: { sha: change.sha, size: target.size, mtime: target.mtime },
            effect: { kind: 'move', to: target.path },
          })))
      )
        return false
    }
    return this.remember(
      change,
      change.sha,
      target.path,
      // The rename was installed but these are no longer the installed bytes.
      // Force scan to fingerprint the destination even after a same-stat save.
      destinationEdited ? { size: target.size, mtime: target.mtime === 0 ? 1 : 0 } : target,
      pending.from,
      entry,
      null,
      undefined,
      destinationEdited ? null : target
    )
  }

  private pageAdoptionUnavailable = false
  private pageEvidenceSupported = false
  private pageKnownIds?: Set<string>
  private probedPageStat = false
  private portablePageInventory?: {
    inventory: LocalPaths
    uniqueSpelling: (path: string) => boolean
    directoryHolds: string | null
  }
  private readonly changedPagePaths = new Set<string>()
  private readonly pageFolders = new Map<string, Map<string, Candidate[]> | null>()
  private readonly touchedFolders = new Set<string>()
  private readonly reportedPageChanges = new Set<string>()

  private rememberPageInstallation(path: string): void {
    if (!this.portablePageInventory && this.pageFolders.size === 0) return
    let parent = ''
    for (const part of path.split('/')) {
      const name = parent ? parent + '/' + part : part
      const folder = this.pageFolders.get(parent)
      if (folder) {
        const key = caseKey(name)
        const entries = folder.get(key) ?? []
        const kind = name === path ? 'file' : 'directory'
        if (!entries.some((entry) => entry.path === name && entry.kind === kind))
          folder.set(key, [...entries, { path: name, kind }])
      }
      parent = name
    }
    this.portablePageInventory?.inventory.recordInstalledFile(path)
  }

  private invalidatePageFolder(path: string): void {
    const folder = caseKey(this.pageParent(path))
    const changed = caseKey(path)
    this.touchedFolders.add(folder)
    this.changedPagePaths.add(changed)
    for (const cached of this.pageFolders.keys()) {
      const key = caseKey(cached)
      if (key !== folder && key !== changed && !key.startsWith(changed + '/')) continue
      this.pageFolders.delete(cached)
      this.touchedFolders.add(key)
    }
  }

  private pageFolderTouched(path: string): boolean {
    let folder = this.pageParent(path)
    if (this.touchedFolders.has(caseKey(folder))) return true
    while (folder) {
      if (this.changedPagePaths.has(caseKey(folder))) return true
      folder = this.pageParent(folder)
    }
    return false
  }

  private pageParent(path: string): string {
    return path.slice(0, Math.max(0, path.lastIndexOf('/')))
  }

  /** Settle a plain manifest page without granting authority to write the disk. */
  async adoptPage(changes: readonly ChangeItem[], page?: PageAdoption): Promise<boolean> {
    const peers = this.opts.peerPublications
    if (
      changes.length < 2 ||
      !this.fs.fileIdentity ||
      this.pageAdoptionUnavailable ||
      !this.sequenceKnown ||
      !this.state.transactionScoped ||
      !this.state.getMeta ||
      !this.state.setMeta ||
      !this.state.metadataKeys ||
      (peers &&
        (!peers.withEffectTurn ||
          !peers.lookupReconciliationPage ||
          !peers.lookupPage ||
          !peers.record))
    )
      return false
    const unreadable = (change: ChangeItem, error: unknown) => {
      checkCancellation(this.opts.signal)
      if (!isFileFailure(error) && !(error instanceof EngineError && error.code === 'io'))
        return false
      page?.unreadable.set(change.file_id, new FileOperationError(change.path, error))
      return true
    }
    const refreshFolders = async () => {
      for (const path of (await page?.localChanges?.()) ?? []) {
        if (this.reportedPageChanges.has(path)) continue
        this.reportedPageChanges.add(path)
        this.invalidatePageFolder(path)
      }
    }
    await refreshFolders()
    const unavailable = (error: unknown) => {
      checkCancellation(this.opts.signal)
      // A failed enumeration cannot prove absence of a spelling. Leave
      // those members to ordinary placement, preserving explicit fences.
      return !(error instanceof EngineError) || error.code === 'io'
    }
    const disk = fileErrors(this.fs)
    const portableInventory = async (state: StateStore) => {
      const directoryHolds = (await state.getMeta?.('normalization-directory-collisions')) ?? null
      if (!this.portablePageInventory) {
        try {
          const inventory = await LocalPaths.read(disk, state, { signal: this.opts.signal })
          this.portablePageInventory = {
            inventory,
            uniqueSpelling: inventory.uniqueSpelling(),
            directoryHolds,
          }
        } catch (error) {
          if (!unavailable(error)) throw error
          return null
        }
      }
      return this.portablePageInventory.directoryHolds === directoryHolds
        ? this.portablePageInventory.inventory
        : null
    }
    const names = new Set<string>()
    const ids = new Set<string>()
    const prepared: { change: ChangeItem; entry: StateEntry; stat: FileInfo; identity: string }[] =
      []
    const generation = await generationOf(this.state)
    // Index the ledger once for this walk. The effect turn rechecks row absence.
    if (!this.pageKnownIds) {
      this.pageKnownIds = new Set()
      for await (const entry of this.state.all()) this.pageKnownIds.add(entry.fileId)
    }
    for (const change of changes) {
      checkCancellation(this.opts.signal)
      if (
        change.op !== 'create' ||
        change.prev_path !== null ||
        change.sha === null ||
        change.size === null ||
        names.has(caseKey(change.path)) ||
        ids.has(change.file_id) ||
        this.opts.filter.excluded(change.path, change.size) ||
        this.opts.defer?.(change.path) ||
        hostPathRefusal(this.fs, change.path) ||
        this.client.pathRefusal?.(change.path)
      )
        return false
      names.add(caseKey(change.path))
      ids.add(change.file_id)
      if (this.opts.dirty.has(change.path) || this.pageFolderTouched(change.path)) continue
      if (this.pageKnownIds.has(change.file_id)) continue
      const folder = this.pageFolders.get(this.pageParent(change.path))
      if (folder === null) continue
      if (folder) {
        const bucket = folder.get(caseKey(change.path))
        if (bucket?.length !== 1 || bucket[0]!.kind !== 'file' || bucket[0]!.path !== change.path)
          continue
      }
      if (this.portablePageInventory && !this.portablePageInventory.uniqueSpelling(change.path))
        continue
      let stat: FileInfo
      let identity: string
      try {
        if (
          this.portablePageInventory &&
          !this.portablePageInventory.inventory.hasPhysicalFile(change.path, change.path)
        )
          continue
        // On the first candidate distinguish an absent file from an adapter
        // without evidence. Later misses need only the identity probe.
        const firstProbe = !this.probedPageStat
        this.probedPageStat = true
        const firstStat = firstProbe ? await disk.stat(change.path) : undefined
        if (firstProbe) {
          if (!firstStat || firstStat.path !== change.path || firstStat.size !== change.size)
            continue
          if (firstStat.ctime === undefined) {
            this.pageAdoptionUnavailable = true
            return false
          }
        }
        const object = await disk.fileIdentity?.(change.path)
        if (object == null) {
          if (firstStat) {
            this.pageAdoptionUnavailable = true
            return false
          }
          continue
        }
        const observed = firstStat ?? (await disk.stat(change.path))
        if (!observed || observed.path !== change.path || observed.size !== change.size) continue
        if (observed.ctime === undefined) {
          if (!this.pageEvidenceSupported) {
            this.pageAdoptionUnavailable = true
            return false
          }
          continue
        }
        this.pageEvidenceSupported = true
        const proof = await pullFingerprintFile(
          disk,
          change.path,
          {
            sha: change.sha,
            size: change.size,
          },
          this.hash
        )
        if (proof.sha !== change.sha || proof.size !== change.size) continue
        stat = observed
        identity = object
      } catch (error) {
        if (unreadable(change, error) || changedUnderRead(error)) continue
        throw error
      }
      prepared.push({
        change,
        stat,
        identity,
        entry: {
          path: change.path,
          wirePath: change.path,
          fileId: change.file_id,
          versionId: change.version_id,
          sha: change.sha,
          size: stat.size,
          mtime: stat.mtime,
          ctime: stat.ctime,
        },
      })
    }
    if (!prepared.length) return false
    const keys = prepared.flatMap(({ change }) => [
      { fileId: change.file_id },
      { path: change.path },
    ])
    let listed = false
    const settle = async () =>
      transact(this.state, async (tx) => {
        page?.assertClaim()
        if (
          (await generationOf(tx)) !== generation ||
          (await tx.getJournal()) ||
          (await tx.getMeta?.(DEFERRED_KEY)) != null ||
          !tx.metadataKeys ||
          (await tx.metadataKeys('pull-write:')).length ||
          (await currentHeadOwners(tx)).size ||
          (await hasStoredDirectoryRefusals(tx))
        )
          return false
        if ((await lookupReconciliationPage([tx], keys)).some((row) => row.status !== 'none'))
          return false
        if (peers) {
          const restrictions = await peers.lookupReconciliationPage!(keys)
          if (
            restrictions.length !== keys.length ||
            restrictions.some((row) => row.status !== 'none')
          )
            return false
          const publications = await peers.lookupPage!(keys)
          if (
            publications.length !== keys.length ||
            publications.some((row) => row.status !== 'none')
          )
            return false
        }
        const settled: typeof prepared = []
        listed = true
        await refreshFolders()
        let inventory: LocalPaths
        if (disk.listChildren) {
          inventory = await LocalPaths.forPage(
            prepared
              .filter(({ entry }) => !this.pageFolderTouched(entry.path))
              .map(({ entry }) => entry.path),
            tx,
            disk.listChildren.bind(disk),
            this.pageFolders,
            unavailable,
            this.opts.signal
          )
        } else {
          const found = await portableInventory(tx)
          if (!found) return false
          inventory = found
        }
        const uniqueSpelling =
          this.portablePageInventory?.uniqueSpelling ?? inventory.uniqueSpelling()
        const collisions = await rememberedCollisions(tx)
        for (const member of prepared) {
          const { change, entry, stat, identity } = member
          checkCancellation(this.opts.signal)
          if (
            this.pageFolderTouched(entry.path) ||
            page?.ready?.(change) === false ||
            !uniqueSpelling(entry.path) ||
            collisions.get(entry.path)?.losers.includes(entry.path) ||
            this.opts.filter.excluded(entry.path, entry.size) ||
            this.opts.defer?.(entry.path) ||
            this.opts.dirty.has(entry.path) ||
            hostPathRefusal(this.fs, entry.path) ||
            this.client.pathRefusal?.(entry.path)
          )
            continue
          try {
            if (inventory.resolve(entry.path, 'file') !== entry.path) continue
            const current = await disk.stat(entry.path)
            if (
              current?.path !== entry.path ||
              !sameIndexedStat(stat, current) ||
              (await disk.fileIdentity?.(entry.path)) !== identity
            ) {
              this.invalidatePageFolder(entry.path)
              continue
            }
          } catch (error) {
            this.invalidatePageFolder(entry.path)
            if (
              (error instanceof AbeleError && error.code === 'path_taken') ||
              unreadable(change, error)
            )
              continue
            throw error
          }
          if (
            (await tx.byFileId(entry.fileId)) !== null ||
            (await pathOccupant(this.fs, tx, entry.path, entry.fileId)) !== null ||
            (await tx.getMeta?.(`pull-base:${entry.path}`)) != null ||
            (await tx.getMeta?.(pullHistoryKey(entry.fileId))) != null ||
            (await tx.getMeta?.(`pull-evict:${entry.fileId}`)) != null
          )
            continue
          settled.push(member)
        }
        await refreshFolders()
        const proven = settled.filter(({ entry }) => !this.pageFolderTouched(entry.path))
        for (const { change, entry } of proven) {
          page?.assertClaim()
          checkCancellation(this.opts.signal)
          await tx.put(entry)
          await recordPull(tx, change, false, generation)
          await publishPeerSettlement(peers, tx, entry, change, { status: 'published' })
          await tx.setMeta?.(scanHintKey(entry.path), null)
        }
        page?.assertClaim()
        checkCancellation(this.opts.signal)
        return proven
      })
    const adopted = peers?.withEffectTurn
      ? await peers.withEffectTurn(settle, this.opts.signal)
      : await settle()
    if (listed && !disk.listChildren && !this.portablePageInventory)
      this.pageAdoptionUnavailable = true
    if (adopted)
      for (const { change } of adopted) {
        this.pageKnownIds.add(change.file_id)
        page?.adopted.add(change.file_id)
        await this.notifyInstalled(change, null)
      }
    return adopted !== false && adopted.length > 0
  }

  /** A deferred path may adopt bytes already present, but never mutate the filesystem. */
  async adoptExisting(
    change: ChangeItem,
    entry: StateEntry | null,
    newest = false,
    reconciledMissingSource = false,
    pointSettlement = true
  ): Promise<boolean | 'held' | 'retry-adoption'> {
    const directoryImage =
      pointSettlement &&
      newest &&
      entry === null &&
      change.op === 'create' &&
      this.state[POINT_SETTLEMENT]
        ? ((await this.state.getMeta?.(DIRECTORY_STATE_KEY)) ?? null)
        : undefined
    if (await this.refusal(change, entry)) return 'held'
    if (change.op === 'delete' || change.sha === null) return false
    // Current-head recovery may already have preserved the recreated source.
    // A source that appeared again still needs the ordinary hold.
    if (
      entry &&
      (await sourceRecreation(this.state, entry)) &&
      (!reconciledMissingSource || (await this.fs.stat(entry.path)) !== null)
    )
      return (await this.pending.stageId(change)) ? false : 'held'
    // Arbitrary/staged changes may be historical and still require the old base.
    // A fully collected remote snapshot can acknowledge fresh equal bytes directly.
    let target: string
    try {
      const aliases = newest && entry === null ? this.opts.passiveAliases : undefined
      const key = aliases ? this.fs.pathKey?.bind(this.fs) : undefined
      const inventory =
        aliases && key ? await LocalPaths.forFile(this.fs, change.path, this.state) : undefined
      target = await resolveLocalFile(
        this.fs,
        this.state,
        change.path,
        entry?.wirePath === change.path
          ? entry.path
          : aliases && key && inventory?.hasOnlyAccountedFileAliases(change.path, aliases, key)
            ? change.path
            : undefined,
        inventory
      )
    } catch (error) {
      if (!this.inTheWay(error) && !(error instanceof AbeleError && error.code === 'path_taken'))
        throw error
      return false
    }
    if (!(await this.pending.authorizes(change, entry, target))) return false
    const pending = await this.pending.matching(change, entry)
    if (pending !== null && pending.target !== target) return false
    if (
      pending?.stageId &&
      !(
        reconciledMissingSource &&
        pending.from !== null &&
        pending.sourceIdentity === undefined &&
        entry?.sha === change.sha &&
        entry.size === change.size &&
        caseKey(pending.from) !== caseKey(target)
      )
    )
      return false
    if (
      pending?.from &&
      pending.sourceIdentity !== undefined &&
      (await this.fs.fileIdentity?.(target)) !== pending.sourceIdentity
    )
      return false
    if (!newest && entry !== null && (await this.edited(entry, target))) return false
    const from = entry === null || entry.path === target ? null : entry.path
    const caseAlias =
      newest &&
      from !== null &&
      this.fs.pathKey !== undefined &&
      this.fs.pathKey(from) === this.fs.pathKey(target)
    if (from !== null && !caseAlias && (await this.fs.stat(from)) !== null) return false
    const before = await this.fs.stat(target)
    if (before === null) return false
    const occupant = await pathOccupant(this.fs, this.state, target, change.file_id)
    if (
      (this.opts.peerPublications || this.opts.passiveAliases) &&
      occupant &&
      occupant.fileId !== change.file_id
    )
      return 'held'
    if (
      !newest &&
      occupant !== null &&
      occupant.fileId !== entry?.fileId &&
      (await this.edited(occupant))
    )
      return false
    const fingerprint = await this.proof(target, { sha: change.sha!, size: change.size ?? -1 })
    if (fingerprint === null) return false
    const sha = fingerprint.sha
    if (
      sha !== change.sha ||
      fingerprint.size !== before.size ||
      (!newest && entry !== null && sha !== entry.sha) ||
      (!newest && occupant !== null && occupant.fileId !== entry?.fileId && sha !== occupant.sha) ||
      (!newest && (await this.unclassified(target, sha)))
    )
      return false
    const after = await this.fs.stat(target)
    if (
      !sameStat(before, after) ||
      (caseAlias && (after?.path !== before.path || !sameIndexedStat(before, after)))
    )
      return false
    if (caseAlias) {
      // stat may echo the requested alias. Only a listing proves the spelling on disk.
      let listedTarget = false
      for await (const file of this.fs.list()) {
        checkCancellation(this.opts.signal)
        if (normalisePath(file.path) === change.path && sameIndexedStat(file, after)) {
          listedTarget = true
          break
        }
      }
      if (!listedTarget) return false
    }
    // Absence observed before hashing is not authority to retire the old row:
    // a save can recreate the source while that observation is returning.
    if (from !== null && !caseAlias && (await this.fs.stat(from)) !== null) {
      await this.state.setMeta?.(
        sourceRecreationKey(entry!.fileId),
        JSON.stringify({ base: entry, target })
      )
      return 'held'
    }
    // Equality on an intermediate page does not authorize making an untracked
    // offline edit the clean base for a later page. Reuse this probe, rather
    // than resolving and reading the target a second time in the caller.
    if (!newest && entry === null) return 'held'
    const peers = this.opts.peerPublications
    const plainCreate =
      pointSettlement &&
      newest &&
      pending === null &&
      entry === null &&
      occupant === null &&
      change.op === 'create' &&
      change.prev_path === null &&
      this.sequenceKnown &&
      Number.isSafeInteger(change.seq) &&
      change.seq > 0
    const screened =
      plainCreate &&
      this.opts.plannedPeerScreen &&
      target === change.path &&
      !this.opts.dirty.has(target) &&
      !this.opts.defer?.(target) &&
      !this.opts.filter.excluded(target, before.size) &&
      this.state[POINT_SETTLEMENT] &&
      peers?.withEffectTurn &&
      peers.pointSettlementKeys
    if (peers && !screened && !(await peerPullAllowed(peers, this.state, change, entry, target)))
      return 'held'
    if ((await this.opts.validatePreparedHead?.()) === false) return 'held'
    try {
      const recorded = await this.remember(
        change,
        change.sha,
        target,
        before,
        from,
        entry,
        newest && pending === null ? occupant : null,
        undefined,
        sameIndexedStat(before, after) ? before : null,
        false,
        plainCreate,
        undefined,
        directoryImage
      )
      return !recorded && screened ? 'retry-adoption' : recorded
    } catch (error) {
      if (!(error instanceof PointSettlementDeclined)) throw error
      return 'retry-adoption'
    }
  }

  /** Resolve the physical spelling before considering a content request. */
  async targetOf(change: ChangeItem, entry: StateEntry | null, fresh = false): Promise<string> {
    return resolveLocalFile(
      this.fs,
      this.state,
      change.path,
      entry?.wirePath === change.path ? entry.path : undefined,
      fresh ? undefined : await this.paths(change.path)
    )
  }

  /** Equality of actual target bytes makes a prefetch unnecessary regardless of ledger age. */
  async matchesTarget(
    change: ChangeItem,
    entry: StateEntry | null,
    fresh = false
  ): Promise<boolean> {
    if (change.sha === null || change.op === 'delete') return false
    try {
      const target = await this.targetOf(change, entry, fresh)
      const before = await this.fs.stat(target)
      return (
        before !== null &&
        (
          await pullFingerprintFile(
            this.fs,
            target,
            { sha: change.sha, size: change.size ?? -1 },
            this.hash
          )
        ).sha === change.sha &&
        sameStat(before, await this.fs.stat(target))
      )
    } catch {
      return false
    }
  }

  /**
   * The file is gone from the vault, so it goes from the disk and from the state. False when
   * the disk would not let go of it — a folder or a link has taken the name — and the change
   * is held for a later pull, rather than the whole sync failing on it every time.
   */
  async drop(entry: StateEntry, change?: ChangeItem, skippedVersion = false): Promise<boolean> {
    if (await this.pending.refused(entry.fileId, [change?.path, change?.prev_path], entry))
      return false
    await this.settlement()
    if ((await LocalPaths.forFile(this.fs, entry.wirePath, this.state)).blocked(entry.wirePath))
      return false
    if ((await this.opts.validatePreparedHead?.()) === false) return false
    const peers = this.opts.peerPublications
    const ownsTurn = peers?.withEffectTurn !== undefined
    const authorized = async (tx: StateStore, checkPeer = true) => {
      const current = await tx.byFileId(entry.fileId)
      const peers = this.opts.peerPublications
      return (
        current?.path === entry.path &&
        (!checkPeer ||
          !peers ||
          (change !== undefined &&
            (await peerPullAllowed(peers, tx, change, current, entry.path)))) &&
        replayAuthority(
          entry.fileId,
          entry,
          current,
          await pathOccupant(this.fs, tx, entry.path, entry.fileId)
        ) &&
        !(await new PendingPullWrites(tx, this.fs, this.sequenceKnown, this.client).refused(
          entry.fileId,
          [entry.path, change?.path, change?.prev_path],
          entry
        ))
      )
    }
    const remove = async () => {
      if ((await this.opts.validatePreparedAuthority?.(entry.fileId)) === false) return false
      if (!(await authorized(this.state))) return false
      const historical =
        skippedVersion && change?.op === 'delete' && change.seq > 0
          ? await peers?.lookupInstallationHistory?.(entry.fileId)
          : null
      const newerInstallation =
        historical?.entry.path === entry.path &&
        historical.entry.versionId !== entry.versionId &&
        historical.seq < change!.seq &&
        historical.generation === (await generationOf(this.state)) &&
        !(await olderPull(this.state, { file_id: entry.fileId, seq: historical.seq }, entry))
      const unverifiedInstallation =
        skippedVersion && historical === undefined && peers?.lookupInstallationHistory !== undefined
      const observed =
        newerInstallation || unverifiedInstallation ? await this.proof(entry.path, entry) : null
      const keepRecreation =
        observed?.sha === entry.sha &&
        observed.size === entry.size &&
        (unverifiedInstallation ||
          observed.sha !== historical?.entry.sha ||
          observed.size !== historical?.entry.size)
      if (
        !keepRecreation &&
        !(await this.clearPath(entry.path, entry, () => authorized(this.state)))
      )
        return false
      if (!ownsTurn && !this.drainCompletedSerial) checkCancellation(this.opts.signal)
      let recorded = false
      await commitAppliedSettlement(
        this.state,
        async () => ({ reached: await this.state.getCursor(), firstUnresolved: null }),
        async (tx) => {
          // A sequenced deletion can retire the captured identity even if a
          // later save occupies the path. Leave that object for the scanner.
          if (
            !(await authorized(tx, !ownsTurn)) ||
            (!ownsTurn &&
              (await this.fs.stat(entry.path)) !== null &&
              !(change?.op === 'delete' && change.seq > 0))
          )
            return
          await tx.delete(entry.path)
          await commitRemoval(tx, entry, this.fs)
          if (change) {
            await recordPull(tx, change, true)
            // A filtered live move retires the old placement only. Its live
            // version still needs to reach peers that include the destination.
            const removal =
              change.op === 'delete' || change.sha === null
                ? change
                : { seq: change.seq, version_id: entry.versionId }
            await publishPeerSettlement(this.opts.peerPublications, tx, entry, removal, {
              status: 'removed',
            })
          }
          await tx.setMeta?.(scanHintKey(entry.path), null)
          await this.pending.inTransaction(tx).clear(entry.fileId)
          if (!ownsTurn && !this.drainCompletedSerial) checkCancellation(this.opts.signal)
          afterStateCommit(tx, () => this.opts.expected.clear(entry.path))
          recorded = true
        }
      )
      return recorded
    }
    const recorded = peers?.withEffectTurn
      ? await peers.withEffectTurn(remove, this.opts.signal)
      : await remove()
    if (!recorded) return false
    if (this.opts.cleanupOwner !== 'pull') await this.pending.flushCleanup()
    if (!this.drainCompletedSerial) checkCancellation(this.opts.signal)
    if (!this.opts.signal?.aborted)
      await notifyApplied(this.opts, {
        path: entry.wirePath,
        kind: 'delete',
        origin: 'remote',
        fileId: entry.fileId,
      })
    return true
  }

  /** Retire only a source named by a durable conflict verdict, after verifying its copy. */
  async dropCoveredUntracked(change: ChangeItem, path = change.path): Promise<boolean> {
    const peers = this.opts.peerPublications
    const retire = () =>
      retireConflictResidue(this.fs, this.state, path, change.file_id, this.hash, peers)
    if (!peers?.withEffectTurn) return retire()
    await this.settlement()
    return peers.withEffectTurn(retire, this.opts.signal)
  }

  /** `remove`, with something in the way reported rather than thrown. */
  private async effect(
    op: ConditionalFileOperation,
    prepared = false,
    peerAuthority?: () => Promise<boolean>
  ): Promise<boolean> {
    // A new save at a formerly absent name must not become a clean pull base
    // on retry before scanning classifies it.
    if (!prepared)
      await this.state.setMeta?.(`pull-base:${op.path}`, JSON.stringify({ base: op.expected }))
    checkCancellation(this.opts.signal)
    if (op.effect.kind !== 'remove')
      assertHostPath(this.fs, op.effect.kind === 'move' ? op.effect.to : op.path)
    if (peerAuthority && !(await peerAuthority())) return false
    return (await this.fs.conditionalFile?.(op)) ?? false
  }

  private async unclassified(path: string, sha: string): Promise<boolean> {
    if (await this.state.get(path)) return false
    const raw = await this.state.getMeta?.(`pull-base:${path}`)
    if (!raw) return false
    const saved = JSON.parse(raw) as { base: { sha: string } | null }
    return saved.base === null || saved.base.sha !== sha
  }

  private async passiveCreateAllowed(change: ChangeItem, target: string): Promise<boolean> {
    const occupant = await pathOccupant(this.fs, this.state, target, change.file_id)
    return (
      (occupant === null || occupant.fileId === change.file_id) &&
      (await this.fs.stat(target)) === null &&
      !this.opts.dirty.has(change.path) &&
      !this.opts.dirty.has(target) &&
      !this.opts.defer?.(change.path) &&
      !this.opts.defer?.(target.normalize('NFC'))
    )
  }

  private async clearPath(
    path: string,
    base: StateEntry,
    authorize = async () => {
      const current = await this.state.byFileId(base.fileId)
      return (
        current?.path === path &&
        replayAuthority(
          base.fileId,
          base,
          current,
          await pathOccupant(this.fs, this.state, path, base.fileId)
        ) &&
        !(await this.pending.refused(base.fileId, [path], base))
      )
    }
  ): Promise<boolean> {
    try {
      checkCancellation(this.opts.signal)
      return await captureRemoval(
        this.fs,
        this.state,
        base,
        async () =>
          (await authorize()) &&
          (await peerOwnershipAllowed(
            this.opts.peerPublications,
            this.state,
            [{ path }, { fileId: base.fileId }],
            {
              row: base,
            }
          )),
        undefined,
        undefined,
        base,
        this.opts.signal,
        removalCohorts.get(this)?.(),
        this.opts.peerPublications
      )
    } catch (error) {
      if (!this.inTheWay(error)) throw error
      this.opts.log?.(`pull: ${path} cannot be removed: ${(error as Error).message}`)
      return false
    }
  }

  /** A disk saying something that is not a file holds the path: the adapter's `conflict`. */
  private inTheWay(error: unknown): boolean {
    return error instanceof EngineError && error.code === 'conflict' && error.cause === undefined
  }

  /**
   * Put the file where the change says it is, with the bytes it says it holds. Everything
   * that leaves a file behind comes through here — a create, a modify, a merge, a restore,
   * a conflict copy and a move alike — because they differ only in where the bytes come
   * from and whether the file has to be carried there first.
   *
   * Answers false when the target is someone's unpushed work, when the server's bytes are
   * not what it says they are, or when the disk has something other than a file in the way:
   * the change is held instead. Answers `aside` when the target is a file this device does
   * not sync — over its cap — and nothing has synced: it is left alone, and so is the change.
   */
  async place(
    change: ChangeItem,
    sha: string,
    entry: StateEntry | null,
    fetched: Map<string, Uint8Array>,
    local: Map<string, StateEntry>,
    moveOnly = false,
    recovery?: RecoveryPlacement
  ): Promise<boolean | 'aside'> {
    const result = await this.placeFile(change, sha, entry, fetched, local, moveOnly, recovery)
    if (this.opts.cleanupOwner !== 'pull') await this.pending.flushCleanup()
    return result
  }

  private async placeFile(
    change: ChangeItem,
    sha: string,
    entry: StateEntry | null,
    fetched: Map<string, Uint8Array>,
    local: Map<string, StateEntry>,
    moveOnly: boolean,
    recovery?: RecoveryPlacement
  ): Promise<boolean | 'aside'> {
    if (await this.refusal(change, entry)) return false
    // The spelling on disk: the entry's own where it is the same path — an NFD disk keeps
    // its own decomposition of an NFC wire path — and the wire's otherwise. Case is part of
    // the path here, not folded away: a server-side rename of `Note.md` to `note.md` is a
    // rename, and a device that kept its old spelling would push it straight back.
    let target: string
    try {
      target = await resolveLocalFile(
        this.fs,
        this.state,
        change.path,
        entry?.wirePath === change.path ? entry.path : undefined,
        await this.paths(change.path)
      )
    } catch (error) {
      if (!this.inTheWay(error) && !(error instanceof AbeleError && error.code === 'path_taken'))
        throw error
      this.opts.log?.(`pull: held ${change.path}: ${(error as Error).message}`)
      return false
    }
    const from = entry === null || entry.path === target ? null : entry.path

    if (this.opts.passiveAliases && from !== null) return false
    if (!(await this.pending.authorizes(change, entry, target))) return false
    const peers = this.opts.peerPublications
    const peerAuthority = peers
      ? () => peerPullAllowed(peers, this.state, change, entry, target)
      : undefined
    if (entry && from !== null && this.opts.filter.excluded(entry.wirePath, entry.size)) {
      if (moveOnly) return false
      await this.settlement()
      // Scope is local. Detach the ledger source without touching its bytes,
      // then install the remote identity as an ordinary arrival.
      const detach = async () => {
        if (peerAuthority && !(await peerAuthority())) return false
        return transact(this.state, async (tx) => {
          const current = await tx.byFileId(entry.fileId)
          if (
            current?.path !== entry.path ||
            current.versionId !== entry.versionId ||
            (await tx.getMeta?.(`pull-write:${entry.fileId}`)) != null ||
            (await currentHeadOwners(tx)).has(entry.fileId)
          )
            return false
          checkCancellation(this.opts.signal)
          await tx.delete(entry.path)
          return true
        })
      }
      const detached = peers?.withEffectTurn
        ? await peers.withEffectTurn(detach, this.opts.signal)
        : await detach()
      return detached && this.place(change, sha, null, fetched, local)
    }

    // The first snapshot precedes the decision. A file created or edited during clear()
    // must not become the new baseline merely because the download has not begun yet.
    const firstTarget = await this.fs.stat(target)
    const fromStat = () => (from === null || recovery?.recreatedSource ? null : this.fs.stat(from))
    const beforeFrom = await fromStat()
    const edited = () =>
      !recovery?.preservedTarget &&
      !recovery?.recreatedSource &&
      entry !== null &&
      this.edited(entry, target)
    if (
      moveOnly &&
      (!this.fs.conditionalFile ||
        entry?.sha !== sha ||
        beforeFrom === null ||
        firstTarget !== null)
    )
      return false
    // A durable stage is authorized by this exact version and unchanged ledger base.
    // Recover it before ordinary clearance: a crash may already have moved the old name.
    const pending = await this.pending.matching(change, entry)
    if (pending && pending.target !== target) {
      this.opts.log?.(
        `pull: held ${change.path}: pending physical write path changed; review required`
      )
      return false
    }
    if (pending) {
      const occupant = await pathOccupant(this.fs, this.state, target, change.file_id)
      if (!replayAuthority(change.file_id, pending.base, entry, occupant)) return false
      // Only adoption can settle an interrupted same-content rename whose
      // source is gone. Keep its exact intent while ownership is uncertain.
      if (this.opts.peerPublications && isUnreceiptedMove(pending) && firstTarget !== null)
        return false
    }
    const recoveringAbsence =
      pending !== null && from !== null && beforeFrom === null && firstTarget === null
    if (pending?.stageId) {
      // A saved private stage cannot be replaced by a fresh buffered write or
      // by equal-byte adoption. Nor does it prove that a present source is still
      // the original object: it may have been removed/recreated during downtime.
      if (!this.fs.reopenStage) return false
      const hold = async () => {
        await this.settlement()
        const stage = await this.fs.reopenStage!(pending.stageId!)
        if (stage.offset === change.size) {
          try {
            await stage.seal({ sha, size: change.size! })
          } catch (error) {
            if (!(error instanceof EngineError) || error.code !== 'conflict') throw error
            // Holding is not publication. A host may be unable to verify old
            // private bytes; keep the exact intent and unsealed evidence as-is,
            // outside the verified-stage retention/eviction policy.
            this.opts.log?.(`pull: holding ${target}: ${error.message}`)
            return false
          }
          await this.pending.retain(change.file_id, this.opts.heldStageLimits, this.opts.log)
        }
        this.opts.log?.(`pull: holding ${target}: pending stage lacks source publication authority`)
        return false
      }
      if (pending.target !== target || pending.from !== from) return false
      if (
        !peers &&
        from !== null &&
        entry !== null &&
        pending.seq !== undefined &&
        pending.sourceIdentity === undefined &&
        this.fs.pathKey !== undefined &&
        this.fs.pathKey(from) === this.fs.pathKey(target) &&
        caseKey(from) === caseKey(target) &&
        (await provenUninstalled(this.fs, pending))
      ) {
        const current = await this.proof(from, entry)
        if (current?.sha === entry.sha && current.size === entry.size) {
          // Reopening a stage cannot tell which spelling reached disk.
          // Only retire it when the listing still shows the source spelling.
          for await (const file of this.fs.list()) {
            checkCancellation(this.opts.signal)
            if (file.path !== from) continue
            await this.pending.retireDecision(change)
            return false
          }
        }
      }
      if (
        from !== null &&
        beforeFrom !== null &&
        (!pending.sourceIdentity || (await this.fs.fileIdentity?.(from)) !== pending.sourceIdentity)
      ) {
        if (entry !== null)
          await this.state.setMeta?.(
            sourceRecreationKey(entry.fileId),
            JSON.stringify({ base: entry, target })
          )
        return hold()
      }
      if (
        !peers &&
        from === null &&
        entry !== null &&
        pending.sourceIdentity !== undefined &&
        firstTarget !== null &&
        (await this.replacementIdentity(target, pending.sourceIdentity)) !== null &&
        (await provenUninstalled(this.fs, pending))
      ) {
        // The private stage was prepared against a different object. Start
        // again through ordinary placement, which rechecks the public bytes.
        await this.pending.retireInPlaceUpdate(change.file_id)
        return false
      }
      if (!this.client.openVersion) return hold()
      return this.streamPlace(
        change,
        sha,
        entry,
        target,
        from,
        firstTarget,
        beforeFrom,
        local,
        recovery
      )
    }
    if (
      !recovery?.preservedTarget &&
      pending?.sourceIdentity !== undefined &&
      entry !== null &&
      from !== null &&
      beforeFrom === null &&
      firstTarget !== null
    ) {
      const object = await this.replacementIdentity(target, pending.sourceIdentity)
      if (object !== null) {
        // A withdrawn or unreadable version gives no reason to move the obstruction.
        const incoming = await this.bytesOf(sha, fetched, local, change.size ?? undefined)
        if (incoming === null) return false
        const proof = await this.proof(target, entry)
        if (!proof || proof.size !== firstTarget.size) return false
        const preserve = async () => {
          const current = await this.state.byFileId(change.file_id)
          if (
            (peerAuthority && !(await peerAuthority())) ||
            !(await this.pending.matching(change, current)) ||
            !replayAuthority(
              change.file_id,
              entry,
              current,
              await pathOccupant(this.fs, this.state, target, change.file_id)
            ) ||
            (await fromStat()) !== null
          )
            return null
          return moveToCopy(
            this.client,
            this.fs,
            this.opts.filter,
            {
              path: target,
              label: 'local ',
              content: { ...proof, mtime: firstTarget.mtime, identity: object },
            },
            async (copy) => assertHostPath(this.fs, copy),
            async (copy) =>
              !(await pathOccupant(this.fs, this.state, copy, change.file_id)) &&
              (await peerOwnershipAllowed(peers, this.state, [{ path: copy }], { row: null }))
          )
        }
        try {
          await this.settlement()
          const copy = peers?.withEffectTurn
            ? await peers.withEffectTurn(preserve, this.opts.signal)
            : await preserve()
          if (!copy) return false
          this.opts.log?.(`pull: preserved recreated move destination as ${copy}`)
          return this.place(
            change,
            sha,
            entry,
            new Map(fetched).set(sha, incoming),
            local,
            moveOnly
          )
        } catch (error) {
          if (!(error instanceof ConflictCopyError) && !this.inTheWay(error)) throw error
          this.opts.log?.(`pull: holding ${target}: ${(error as Error).message}`)
          return false
        }
      }
    }
    if (entry !== null && (await edited())) {
      // A recreated source still needs its original ledger so scan can classify
      // the offline move and the independent create. Do not split that evidence.
      if (
        change.op !== 'move' ||
        moveOnly ||
        (await sourceRecreation(this.state, entry)) !== null ||
        from === null ||
        pending !== null ||
        (await this.fs.stat(entry.path)) === null
      )
        return false
      // The old path now holds unsent user bytes. Split it from the moved
      // identity: leave the physical file for the next scan to publish, while
      // the remote identity can be placed at its new path from verified bytes.
      await this.state.delete(entry.path)
      return this.place(change, sha, null, fetched, local)
    }
    const movedBasePossible =
      pending !== null &&
      !pending.stageId &&
      entry !== null &&
      from !== null &&
      pending.from === from &&
      beforeFrom === null &&
      firstTarget !== null &&
      (!this.fs.fileIdentity ||
        (!peers && pending.sourceIdentity === undefined) ||
        (pending.sourceIdentity !== undefined &&
          (await this.fs.fileIdentity(target)) === pending.sourceIdentity))
    const movedBaseFingerprint = movedBasePossible ? await this.proof(target, entry!) : null
    const movedBaseCandidate =
      movedBasePossible &&
      movedBaseFingerprint?.sha === entry?.sha &&
      movedBaseFingerprint?.size === firstTarget?.size
    const movedBaseAfter = movedBaseCandidate ? await this.fs.stat(target) : null
    const movedBase = movedBaseCandidate && sameStat(firstTarget, movedBaseAfter)
    const movedBaseVerified =
      movedBase && sameIndexedStat(firstTarget, movedBaseAfter) ? firstTarget : null
    if (recovery?.preservedTarget && !sameIndexedStat(firstTarget, recovery.preservedTarget))
      return false
    const state =
      movedBase || recovery?.preservedTarget
        ? { free: firstTarget }
        : await this.clear(target, from, change, sha, firstTarget)
    if (state === 'held') return false
    if (state === 'aside') {
      await this.settlement()
      this.opts.log?.(
        `pull: passing over ${change.path}: the file here is one this device does not sync`
      )
      await this.opts.onAside?.(target, change.path)
      return 'aside'
    }

    if (typeof state === 'object' && 'have' in state) {
      // edited() observed the old base earlier. If clear() now sees different
      // bytes equal to this feed version, a save landed between the probes.
      // It must not become an intermediate clean base for the next page.
      if (entry === null || entry.sha !== sha) return false
      // An unsynced local file at the target already holds these bytes — a device syncing
      // over a copy of the vault it was given. Adopt it rather than write it again, as it
      // lies: its own size and mtime, the stat its bytes were just hashed under, so filing it
      // does not read and hash it a second time.
      const withTurn = from === null ? undefined : peers?.withEffectTurn?.bind(peers)
      const adopt = async () => {
        if (
          withTurn &&
          (!(await peerPullAllowed(peers!, this.state, change, entry, target)) ||
            !sameIndexedStat(state.have, await this.fs.stat(target)))
        )
          return false
        if (from !== null && !(await this.clearPath(from, entry))) return false
        return this.remember(
          change,
          sha,
          target,
          state.have,
          from,
          entry,
          null,
          undefined,
          state.verified,
          withTurn !== undefined
        )
      }
      if (!withTurn) return adopt()
      await this.settlement()
      const remembered = await withTurn(adopt, this.opts.signal)
      if (remembered) await this.notifyInstalled(change, from)
      return remembered
    }

    // The bytes before anything on the disk moves: a server whose blob is not what it says
    // leaves the file where it was, and the change is held with the reason in the log.
    const beforeTarget = state.free
    assertHostPath(this.fs, target)
    if (!state.removed && !sameStat(firstTarget, beforeTarget)) return false
    const streaming =
      !moveOnly &&
      this.fs.beginAtomicWrite &&
      this.fs.reopenStage &&
      this.client.openVersion &&
      change.size !== null
    // Local bytes still need a safe publisher. Stage-only hosts must keep the
    // stage path even when a small copy can be read without a remote transfer.
    let bytes =
      streaming && this.fs.conditionalFile
        ? await this.smallLocalBytes(sha, local, change.size ?? undefined)
        : null
    // Hosts with conditional buffered publication do not need a recoverable stage
    // for a body bounded to one chunk. Read immutable versions through the same
    // bounded source API; never turn this into an unbounded getBlob call.
    const bufferVersion =
      streaming &&
      this.bufferedLimit > 0 &&
      change.size! <= this.bufferedLimit &&
      this.fs.conditionalFile !== undefined
    if (streaming && bytes === null && !bufferVersion) {
      return this.streamPlace(
        change,
        sha,
        entry,
        target,
        from,
        beforeTarget,
        beforeFrom,
        local,
        recovery
      )
    }
    // One acknowledged preparation contains the exact base and installation
    // receipt. A move still has separate source/destination effect boundaries.
    const receipt = crypto.randomUUID()
    const prepareBuffered = async () => {
      if (from === null)
        await transact(this.state, async (tx) => {
          await tx.setMeta?.(`pull-base:${target}`, JSON.stringify({ base: entry }))
          await this.pending
            .inTransaction(tx)
            .prepare(
              change,
              entry,
              target,
              from,
              undefined,
              receipt,
              entry ? ((await this.fs.fileIdentity?.(target)) ?? undefined) : undefined,
              undefined,
              peers?.reconciliationOwner
            )
        })
      else await this.state.setMeta?.(`pull-base:${target}`, JSON.stringify({ base: entry }))
    }
    const useTurn = peers?.withEffectTurn !== undefined
    if (!useTurn) await prepareBuffered()
    if (bytes === null && bufferVersion) {
      bytes = await this.smallBytes(
        await this.client.openVersion!(
          change.file_id,
          change.version_id,
          { sha, size: change.size! },
          this.opts.signal
        ),
        sha,
        change.size!
      )
      if (bytes === null) {
        this.disbelieve(sha)
        return false
      }
    }
    if (entry === null || entry.sha !== sha || (firstTarget === null && beforeFrom === null)) {
      bytes ??= await this.bytesOf(sha, fetched, local, change.size ?? undefined)
      if (bytes === null) return false
    }
    if (this.opts.validatePreparedHead && !(await this.opts.validatePreparedHead())) return false
    if (!sameStat(beforeTarget, await this.fs.stat(target))) return false
    if (from !== null && !sameStat(beforeFrom, await fromStat())) return false
    // Even a same-size, same-mtime write while the download was in flight is local work.
    if (await edited()) return false

    const install = async () => {
      if ((await this.opts.validatePreparedAuthority?.(change.file_id)) === false) return false
      if (useTurn) {
        if (
          !(await peerAuthority?.()) ||
          !sameStat(beforeTarget, await this.fs.stat(target)) ||
          (from !== null && !sameStat(beforeFrom, await fromStat())) ||
          !replayAuthority(
            change.file_id,
            entry,
            await this.state.byFileId(change.file_id),
            await pathOccupant(this.fs, this.state, target, change.file_id)
          )
        )
          return false
        await prepareBuffered()
        if (from === null && (await this.pending.receiptId(change)) !== receipt) return false
      }
      // What the file will be once this is done: as it was, or exactly what gets written.
      let wrote: { size: number; mtime: number }
      let placed: FileInfo | null = null
      let moveCompleted = pending?.moveCompleted
      let moved = movedBase
      let sourceIdentity = movedBase ? pending?.sourceIdentity : undefined
      const refuse = async (writeRefused = false): Promise<false> => {
        if (
          !writeRefused &&
          moved &&
          sourceIdentity !== undefined &&
          (await this.fs.stat(target)) !== null &&
          (await this.fs.fileIdentity?.(target)) !== sourceIdentity
        )
          return false
        if (
          useTurn &&
          moved &&
          entry !== null &&
          from !== null &&
          sourceIdentity !== undefined &&
          (await this.findRecreatedSource(change, entry, from, target, sourceIdentity))
        )
          await this.state.setMeta?.(
            sourceRecreationKey(change.file_id),
            JSON.stringify({ base: entry, target })
          )
        if (!moveCompleted || (from !== null && (await fromStat()) !== null))
          await this.pending.clear(
            change.file_id,
            !!this.opts.peerPublications?.reconciliationOwner
          )
        return false
      }
      checkCancellation(this.opts.signal)
      try {
        if (from !== null && (await fromStat()) !== null) {
          sourceIdentity = (await this.fs.fileIdentity?.(from)) ?? undefined
          if (this.fs.fileIdentity && sourceIdentity === undefined) return refuse()
          await this.pending.prepare(
            change,
            entry,
            target,
            from,
            undefined,
            undefined,
            sourceIdentity,
            undefined,
            peers?.reconciliationOwner
          )
          if (
            !sameStat(beforeFrom, await fromStat()) ||
            !sameStat(beforeTarget, await this.fs.stat(target)) ||
            (await edited())
          ) {
            await this.pending.clear(
              change.file_id,
              !!this.opts.peerPublications?.reconciliationOwner
            )
            return false
          }
          if (
            entry === null ||
            !(await this.effect(
              {
                path: from,
                expected: {
                  ...entry,
                  ...(sourceIdentity === undefined ? {} : { identity: sourceIdentity }),
                },
                effect: { kind: 'move', to: target },
              },
              false,
              peerAuthority
            ))
          ) {
            if (useTurn)
              await this.pending.clear(
                change.file_id,
                !!this.opts.peerPublications?.reconciliationOwner
              )
            return false
          }
          moved = true
          moveCompleted = true
          if (!(await this.pending.markMoveCompleted(change, entry))) return false
        }
        // A host move can yield while an editor saves at the destination, including
        // when the remote version carries the old bytes and no replacement is planned.
        if (await edited()) return refuse()
        if (
          sourceIdentity !== undefined &&
          (await this.fs.fileIdentity?.(target)) !== sourceIdentity
        )
          return refuse()
        const have = await this.fs.stat(target)
        if (this.opts.passiveAliases && have !== null) return refuse()
        if (recoveringAbsence && (have !== null || (await fromStat()) !== null)) return false
        const current =
          !recovery?.preservedTarget &&
          entry !== null &&
          entry.sha === sha &&
          have !== null &&
          have.size === entry.size &&
          have.mtime === entry.mtime
        if (current) {
          wrote = { size: entry.size, mtime: entry.mtime }
          placed = movedBaseVerified
        } else {
          if (moveOnly) return useTurn ? refuse() : false
          if (useTurn && bytes === null) return refuse()
          bytes ??= await this.bytesOf(sha, fetched, local)
          if (bytes === null) return false
          // The fallback above can await a download too, after a move. A newly
          // created or edited target belongs to the user, not to this old plan.
          // Saving intent is awaited too; a local edit made during it is not ours to overwrite.
          if (!sameStat(have, await this.fs.stat(target)) || (await edited())) return refuse()
          await this.recheckTarget(change.path, target)
          if (from !== null)
            await this.pending.prepare(
              change,
              entry,
              target,
              from,
              undefined,
              receipt,
              sourceIdentity,
              moveCompleted,
              peers?.reconciliationOwner
            )
          if (recovery?.ensureCopy) await recovery.ensureCopy()
          this.opts.expected.expect(target, sha)
          if (
            !(await this.effect(
              {
                path: target,
                expected:
                  recovery?.preservedTarget ??
                  (have === null
                    ? null
                    : {
                        size: have.size,
                        mtime: have.mtime,
                        sha: entry?.sha ?? sha,
                        ...(sourceIdentity === undefined ? {} : { identity: sourceIdentity }),
                      }),
                effect: { kind: 'write', bytes, mtime: change.mtime ?? 0, receipt },
              },
              from === null,
              this.opts.passiveAliases
                ? async () =>
                    (!peerAuthority || (await peerAuthority())) &&
                    (await this.passiveCreateAllowed(change, target))
                : peerAuthority
            ))
          ) {
            this.opts.expected.clear(target)
            return useTurn ? refuse(true) : false
          }
          wrote = { size: bytes.length, mtime: change.mtime ?? 0 }
          placed = await this.fs.stat(target)
        }
      } catch (error) {
        // Operational failure can follow installation (for example its durability
        // barrier). Preserve intent/evidence until recovery establishes the outcome.
        this.opts.expected.clear(target)
        if (!this.inTheWay(error)) throw error
        this.opts.log?.(`pull: ${target} cannot be written: ${(error as Error).message}`)
        return refuse()
      }
      return this.remember(
        change,
        sha,
        target,
        wrote,
        from,
        entry,
        null,
        undefined,
        placed,
        useTurn
      )
    }
    if (useTurn) {
      // Preserve the placement wave's settlement order before joining the host queue.
      await this.settlement()
      const installed = await peers.withEffectTurn!(install, this.opts.signal)
      if (installed) await this.notifyInstalled(change, from)
      return installed
    }
    return install()
  }

  /** Hand an unchanged moved object and a recreated source to the scanner. */
  private async findRecreatedSource(
    change: ChangeItem,
    entry: StateEntry,
    from: string,
    target: string,
    identity: string
  ): Promise<boolean> {
    const peers = this.opts.peerPublications
    if (!peers || !(await peerPullAllowed(peers, this.state, change, entry, target))) return false
    return (
      (await this.fs.stat(from)) !== null &&
      (await this.fs.fileIdentity?.(from)) !== identity &&
      (await this.fs.fileIdentity?.(target)) === identity &&
      (await this.proof(target, entry))?.sha === entry.sha &&
      (await this.fs.fileIdentity?.(target)) === identity
    )
  }

  private async replacementIdentity(
    target: string,
    sourceIdentity: string | undefined
  ): Promise<string | null> {
    if (sourceIdentity === undefined) return null
    const identity = await this.fs.fileIdentity?.(target)
    return identity != null && identity !== sourceIdentity ? identity : null
  }

  private async streamPlace(
    change: ChangeItem,
    sha: string,
    entry: StateEntry | null,
    target: string,
    from: string | null,
    beforeTarget: FileInfo | null,
    beforeFrom: FileInfo | null,
    local: Map<string, StateEntry>,
    recovery?: RecoveryPlacement
  ): Promise<boolean> {
    const identity = { sha, size: change.size! }
    const pending = await this.pending.matching(change, entry)
    const peers = this.opts.peerPublications
    const withTurn = peers?.withEffectTurn?.bind(peers)
    const sourceIdentity =
      pending?.sourceIdentity ??
      (pending === null && (from !== null || (entry !== null && beforeTarget !== null))
        ? ((await this.fs.fileIdentity?.(from ?? target)) ?? undefined)
        : undefined)
    // Persist authority from the ledger, never a fresh read that could already
    // contain an edit made after our inspection and before stage allocation.
    const base =
      recovery?.preservedTarget ??
      (entry !== null && (beforeTarget !== null || beforeFrom !== null)
        ? { sha: entry.sha, size: entry.size, mtime: entry.mtime }
        : null)
    const privateStage = withTurn !== undefined && pending === null
    if (!privateStage) {
      await this.state.setMeta?.(`pull-base:${target}`, JSON.stringify({ base }))
      if (!pending?.stageId)
        await this.pending.prepare(
          change,
          entry,
          target,
          from,
          undefined,
          undefined,
          sourceIdentity,
          pending?.moveCompleted,
          peers?.reconciliationOwner
        )
    }
    const privateBase =
      privateStage && from === null && entry?.path === target && sourceIdentity !== undefined
        ? JSON.stringify({
            fileId: entry.fileId,
            path: entry.path,
            versionId: entry.versionId,
            sourceIdentity,
          })
        : '1'
    const recordStage = (id: string) =>
      privateStage
        ? this.state.setMeta?.('pull-private:' + id, privateBase)
        : this.pending.prepare(
            change,
            entry,
            target,
            from,
            id,
            undefined,
            sourceIdentity,
            pending?.moveCompleted,
            peers?.reconciliationOwner
          )
    const allocate = () =>
      this.fs.beginAtomicWrite!(target, change.mtime ?? 0, base, async (id) => {
        await recordStage(id)
      })
    let stage: AtomicStage
    if (pending?.stageId !== undefined && entry !== null && base === null) {
      // Recovery can preserve an edit at either end of a move or at an
      // in-place destination. A stage prepared against that object cannot
      // install into the now-empty path.
      // Allocation publishes the replacement and transfers the old stage to cleanup.
      stage = await allocate()
    } else if (pending?.stageId !== undefined) {
      try {
        stage = await this.fs.reopenStage!(pending.stageId)
      } catch (error) {
        if (!stageMissing(error)) throw error
        // Intent is durable before allocation. Another participant can crash in
        // that interval, leaving an id with no stage. Reallocate under the same
        // exact version/base/source authority, never adopt public bytes or switch
        // to a buffered write. Conditional commit still checks the original base.
        stage = await allocate()
      }
    } else stage = await allocate()
    if (stage.id !== pending?.stageId) await recordStage(stage.id)
    let sealed = false
    let claimed = false
    let moved = false
    try {
      const source =
        // A complete stage is authenticated again by seal; it needs no remote
        // handle, including after a crash between seal and refusal recording.
        stage.offset === identity.size
          ? {
              size: identity.size,
              read: async () => {
                throw new Error('complete stage requested bytes')
              },
              assertUnchanged: async () => {},
              close: async () => {},
            }
          : ((await this.localSource(sha, local, identity.size)) ??
            (await this.client.openVersion!(
              change.file_id,
              change.version_id,
              identity,
              this.opts.signal
            )))
      const beforeCommit = async () => {
        sealed = true
        await this.recheckTarget(change.path, target)
        const peerAuthority = peers
          ? () => peerPullAllowed(peers, this.state, change, entry, target)
          : undefined
        const same = privateStage ? sameIndexedStat : sameStat
        if (
          (peerAuthority && !(await peerAuthority())) ||
          (pending?.stageId !== undefined &&
            from !== null &&
            beforeFrom === null &&
            beforeTarget !== null &&
            ((peers !== undefined &&
              (pending.sourceIdentity === undefined || !this.fs.fileIdentity)) ||
              (await this.replacementIdentity(target, pending.sourceIdentity)) !== null)) ||
          !same(beforeTarget, await this.fs.stat(target)) ||
          (from === null &&
            beforeTarget !== null &&
            sourceIdentity !== undefined &&
            (await this.fs.fileIdentity?.(target)) !== sourceIdentity) ||
          !same(
            beforeFrom,
            from === null || recovery?.recreatedSource ? null : await this.fs.stat(from)
          ) ||
          (!recovery?.preservedTarget &&
            !recovery?.recreatedSource &&
            !privateStage &&
            !pending?.stageId &&
            entry !== null &&
            (await this.edited(entry, target)))
        )
          throw new EngineError('conflict', 'pull target changed during transfer')
        if (withTurn) {
          if (
            !replayAuthority(
              change.file_id,
              entry,
              await this.state.byFileId(change.file_id),
              await pathOccupant(this.fs, this.state, target, change.file_id)
            )
          )
            throw new EngineError('conflict', 'pull base changed during transfer')
          if (!privateStage && (await this.pending.stageId(change)) !== stage.id)
            throw new EngineError('conflict', 'pull stage changed during transfer')
        }
        if (privateStage) {
          await transact(this.state, async (tx) => {
            const writes = this.pending.inTransaction(tx)
            await writes.prepare(
              change,
              entry,
              target,
              from,
              stage.id,
              undefined,
              sourceIdentity,
              undefined,
              peers?.reconciliationOwner
            )
            if ((await writes.stageId(change)) !== stage.id)
              throw new EngineError('conflict', 'pull installation was refused')
            await tx.setMeta?.(`pull-base:${target}`, JSON.stringify({ base }))
            await tx.setMeta?.('pull-private:' + stage.id, null)
          })
          claimed = true
        }
        if (
          this.opts.passiveAliases &&
          (beforeTarget !== null || !(await this.passiveCreateAllowed(change, target)))
        )
          throw new EngineError('conflict', 'pull target changed before passive installation')
        if (
          from !== null &&
          beforeFrom !== null &&
          (entry === null ||
            !(await this.effect(
              {
                path: from,
                expected: {
                  ...entry,
                  ...(sourceIdentity === undefined ? {} : { identity: sourceIdentity }),
                },
                effect: { kind: 'move', to: target },
              },
              false,
              peerAuthority
            )))
        )
          throw new EngineError('conflict', 'pull source changed before move')
        moved = from !== null && beforeFrom !== null
        if (moved && !(await this.pending.markMoveCompleted(change, entry)))
          throw new EngineError('conflict', 'pull move intent changed before installation')
        if (recovery?.ensureCopy) await recovery.ensureCopy()
        this.opts.expected.expect(target, sha)
      }
      const remember = async () =>
        this.remember(
          change,
          sha,
          target,
          { size: identity.size, mtime: change.mtime ?? 0 },
          from,
          entry,
          null,
          stage,
          await this.fs.stat(target),
          withTurn !== undefined
        )
      const validatePreparedHead = this.opts.validatePreparedHead
      if (withTurn || validatePreparedHead) {
        await receiveToStage(source, stage, identity, this.budget, this.opts.signal)
        if (validatePreparedHead && !(await validatePreparedHead())) return false
      }
      if (withTurn) {
        if (privateStage && entry !== null && (await this.edited(entry, target))) return false
        await this.settlement()
        const installed = await withTurn(async () => {
          if ((await this.opts.validatePreparedAuthority?.(change.file_id)) === false) return false
          try {
            await beforeCommit()
            await stage.commit()
          } catch (error) {
            if (!this.inTheWay(error)) throw error
            const recreated =
              moved &&
              from !== null &&
              entry !== null &&
              sourceIdentity !== undefined &&
              (await this.findRecreatedSource(change, entry, from, target, sourceIdentity))
            if (moved && from !== null && (await this.fs.stat(from)) === null) {
              this.opts.expected.clear(target)
              this.opts.log?.(`pull: holding ${target}: ${(error as Error).message}`)
              return false
            }
            if (claimed) {
              await transact(this.state, async (tx) => {
                const writes = this.pending.inTransaction(tx)
                await writes.clear(change.file_id, !!peers?.reconciliationOwner)
                if ((await writes.stageId(change)) === stage.id) return
                if (recreated)
                  await tx.setMeta?.(
                    sourceRecreationKey(change.file_id),
                    JSON.stringify({ base: entry, target })
                  )
                await tx.setMeta?.(`pull-base:${target}`, null)
                // clear transferred the stage to durable cleanup. Keep the
                // private-stage finally block out of that ownership.
              })
            }
            if (!privateStage) {
              if (recreated)
                await this.state.setMeta?.(
                  sourceRecreationKey(change.file_id),
                  JSON.stringify({ base: entry, target })
                )
              await this.pending.retain(change.file_id, this.opts.heldStageLimits, this.opts.log)
            }
            this.opts.expected.clear(target)
            this.opts.log?.(`pull: holding ${target}: ${(error as Error).message}`)
            return false
          }
          const recorded = await remember()
          if (!recorded && !privateStage)
            await this.pending.retain(change.file_id, this.opts.heldStageLimits, this.opts.log)
          return recorded
        }, this.opts.signal)
        if (installed) await this.notifyInstalled(change, from)
        return installed
      }
      if (validatePreparedHead) {
        if ((await this.opts.validatePreparedAuthority?.(change.file_id)) === false) return false
        await beforeCommit()
        await stage.commit(this.opts.signal)
      } else
        await downloadToStage(source, stage, identity, this.budget, this.opts.signal, beforeCommit)
      const remembered = await remember()
      if (
        !remembered &&
        !(await this.pending.retain(change.file_id, this.opts.heldStageLimits, this.opts.log))
      )
        await stage.discard()
      return remembered
    } catch (error) {
      this.opts.expected.clear(target)
      if (privateStage) throw error
      if (!this.inTheWay(error)) throw error
      await this.settlement()
      if (moved && from !== null && (await this.fs.stat(from)) === null) {
        this.opts.log?.(`pull: holding ${target}: ${(error as Error).message}`)
        return false
      }
      if (
        from !== null &&
        entry !== null &&
        sourceIdentity &&
        (await this.fs.stat(from)) !== null &&
        (await this.fs.fileIdentity?.(from)) !== sourceIdentity
      )
        await this.state.setMeta?.(
          sourceRecreationKey(entry.fileId),
          JSON.stringify({ base: entry, target })
        )
      if (
        !sealed ||
        !(await this.pending.retain(change.file_id, this.opts.heldStageLimits, this.opts.log))
      ) {
        if ((await this.pending.stageId(change)) !== stage.id) await stage.discard()
        await this.pending.clear(change.file_id, !!this.opts.peerPublications?.reconciliationOwner)
      }
      this.opts.log?.(`pull: holding ${target}: ${(error as Error).message}`)
      return false
    } finally {
      if (privateStage && !claimed && (await this.pending.stageId(change)) !== stage.id) {
        await stage.discard()
        await this.state.setMeta?.('pull-private:' + stage.id, null)
      }
    }
  }

  /** A verified small copy fits one transfer buffer; larger copies stay streaming. */
  private async smallLocalBytes(
    sha: string,
    local: Map<string, StateEntry>,
    size?: number
  ): Promise<Uint8Array | null> {
    size ??= local.get(sha)?.size
    if (size === undefined || this.bufferedLimit === 0 || size > this.bufferedLimit) return null
    // One read both proves a copy and gives its bytes. The search holds one at a time, so it
    // takes one transfer's share of the memory.
    const source = await this.budget.run(
      () =>
        localContentSource(this.fs, sha, local, this.hash, size, this.opts.signal, {
          snapshot: true,
          chunkBytes: this.budget.maxChunkBytes,
          unreadable: (error) =>
            this.opts.log?.(`pull: local source changed during verification: ${String(error)}`),
        }),
      this.opts.signal
    )
    return (source && snapshotOf(source)) ?? null
  }

  private get bufferedLimit(): number {
    return Math.max(0, Math.min(MAX_CHUNK_BYTES, this.opts.prefetchBytes ?? MAX_CHUNK_BYTES))
  }

  async refusal(change: ChangeItem, entry: StateEntry | null) {
    const host = change.op === 'delete' ? undefined : hostPathRefusal(this.fs, change.path)
    if (host) return host
    const refusal = await this.pending.refused(
      change.file_id,
      [change.path, change.prev_path],
      entry,
      change.op !== 'delete'
    )
    if (refusal) this.opts.log?.(`pull: holding ${change.path}: ${refusal.message}`)
    return refusal
  }

  private async smallBytes(
    source: ChunkSource,
    sha: string,
    size: number
  ): Promise<Uint8Array | null> {
    let closed = false
    const close = async () => {
      if (!closed) {
        closed = true
        await source.close()
      }
    }
    try {
      if (
        !Number.isSafeInteger(size) ||
        size < 0 ||
        size > this.bufferedLimit ||
        source.size !== size
      )
        return null
      return await this.budget.run(async () => {
        const bytes = new Uint8Array(size)
        let at = 0
        for await (const chunk of chunks(
          {
            size,
            read: (offset, length, signal) => source.read(offset, length, signal),
            assertUnchanged: () => source.assertUnchanged(),
            close,
          },
          this.budget.maxChunkBytes,
          this.opts.signal
        )) {
          bytes.set(chunk, at)
          at += chunk.length
        }
        return (await this.hash(bytes)) === sha ? bytes : null
      }, this.opts.signal)
    } finally {
      await close()
    }
  }

  private async localSource(
    sha: string,
    local: Map<string, StateEntry>,
    size?: number
  ): Promise<ChunkSource | null> {
    const source = await localContentSource(this.fs, sha, local, this.hash, size, this.opts.signal)
    if (!source) return null
    const readLocal = async <T>(read: () => Promise<T>): Promise<T> => {
      try {
        return await read()
      } catch (error) {
        checkCancellation(this.opts.signal)
        if (
          (error instanceof EngineError && error.code === 'io') ||
          (error as { code?: string } | null)?.code === 'ENOENT'
        )
          throw new EngineError('conflict', 'local source became unavailable while streaming')
        throw error
      }
    }
    return {
      size: source.size,
      stamp: source.stamp,
      read: (...args) => readLocal(() => source.read(...args)),
      assertUnchanged: () => readLocal(() => source.assertUnchanged()),
      close: () => source.close(),
    }
  }

  private async recheckTarget(wire: string, target: string): Promise<void> {
    try {
      if ((await resolveLocalFile(this.fs, this.state, wire, target)) === target) return
    } catch (error) {
      if (!this.inTheWay(error) && !(error instanceof AbeleError && error.code === 'path_taken'))
        throw error
      // Inventory equivalence is not permission to write through a new alias.
    }
    throw new EngineError('conflict', `normalization collision or changed parent: ${target}`)
  }

  /**
   * Make the target ready to receive the file, or say why it cannot be.
   *
   * A synced file of another id there is one the server says has moved away or gone:
   * it is dropped, unless it holds a local edit, which is the engine's to settle first.
   * A file no state entry claims is local work nobody has pushed yet, and is never
   * written over — unless it is already byte for byte what the change carries.
   */
  private async clear(
    target: string,
    from: string | null,
    change: ChangeItem,
    sha: string,
    observed: FileInfo | null
  ): Promise<Target> {
    const occupant = await pathOccupant(this.fs, this.state, target, change.file_id)
    if (occupant !== null) {
      if (occupant.fileId === change.file_id) return { free: observed }
      // The arriving identity has no sequenced departure for its predecessor.
      // Keep that ledger row and object until its own effect can settle.
      if (this.opts.peerPublications || this.opts.passiveAliases) return 'held'
      await this.settlement()
      // Unknown hosts use conservative name equivalence. An alias may therefore
      // be a distinct public file: never evict it as an exact-path replacement.
      if (occupant.path !== target) return 'held'
      if (await this.pending.refused(occupant.fileId, [target], occupant)) return 'held'
      if (this.opts.dirty.has(occupant.wirePath) || (await this.edited(occupant))) {
        return 'held'
      }
      const intent = evictionKey(occupant.fileId)
      const raw = JSON.stringify(occupant)
      const durableIntent = !!(this.state.getMeta && this.state.setMeta)
      // Restoring an earlier capture retires its eviction marker. Finish that
      // rollback before publishing an identical marker for this attempt.
      if ((await this.state.getMeta?.(intent)) != null)
        await recoverRemovals(this.fs, this.state, { signal: this.opts.signal }, occupant.path)
      await this.state.setMeta?.(intent, raw)
      if (!(await this.clearPath(occupant.path, occupant))) return 'held'
      let recorded = false
      await commitAppliedSettlement(
        this.state,
        async () => ({ reached: await this.state.getCursor(), firstUnresolved: null }),
        async (tx) => {
          // Metadata-less stores still settle the captured live baseline under
          // the same owner/refusal/absence checks. There is no durable intent to
          // compare on that compatibility path.
          if (durableIntent && (await tx.getMeta?.(intent)) !== raw) return
          const current = await tx.byFileId(occupant.fileId)
          if (
            !replayAuthority(
              occupant.fileId,
              occupant,
              current,
              await pathOccupant(this.fs, tx, target, occupant.fileId)
            ) ||
            current === null ||
            !(['path', 'wirePath', 'fileId', 'versionId', 'sha', 'size', 'mtime'] as const).every(
              (field) => current[field] === occupant[field]
            ) ||
            (await new PendingPullWrites(tx, this.fs, this.sequenceKnown, this.client).refused(
              occupant.fileId,
              [target],
              occupant
            )) ||
            (await this.fs.stat(occupant.path)) !== null
          )
            return
          await tx.delete(occupant.path)
          await tx.setMeta?.(intent, null)
          await commitRemoval(tx, occupant, this.fs)
          if (!this.drainCompletedSerial) checkCancellation(this.opts.signal)
          afterStateCommit(tx, () => this.opts.expected.clear(occupant.path))
          recorded = true
        }
      )
      if (!recorded) return 'held'
      // Our removal authorizes only an absent target. A file saved while the ledger
      // deletion awaited belongs to the user; it must not become our new baseline.
      return { free: null, removed: true }
    }
    const there = observed
    // A case-only rename on a case-insensitive disk: what a `stat` finds at the target is the
    // very file being renamed, seen through its other spelling. Only the disk can say — on a
    // case-sensitive one those two names are two files, and the second is somebody's unsynced
    // work, which falls through below and is held rather than renamed over.
    if (from !== null && there !== null && caseKey(from) === caseKey(target)) {
      const source = await this.fs.stat(from)
      if (source !== null && source.size === there.size && source.mtime === there.mtime) {
        return { free: there }
      }
    }
    if (there === null) return { free: null }
    // A local file this device does not sync — over its cap — is neither sent nor written
    // over: held, the change would stand in the cursor's way for good.
    if (this.opts.filter.excluded(change.path, there.size)) return 'aside'
    try {
      if (await this.unclassified(target, sha)) return 'held'
      const found = await pullFingerprintFile(this.fs, target, { sha, size: there.size }, this.hash)
      if (found.sha !== sha || found.size !== there.size) return 'held'
      const after = await this.fs.stat(target)
      if (!sameStat(there, after)) return 'held'
      return { have: there, verified: sameIndexedStat(there, after) ? there : null }
    } catch {
      // It was there a moment ago and cannot be read now: leave it to the next pull.
      return 'held'
    }
  }

  /**
   * Record what is now on disk. The size and mtime are the disk's own: when the bytes were
   * written they are the change's, and when the file was left where it was they are what
   * it still has — either way the next scan compares them against a `stat` and finds them.
   * If a later identity differs from the verified observation, keep ctime unset so
   * reconciliation can check the file again without another content read here.
   */
  private async remember(
    change: ChangeItem,
    sha: string,
    target: string,
    wrote: { size: number; mtime: number },
    from: string | null,
    base: StateEntry | null,
    freshReplacement: StateEntry | null = null,
    liveStage?: AtomicStage,
    verifiedObservation: FileInfo | null = null,
    underTurn = false,
    allowPoint = false,
    turnGeneration?: string | null,
    directoryImage?: string | null
  ): Promise<boolean> {
    if (!underTurn) {
      const peers = this.opts.peerPublications
      const object = peers?.withEffectTurn ? await this.fs.fileIdentity?.(target) : undefined
      await this.settlement()
      if (!this.drainCompletedSerial) checkCancellation(this.opts.signal)
      if (peers?.withEffectTurn) {
        const recorded = await peers.withEffectTurn(async () => {
          let generation: string | null | undefined
          const observeGeneration =
            allowPoint && this.state[POINT_SETTLEMENT] && peers.pointSettlementKeys
              ? (observed: string | null) => {
                  generation = observed
                }
              : undefined
          if (!(await peerPullAllowed(peers, this.state, change, base, target, observeGeneration)))
            return false
          const current = await this.fs.stat(target)
          if (
            current === null ||
            current.size !== wrote.size ||
            current.mtime !== wrote.mtime ||
            (object !== undefined && (await this.fs.fileIdentity?.(target)) !== object) ||
            (verifiedObservation !== null && !sameIndexedStat(verifiedObservation, current))
          )
            return false
          return this.remember(
            change,
            sha,
            target,
            wrote,
            from,
            base,
            freshReplacement,
            liveStage,
            verifiedObservation,
            true,
            allowPoint,
            generation,
            directoryImage
          )
        }, this.opts.signal)
        if (recorded) await this.notifyInstalled(change, from)
        return recorded
      }
    }
    if ((await this.opts.validatePreparedAuthority?.(change.file_id)) === false) return false
    const have =
      verifiedObservation?.size === wrote.size && verifiedObservation.mtime === wrote.mtime
        ? verifiedObservation
        : wrote
    const ctime = await ctimeOfVerifiedIdentity(this.fs, target, verifiedObservation, have)
    const entry: StateEntry = {
      path: target,
      wirePath: change.path,
      fileId: change.file_id,
      versionId: change.version_id,
      sha,
      size: have.size,
      mtime: have.mtime,
      ctime,
    }
    const peers = this.opts.peerPublications
    const point = this.state[POINT_SETTLEMENT]
    const eligible =
      allowPoint &&
      point &&
      this.sequenceKnown &&
      Number.isSafeInteger(change.seq) &&
      change.seq > 0 &&
      change.op === 'create' &&
      change.prev_path === null &&
      base === null &&
      from === null &&
      freshReplacement === null &&
      liveStage === undefined &&
      (!peers || (underTurn && turnGeneration !== undefined && peers.pointSettlementKeys))
    const extra =
      eligible && peers?.pointSettlementKeys
        ? await peers.pointSettlementKeys(entry, turnGeneration!)
        : undefined
    const fast = eligible && extra !== null
    const stageId = fast ? undefined : await this.pending.stageId(change)
    const receiptId = fast ? undefined : await this.pending.receiptId(change)
    let recorded = false
    const publish = async (tx: StateStore) => {
      if (
        (!underTurn &&
          this.opts.peerPublications &&
          !(await peerPullAllowed(this.opts.peerPublications, tx, change, base, target))) ||
        !(await new PendingPullWrites(tx, this.fs, this.sequenceKnown, this.client).authorizes(
          change,
          base,
          target
        ))
      )
        return
      const current = await tx.byFileId(change.file_id)
      if (this.sequenceKnown && (await olderPull(tx, change, current))) return
      let occupant = await pathOccupant(this.fs, tx, target, change.file_id)
      // Only a fresh authoritative snapshot may replace a verified equal
      // occupant. Saved intents cannot take this branch, even with equal bytes.
      if (occupant !== null && occupant.fileId !== change.file_id && freshReplacement !== null) {
        if (this.opts.passiveAliases) return
        if (
          occupant.path !== target ||
          !replayAuthority(change.file_id, base, current, null) ||
          !(['path', 'wirePath', 'fileId', 'versionId', 'sha', 'size', 'mtime'] as const).every(
            (field) => occupant![field] === freshReplacement[field]
          )
        )
          return
        await tx.delete(occupant.path)
        occupant = await pathOccupant(this.fs, tx, target, change.file_id)
      }
      if (!replayAuthority(change.file_id, base, current, occupant)) return
      if (from !== null) {
        await tx.delete(from)
        if (base) await commitRemoval(tx, base, this.fs)
      }
      await tx.put(entry)
      if (this.sequenceKnown) {
        await recordPull(tx, change)
        await publishPeerSettlement(this.opts.peerPublications, tx, entry, change, {
          status: 'published',
          from: from ?? undefined,
          stageId,
          receiptId,
        })
      } else await tx.setMeta?.(pullHistoryKey(change.file_id), null)
      await tx.setMeta?.(scanHintKey(target), null)
      await tx.setMeta?.(`pull-base:${target}`, null)
      if (from !== null) await tx.setMeta?.(scanHintKey(from), null)
      if (stageId === undefined && receiptId === undefined)
        await this.pending
          .inTransaction(tx)
          .clear(change.file_id, !!this.opts.peerPublications?.reconciliationOwner)
      else await this.pending.publishCleanup(tx, change, underTurn)
      if (!underTurn && !this.drainCompletedSerial) checkCancellation(this.opts.signal)
      recorded = true
    }
    if (fast) {
      checkCancellation(this.opts.signal)
      if (hostPathRefusal(this.fs, target) || this.client.pathRefusal?.(change.path))
        throw new PointSettlementDeclined()
      const result = await point.call(
        this.state,
        {
          entry,
          absentMetadata: [
            pullWriteKey(change.file_id),
            pullHistoryKey(change.file_id),
            DEFERRED_KEY,
            SETTLEMENT_INDEX_ROOT,
            'held-restore-paths',
            ...(extra?.absentMetadata ?? []),
          ],
          metadata: [GENERATION_KEY, DIRECTORY_STATE_KEY, ...(extra?.metadata ?? [])],
        },
        async (tx) => {
          if (
            ((await tx.getMeta?.(DIRECTORY_STATE_KEY)) ?? null) !== directoryImage ||
            (await hasStoredDirectoryRefusals(tx))
          )
            throw new PointSettlementDeclined()
          if (turnGeneration !== undefined && (await generationOf(tx)) !== turnGeneration)
            throw new PointSettlementDeclined()
          await commitScopedSettlement(
            tx,
            async (scope) => ({ reached: await scope.getCursor(), firstUnresolved: null }),
            async (scope) => {
              await publish(scope)
              if (!recorded) throw new PointSettlementDeclined()
            }
          )
          checkCancellation(this.opts.signal)
        }
      )
      if (!result.committed) throw new PointSettlementDeclined()
    } else {
      await commitAppliedSettlement(
        this.state,
        async () => ({ reached: await this.state.getCursor(), firstUnresolved: null }),
        publish
      )
    }
    if (!recorded) return false
    const pageOwner = this.shared ?? this
    if (from !== null) pageOwner.invalidatePageFolder(from)
    if (change.op === 'create') pageOwner.rememberPageInstallation(target)
    if (stageId !== undefined || receiptId !== undefined)
      await this.pending.settled(change, async (id) => {
        if (liveStage?.id === id) await liveStage.discard()
        else await discardPullStage(this.fs, id)
      })
    if (!underTurn && !this.drainCompletedSerial) checkCancellation(this.opts.signal)
    if (!underTurn) await this.notifyInstalled(change, from)
    return true
  }

  private async notifyInstalled(change: ChangeItem, from: string | null): Promise<void> {
    const source = change.prev_path ?? (from === null ? undefined : from.normalize('NFC'))
    if (!this.opts.signal?.aborted)
      await notifyApplied(this.opts, {
        path: change.path,
        kind: source !== undefined && source !== change.path ? 'move' : 'upsert',
        ...(source !== undefined && source !== change.path ? { from: source } : {}),
        origin: 'remote',
        fileId: change.file_id,
      })
  }

  /** The bytes for a sha: prefetched, a local file that still holds them, or the server. */
  private async bytesOf(
    sha: string,
    fetched: Map<string, Uint8Array>,
    local: Map<string, StateEntry>,
    size?: number
  ): Promise<Uint8Array | null> {
    const ready = fetched.get(sha)
    if (ready !== undefined) return ready
    if (this.lying.has(sha)) return null
    const bytes = await bytesFor(
      this.client,
      this.fs,
      sha,
      local,
      this.hash,
      size,
      this.opts.signal
    )
    if (bytes === null) this.disbelieve(sha)
    return bytes
  }

  /** The server answered a sha with other bytes: said once, and nothing of it written. */
  disbelieve(sha: string): void {
    if (this.lying.has(sha)) return
    this.lying.add(sha)
    this.opts.log?.(
      `pull: the server's bytes for ${sha} do not hash to it; holding what needs them`
    )
  }
}
