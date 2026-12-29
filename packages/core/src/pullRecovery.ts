import { readCurrentHeads, type CurrentHeadClient } from './currentHeadInventory.js'
import { ConflictCopyError, keepCopy, moveToCopy } from './conflictCopy.js'
import { readStaged, touchesDeferred } from './defer.js'
import { provenUninstalled, stageMissing } from './pullStages.js'
import {
  currentHeadOwners,
  journalRecoveryRestrictions,
  passiveHandoff,
  reconciliationById,
  reconciliationByPath,
  saveCurrentHeadOwners,
  writeReconciliation,
  type ReconciliationRecord,
} from './pullReconciliation.js'
import {
  AbeleError,
  caseKey,
  kindOf,
  normalisePath,
  validatePath,
  type ChangeItem,
} from '@abele/sync-protocol'
import { ExpectedWrites } from './echo.js'
import { ExternalStateError } from './external/state.js'
import { sha256 } from './hash.js'
import {
  changedUnderRead,
  freshFingerprintFile,
  proveAgain,
  type FileInfo,
  type FileSystem,
} from './fs.js'
import type { EngineClient } from './engineClient.js'
import { PullPlacer } from './pullPlace.js'
import type { StateEntry, StateStore } from './state.js'
import { checkCancellation, SyncCancelled } from './cancellation.js'
import { FileOperationError, isFileFailure, type FileRetries } from './fileRetry.js'
import { PendingPullWrites, type PullRollback } from './pullWrite.js'
import { peerPullAllowed, type PeerPublicationAccess } from './peerPublications.js'
import { runPeerRecovery } from './peerEffectQueue.js'
import { pathOccupant } from './pathOccupant.js'
import type { ScanFilter } from './scanner.js'
import { transact } from './stateTransaction.js'
import { generationOf, olderPull, recordKnown } from './pullHistory.js'
import { replayAuthority } from './replayAuthority.js'
import { GENERATION_KEY } from './restoreGeneration.js'
import { pullDepartureAliasKey } from './departureMarks.js'
import { finishRetainedArrival, retainRemoval } from './removalRetention.js'
import { EngineError } from './errors.js'

interface Intent {
  format?: 2
  compatibilityHandoff?: true
  sourceIdentity?: string
  restriction?: string
  moveCompleted?: true
  rollback?: PullRollback
  heldOrder?: number
  retiring?: boolean
  seq?: number
  receiptId?: string
  stageId?: string
  owner?: string
  fileId: string
  versionId: string
  wirePath: string
  sha: string | null
  size: number | null
  mtime: number | null
  target: string
  from: string | null
  base: StateEntry | null
}
/** Read the existing normal-pull intent, never synthesize one from matching content. */
export function decodePullIntent(raw: string, fileId: string): Intent {
  try {
    const value = JSON.parse(raw) as Intent
    if (
      value?.restriction !== undefined &&
      (typeof value.restriction !== 'string' || !value.restriction)
    )
      throw new Error('invalid pull restriction')
    if (value?.moveCompleted !== undefined && value.moveCompleted !== true)
      throw new Error('invalid move completion')
    const rollback = value?.rollback
    if (
      rollback !== undefined &&
      (!rollback ||
        !/^[a-f0-9]{64}$/.test(rollback.sha) ||
        !Number.isSafeInteger(rollback.size) ||
        rollback.size < 0 ||
        !Number.isFinite(rollback.mtime) ||
        (rollback.identity !== undefined &&
          (typeof rollback.identity !== 'string' ||
            !rollback.identity ||
            rollback.identity.length > 256)))
    )
      throw new Error('invalid pull rollback evidence')
    if (
      value?.sourceIdentity !== undefined &&
      (typeof value.sourceIdentity !== 'string' ||
        !value.sourceIdentity ||
        value.sourceIdentity.length > 256)
    )
      throw new Error('invalid source identity')
    if (
      value?.heldOrder !== undefined &&
      (!Number.isSafeInteger(value.heldOrder) || value.heldOrder < 1)
    )
      throw new Error('invalid held stage order')
    if (value?.retiring !== undefined && typeof value.retiring !== 'boolean')
      throw new Error('invalid stage retirement')
    if (value?.seq !== undefined && (!Number.isSafeInteger(value.seq) || value.seq < 0))
      throw new Error('invalid feed sequence')
    if (
      value?.stageId !== undefined &&
      (typeof value.stageId !== 'string' ||
        value.stageId.length === 0 ||
        value.stageId.length > 128)
    )
      throw new Error('invalid stage id')
    if (
      value?.owner !== undefined &&
      (typeof value.owner !== 'string' || !value.owner || value.owner.length > 128)
    )
      throw new Error('invalid intent owner')
    if (
      !value ||
      value.fileId !== fileId ||
      typeof value.versionId !== 'string' ||
      !value.versionId ||
      typeof value.target !== 'string' ||
      typeof value.wirePath !== 'string' ||
      !/^[a-f0-9]{64}$/.test(value.sha ?? '') ||
      !Number.isSafeInteger(value.size) ||
      (value.size as number) < 0 ||
      !Number.isSafeInteger(value.mtime) ||
      (value.mtime as number) < 0 ||
      !(value.from === null || typeof value.from === 'string') ||
      !(value.base === null || typeof value.base === 'object')
    )
      throw new Error('invalid intent')
    validatePath(value.wirePath)
    validatePath(normalisePath(value.target))
    if (value.from !== null) validatePath(normalisePath(value.from))
    if (
      value.base !== null &&
      (value.base.fileId !== fileId ||
        typeof value.base.path !== 'string' ||
        typeof value.base.wirePath !== 'string' ||
        typeof value.base.versionId !== 'string' ||
        !value.base.versionId ||
        !/^[a-f0-9]{64}$/.test(value.base.sha) ||
        !Number.isSafeInteger(value.base.size) ||
        value.base.size < 0 ||
        !Number.isSafeInteger(value.base.mtime) ||
        value.base.mtime < 0)
    )
      throw new Error('invalid base')
    if (value.base) {
      validatePath(value.base.wirePath)
      validatePath(normalisePath(value.base.path))
    }
    return value
  } catch (cause) {
    throw new ExternalStateError('recovery-required', { cause })
  }
}
/** Bind the proof to one complete snapshot; a retry must take a new snapshot. */
async function proveMoveTarget(
  fs: FileSystem,
  path: string,
  incoming: { sha: string; size: number } | null,
  base: { sha: string; size: number } | null,
  signal?: AbortSignal
) {
  return proveAgain(async () => {
    const target = await fs.stat(path)
    const changed = () => new EngineError('conflict', 'pull target changed during recovery proof')
    if (target === null) throw changed()
    const identity = await fs.fileIdentity?.(path)
    let content
    if (
      incoming &&
      target.size === incoming.size &&
      (await fs.verifiedInstallation?.(path, incoming))
    ) {
      content = incoming
    } else if (base && target.size === base.size && (await fs.verifiedInstallation?.(path, base))) {
      content = base
    } else {
      content = await freshFingerprintFile(fs, path, sha256, signal)
    }
    const after = await fs.stat(path)
    if (
      after === null ||
      content.size !== target.size ||
      target.size !== after.size ||
      target.mtime !== after.mtime ||
      target.ctime !== after.ctime ||
      identity !== (await fs.fileIdentity?.(path))
    )
      throw changed()
    return { ...content, stat: target, identity }
  })
}

export async function matchesPendingPullInstallation(
  state: StateStore,
  candidate: { path: string; sha: string; size: number; generation: string | null }
): Promise<boolean> {
  const prefix = 'pull-write:'
  if (!state.metadataKeys || (await generationOf(state)) !== candidate.generation) return false
  for (const key of await state.metadataKeys(prefix)) {
    const raw = await state.getMeta?.(key)
    if (!raw) continue
    let intent: Intent
    try {
      intent = decodePullIntent(raw, key.slice(prefix.length))
    } catch (error) {
      if (!(error instanceof ExternalStateError)) throw error
      continue
    }
    if (
      !intent.retiring &&
      !intent.rollback &&
      intent.heldOrder === undefined &&
      (intent.from !== null || intent.base === null) &&
      intent.wirePath === candidate.path &&
      normalisePath(intent.target) === candidate.path &&
      intent.sha === candidate.sha &&
      intent.size === candidate.size
    )
      return true
  }
  return false
}

/** Convert startup intents before the scanner or publisher can use their paths. */
export function recoverPullIntents(
  fs: FileSystem,
  state: StateStore,
  fileIds: readonly string[],
  client?: Parameters<typeof recoverPendingPullWrites>[3],
  opts: PullRecoveryOptions = {}
) {
  return recoverPullWrites(
    fs,
    state,
    fileIds,
    client,
    opts,
    opts.peerPublications?.reconciliationOwner ?? 'local'
  )
}

interface PullRecoveryOptions {
  /** Hosts whose startup scanner consumes the durable path restriction directly. */
  omitLegacyMoveGuard?: boolean
  /** Hosts whose activation gate cannot reopen passive staged handoffs. */
  retirePassiveStages?: boolean
  absentIntents?: Set<string>
  defer?: (path: string) => boolean
  signal?: AbortSignal
  filter?: ScanFilter
  expected?: ExpectedWrites
  retries?: FileRetries
  peerPublications?: PeerPublicationAccess
  log?: (message: string) => void
}

/** Settle durable pull effects before scan can classify their missing source as a delete. */
export function recoverPendingPullWrites(
  fs: FileSystem,
  state: StateStore,
  fileIds: readonly string[],
  client?: Pick<EngineClient, 'getBlob' | 'openVersion' | 'pathRefusal'> &
    Partial<CurrentHeadClient>,
  opts: PullRecoveryOptions = {}
) {
  return opts.peerPublications
    ? recoverPullIntents(fs, state, fileIds, client, opts)
    : recoverStandalonePullWrites(fs, state, fileIds, client, opts)
}

async function recoverPullWrites(
  fs: FileSystem,
  state: StateStore,
  fileIds: readonly string[],
  client: Parameters<typeof recoverPendingPullWrites>[3],
  opts: PullRecoveryOptions,
  connection: string,
  unverifiableIntentImage?: string
): Promise<{ held: ChangeItem[] }> {
  const peers = opts.peerPublications
  if (peers?.withEffectTurn) {
    const recover = () =>
      recoverPullWrites(
        fs,
        state,
        fileIds,
        client,
        {
          ...opts,
          peerPublications: {
            lookup: peers.lookup.bind(peers),
            lookupInstallationHistory: peers.lookupInstallationHistory?.bind(peers),
            lookupReconciliation: peers.lookupReconciliation?.bind(peers),
            reconciliationOwner: peers.reconciliationOwner,
            record: peers.record?.bind(peers),
          },
        },
        connection,
        unverifiableIntentImage
      )
    return runPeerRecovery(peers, recover, opts.signal)
  }
  const report: { held: ChangeItem[] } = { held: [] }
  const cleanup = new PendingPullWrites(state, fs, true, client, opts.signal)
  await cleanup.recoverCleanup()
  checkCancellation(opts.signal)
  await cleanup.flushCleanup()
  const journalBlocks = await journalRecoveryRestrictions(state)
  const placerFor = (sequenceKnown: boolean, publicationAccess = peers) =>
    new PullPlacer(
      client ?? {
        getBlob: async () => {
          throw new ExternalStateError('recovery-required')
        },
      },
      fs,
      state,
      {
        signal: opts.signal,
        expected: opts.expected ?? new ExpectedWrites(),
        dirty: new Set(),
        filter: opts.filter ?? { excluded: () => false },
        peerPublications: publicationAccess,
        log: opts.log,
      },
      sha256,
      sequenceKnown
    )
  for (const fileId of fileIds) {
    checkCancellation(opts.signal)
    const raw = await state.getMeta?.(`pull-write:${fileId}`)
    if (raw == null) {
      opts.absentIntents?.add(fileId)
      continue
    }
    if (unverifiableIntentImage !== undefined && raw !== unverifiableIntentImage) continue
    let path = `pull-write:${fileId}`
    if (opts.retries && !opts.retries.ready(path)) continue
    // A broken record may have displaced its original name. Keep that ledger
    // base protected as well as the destination until recovery settles.
    const entry = await state.byFileId(fileId)
    const protectedPaths = new Set(entry ? [entry.wirePath] : [])
    const failed = async (error: unknown) => {
      checkCancellation(opts.signal)
      if (!opts.retries || !(isFileFailure(error) || error instanceof ExternalStateError))
        throw error
      for (const name of new Set([path, ...protectedPaths]))
        await opts.retries.failed(
          name,
          'recovery',
          error,
          error instanceof ExternalStateError,
          state,
          `pull-write:${fileId}`
        )
    }
    try {
      const intent = decodePullIntent(raw, fileId)
      if (intent.compatibilityHandoff) {
        if (
          opts.retirePassiveStages &&
          intent.stageId &&
          intent.base === null &&
          intent.from === null &&
          !intent.rollback &&
          intent.heldOrder === undefined
        ) {
          await transact(state, async (tx) => {
            const record = await reconciliationById(tx, fileId)
            if (
              record?.schema === 2 &&
              record.generation === (await generationOf(tx)) &&
              record.revision === (await currentHeadOwners(tx)).get(fileId) &&
              record.paths.includes(intent.target) &&
              (await tx.getMeta?.(`pull-write:${fileId}`)) === raw &&
              !(await readStaged(tx)).some((decision) => decision.file_id === fileId)
            )
              await cleanup.retireCompatibilityHandoff(tx, fileId)
          })
        }
        continue
      }
      const placer = placerFor(intent.seq !== undefined)
      path = intent.wirePath
      protectedPaths.add(path)
      protectedPaths.add(normalisePath(intent.target))
      if (opts.retries && !opts.retries.ready(path) && !opts.retries.retriesAtStart(path)) continue
      const change: ChangeItem = {
        seq: intent.seq ?? 1,
        file_id: fileId,
        version_id: intent.versionId,
        path: intent.wirePath,
        op: intent.from === null ? 'modify' : 'move',
        prev_path: intent.from,
        sha: intent.sha,
        size: intent.size,
        mtime: intent.mtime,
        kind: 'attachment',
        actor: { kind: 'system', id: 'recovery', name: 'recovery' },
        at: '',
      }
      if (await placer.refusal(change, entry)) {
        report.held.push(change)
        continue
      }
      const owner = `pull-write:${fileId}`
      const createClaim =
        intent.base === null && intent.from === null
          ? await reconciliationById(state, fileId)
          : null
      const passiveCreate =
        createClaim &&
        (await passiveHandoff(
          fs,
          state,
          createClaim,
          intent.target,
          intent.versionId,
          await generationOf(state)
        ))
      if (passiveCreate === 'held') {
        report.held.push(change)
        continue
      }
      if (intent.from !== null) protectedPaths.add(normalisePath(intent.from))
      if (intent.base) protectedPaths.add(intent.base.path)
      // Another unfinished effect already owns an overlapping name. Keep the
      // intent and its artifacts intact until that revision settles.
      const overlaps = async (ledger: StateStore) => {
        for (const name of protectedPaths)
          if ((await reconciliationByPath(ledger, name)).some((claim) => claim.fileId !== fileId))
            return true
        return false
      }
      if (!intent.retiring && (journalBlocks(fileId, protectedPaths) || (await overlaps(state)))) {
        report.held.push(change)
        continue
      }
      const clearRetries = async (tx: StateStore) => {
        for (const name of [...protectedPaths, owner])
          await opts.retries?.succeeded(name, 'recovery', tx, owner)
      }
      const retire = async (image: string) => {
        try {
          await placer.pending.recoverRetirement(fileId, image)
        } catch (error) {
          if (
            error instanceof SyncCancelled ||
            (error instanceof Error && error.name === 'AbortError')
          )
            throw error
          throw new FileOperationError(path, error)
        }
        if ((await state.getMeta?.(owner)) === null) await transact(state, clearRetries)
      }
      if (intent.retiring) {
        await retire(raw)
        continue
      }
      // A committed installation can still have a staged decision after a
      // crash. Retire the installation intent and its artifacts before holds.
      if (
        entry?.versionId === intent.versionId &&
        entry.wirePath === intent.wirePath &&
        entry.path === intent.target &&
        entry.sha === intent.sha &&
        entry.size === intent.size
      ) {
        await placer.settled(change)
        await transact(state, clearRetries)
        continue
      }
      if (opts.filter?.excluded(intent.wirePath, intent.size!)) {
        // With every public path excluded, this intent cannot authorize any
        // placement. Retire its private artifacts while leaving public bytes.
        const excluded = opts.filter.excluded.bind(opts.filter)
        if (
          excluded(normalisePath(intent.target), intent.size!) &&
          (!entry || excluded(entry.wirePath, entry.size)) &&
          (!intent.base || excluded(intent.base.wirePath, intent.base.size)) &&
          (intent.from === null ||
            excluded(normalisePath(intent.from), intent.base?.size ?? intent.size!)) &&
          !intent.rollback &&
          intent.heldOrder === undefined &&
          !(await readStaged(state)).some((decision) => decision.file_id === fileId)
        ) {
          await placer.pending.retireDecision(change)
          if ((await state.getMeta?.(owner)) === null) await transact(state, clearRetries)
        }
        continue
      }
      // A refused stage did not grant authority over the surviving names.
      // Without a fetcher, retire it only once the old baseline is accounted for.
      if (
        !client &&
        !peers &&
        intent.stageId &&
        intent.moveCompleted &&
        intent.heldOrder === undefined &&
        intent.sha !== null &&
        intent.size !== null &&
        intent.from !== null &&
        intent.sourceIdentity !== undefined &&
        entry?.path === intent.from &&
        entry.versionId === intent.base?.versionId &&
        !opts.filter?.excluded(intent.wirePath, intent.size!)
      ) {
        const source = await fs.stat(intent.from)
        const target = await fs.stat(intent.target)
        if (target && (source === null || source.size === entry.size)) {
          const at = source === null ? intent.target : intent.from
          const proof = await proveMoveTarget(fs, at, null, entry, opts.signal)
          const ownsMovedBase =
            source !== null || (await fs.fileIdentity?.(at)) === intent.sourceIdentity
          const targetIsIncoming =
            source !== null &&
            (
              await proveMoveTarget(
                fs,
                intent.target,
                { sha: intent.sha, size: intent.size },
                null,
                opts.signal
              )
            ).sha === intent.sha
          if (
            proof.sha === entry.sha &&
            proof.size === entry.size &&
            ownsMovedBase &&
            !targetIsIncoming
          ) {
            const retired = await placer.pending.retireDecisions(
              [change],
              undefined,
              undefined,
              async (tx) => {
                if (
                  (await tx.getMeta?.(owner)) !== raw ||
                  (await tx.byFileId(fileId))?.versionId !== entry.versionId ||
                  (await overlaps(tx)) ||
                  (await journalRecoveryRestrictions(tx))(fileId, protectedPaths)
                )
                  throw new ExternalStateError('recovery-required')
                if (source !== null) return
                if (
                  (await fs.stat(intent.from!)) !== null ||
                  (await fs.fileIdentity?.(intent.target)) !== intent.sourceIdentity ||
                  (await pathOccupant(fs, tx, intent.target, fileId)) !== null
                )
                  throw new ExternalStateError('recovery-required')
                await tx.delete(entry.path)
                await tx.put({ ...entry, path: intent.target, wirePath: intent.wirePath })
              }
            )
            if (!retired.held.length) {
              await transact(state, clearRetries)
              continue
            }
          }
        }
      }
      if (
        intent.heldOrder !== undefined ||
        (await readStaged(state)).some((decision) => decision.file_id === fileId)
      ) {
        report.held.push(change)
        continue
      }
      // A private create that never installed has no public object to
      // settle. Competing peer intents cannot prevent its retirement.
      if (
        peers &&
        entry === null &&
        !intent.rollback &&
        (await placer.pending.retireUnwrittenCreate(fileId))
      ) {
        await transact(state, clearRetries)
        continue
      }
      const allowed = () => !peers || peerPullAllowed(peers, state, change, entry, intent.target)
      let priorPeerBase: { entry: StateEntry; seq: number } | undefined
      let peerOwnsDestination = false
      if (!(await allowed())) {
        const peerHead = await peers?.lookup({ fileId })
        if (
          !passiveCreate &&
          peers &&
          entry === null &&
          intent.base === null &&
          intent.from === null &&
          intent.receiptId &&
          !intent.rollback &&
          intent.seq !== undefined &&
          intent.sha !== null &&
          intent.size !== null &&
          peerHead?.status === 'published' &&
          peerHead.generation === (await generationOf(state)) &&
          peerHead.entry.fileId === fileId &&
          peerHead.observed?.path === peerHead.entry.path &&
          peerHead.seq > intent.seq &&
          peerHead.entry.sha === intent.sha &&
          peerHead.entry.size === intent.size &&
          (fs.pathKey?.(peerHead.entry.path) ?? caseKey(peerHead.entry.path)) !==
            (fs.pathKey?.(intent.target) ?? caseKey(intent.target))
        ) {
          // A peer installed the newer name, leaving our earlier receipted
          // create behind. Account for it before the peer can retire this intent.
          const expected = { sha: intent.sha, size: intent.size }
          const receipt = intent.receiptId
          const authorize = async () => {
            const current = await peers.lookup({ fileId })
            const target = await peers.lookup({ path: intent.target })
            return (
              current.status === 'published' &&
              current.revision === peerHead.revision &&
              current.generation === (await generationOf(state)) &&
              target.status === 'none' &&
              (!peers.lookupReconciliation ||
                ((await peers.lookupReconciliation({ fileId })).status === 'none' &&
                  (await peers.lookupReconciliation({ path: intent.target })).status === 'none')) &&
              (await state.getMeta?.(owner)) === raw &&
              (await state.byFileId(fileId)) === null &&
              (await pathOccupant(fs, state, intent.target, fileId)) === null &&
              ((await fs.stat(intent.target)) === null ||
                (await fs.installedFile?.(receipt, intent.target, expected.sha)) === true)
            )
          }
          const source = await fs.stat(intent.target)
          if (await authorize()) {
            const identity = (await fs.fileIdentity?.(intent.target)) ?? undefined
            if (!source) await finishRetainedArrival(fs, intent.target, expected, authorize)
            const accountedFor = source
              ? await retainRemoval(
                  fs,
                  {
                    path: intent.target,
                    expected: { ...expected, identity, mtime: source.mtime },
                    effect: { kind: 'remove' },
                    authorize,
                  },
                  { peerAware: true }
                )
              : (await fs.stat(intent.target)) === null
            if (accountedFor) {
              await placer.settled(change)
              await placer.pending.flushCleanup()
              await transact(state, clearRetries)
              continue
            }
          }
        }
        // A stopped peer's move can already have been completed by this
        // connection. A crash before publication leaves our receipt and
        // both restrictions. Its receipt can prove a newer install even
        // while the stopped peer's restriction names the withdrawn version.
        // Adoption below revalidates the receipt before ledger settlement.
        const lookup = peers?.lookupReconciliation?.bind(peers)
        const blocked = await lookup?.({ fileId })
        const previous =
          blocked?.status === 'unresolved' && blocked.records.length === 1
            ? blocked.records[0]
            : null
        if (
          peers &&
          lookup &&
          entry &&
          previous?.movedObject?.target === intent.target &&
          previous.generation === (await generationOf(state)) &&
          previous.baseline?.path === entry.path &&
          previous.baseline.versionId === entry.versionId &&
          previous.baseline.sha === entry.sha &&
          ((previous.incoming?.versionId === intent.versionId &&
            previous.incoming.sha === intent.sha &&
            previous.incoming.size === intent.size) ||
            (intent.receiptId !== undefined &&
              intent.sha !== null &&
              (await fs.installedFile?.(intent.receiptId, intent.target, intent.sha)) === true)) &&
          (await fs.stat(entry.path)) === null
        ) {
          const completed = placerFor(intent.seq !== undefined, {
            ...peers,
            lookupReconciliation: async (key) => {
              const found = await lookup(key)
              return found.status === 'unresolved' &&
                found.records.length === 1 &&
                found.records[0]?.fileId === fileId &&
                found.records[0].revision === previous.revision
                ? { status: 'none' }
                : found
            },
          })
          if (await completed.adopt(change, entry, true)) {
            await completed.pending.flushCleanup()
            await transact(state, clearRetries)
            continue
          }
        }
        const generation = await generationOf(state)
        const destinationClaim = await lookup?.({ path: intent.target })
        const destinationProof = await peers?.lookup({ path: intent.target })
        peerOwnsDestination =
          intent.from !== null &&
          ((destinationClaim?.status === 'unresolved' &&
            destinationClaim.records.some(
              (record) => record.generation === generation && record.paths.includes(intent.target)
            )) ||
            (destinationProof?.status === 'published' &&
              destinationProof.generation === generation &&
              destinationProof.observed?.path === intent.target))
        // A peer installed a newer source version before this ledger moved
        // a different object. Import its baseline without adopting the move.
        const proof = peerHead
        if (
          proof?.status === 'published' &&
          proof.observed === null &&
          proof.generation === (await generationOf(state)) &&
          blocked?.status === 'none' &&
          intent.moveCompleted &&
          intent.seq !== undefined &&
          proof.seq < intent.seq &&
          entry?.path === intent.from &&
          proof.entry.path === entry.path &&
          proof.entry.versionId !== entry.versionId &&
          proof.entry.sha === intent.sha &&
          proof.entry.sha !== entry.sha &&
          !(await olderPull(state, { file_id: fileId, seq: proof.seq }, entry)) &&
          intent.sourceIdentity !== undefined &&
          (await fs.fileIdentity?.(intent.target)) === intent.sourceIdentity
        ) {
          priorPeerBase = proof
        } else if (!peerOwnsDestination && !passiveCreate) {
          report.held.push(change)
          continue
        }
      }
      if (
        (!passiveCreate || (await allowed())) &&
        !peerOwnsDestination &&
        !priorPeerBase &&
        (await placer.adopt(change, entry, true))
      ) {
        await placer.pending.flushCleanup()
        await transact(state, clearRetries)
        continue
      }
      const uninstalledCreate =
        !passiveCreate &&
        intent.base === null &&
        intent.from === null &&
        (await provenUninstalled(fs, intent))
      const converted = await transact(state, async (tx) => {
        if (!tx.getMeta || !tx.setMeta)
          throw new EngineError('io', 'reconciliation storage unavailable')
        if (
          (await tx.getMeta(owner)) !== raw ||
          (await journalRecoveryRestrictions(tx))(fileId, protectedPaths) ||
          (await overlaps(tx)) ||
          (await readStaged(tx)).some((decision) => decision.file_id === fileId)
        )
          return false
        const existing = await reconciliationById(tx, fileId)
        const owners = await currentHeadOwners(tx)
        if (passiveCreate && JSON.stringify(existing) !== JSON.stringify(createClaim)) return false
        if (
          existing &&
          existing.revision !== intent.restriction &&
          existing.revision !== owners.get(fileId)
        )
          return false
        const generation = await generationOf(tx)
        const passive =
          existing && intent.base === null && intent.from === null
            ? await passiveHandoff(fs, tx, existing, intent.target, intent.versionId, generation)
            : null
        if (
          passive === 'held' ||
          (passiveCreate && !passive) ||
          (existing?.schema === 2 && !passive)
        )
          return false
        if (priorPeerBase) {
          const current = await tx.byFileId(fileId)
          if (current?.path !== entry?.path || current?.versionId !== entry?.versionId) return false
          await tx.put(priorPeerBase.entry)
          await recordKnown(
            tx,
            {
              file_id: fileId,
              seq: priorPeerBase.seq,
              version_id: priorPeerBase.entry.versionId,
            },
            generation
          )
        }
        const revision = existing?.revision ?? crypto.randomUUID()
        const ordinary: ReconciliationRecord = {
          schema: 1,
          connection: existing?.connection ?? connection ?? peers?.reconciliationOwner ?? 'local',
          generation,
          revision,
          fileId,
          paths: [
            ...new Set([
              ...(existing?.paths ?? []),
              intent.target,
              ...(intent.from === null ? [] : [intent.from]),
              ...(intent.base ? [intent.base.path] : []),
            ]),
          ],
          ...(intent.from !== null ||
          (intent.base !== null && intent.base.path !== intent.target) ||
          existing?.interruptedMove
            ? { interruptedMove: true as const }
            : {}),
          ...(intent.from !== null && intent.sourceIdentity
            ? { movedObject: { target: intent.target, identity: intent.sourceIdentity } }
            : existing?.movedObject
              ? { movedObject: existing.movedObject }
              : {}),
          ...(existing?.preservedCopies ? { preservedCopies: existing.preservedCopies } : {}),
          ...(uninstalledCreate ? { uninstalledCreate: true } : {}),
          ...(intent.from === null && intent.sourceIdentity !== undefined
            ? { baselineIdentity: intent.sourceIdentity }
            : {}),
          baseline: intent.base,
          incoming:
            intent.sha === null || intent.size === null
              ? null
              : { versionId: intent.versionId, sha: intent.sha, size: intent.size },
          artifacts:
            unverifiableIntentImage !== undefined
              ? []
              : [
                  ...(intent.stageId ? [{ kind: 'stage' as const, id: intent.stageId }] : []),
                  ...(intent.receiptId ? [{ kind: 'receipt' as const, id: intent.receiptId }] : []),
                ],
        }
        await writeReconciliation(
          tx,
          fileId,
          passive
            ? {
                ...passive,
                paths: [...new Set([...passive.paths, intent.target])],
              }
            : ordinary
        )
        owners.set(fileId, revision)
        await saveCurrentHeadOwners(tx, owners)
        if (
          unverifiableIntentImage === undefined &&
          ((intent.stageId && !(passive && opts.retirePassiveStages)) ||
            ((!peers || peerOwnsDestination) &&
              !opts.omitLegacyMoveGuard &&
              intent.format === undefined &&
              intent.from !== null))
        ) {
          // Keep a resumable stage and the released scanner's move guard.
          // Neither authorizes placement before current-head selection.
          await tx.setMeta(owner, JSON.stringify({ ...intent, compatibilityHandoff: true }))
        } else {
          await placer.pending.publishCleanup(tx, change, true, 'retain')
          if ((await tx.getMeta(owner)) !== null)
            throw new EngineError('conflict', 'pull intent changed during handoff')
        }
        await clearRetries(tx)
        return true
      })
      if (!converted) report.held.push(change)
      else {
        if (unverifiableIntentImage !== undefined) {
          await cleanup.recoverCleanup()
          await cleanup.flushCleanup()
        }
        opts.log?.(`pull: handed ${path} to current-head recovery`)
      }
      continue
    } catch (error) {
      await failed(error)
    }
  }
  if (opts.retirePassiveStages && fileIds.length) {
    await cleanup.recoverCleanup(false)
    await cleanup.flushCleanup()
  }
  return report
}

async function recoverStandalonePullWrites(
  fs: FileSystem,
  state: StateStore,
  fileIds: readonly string[],
  client?: Pick<EngineClient, 'getBlob' | 'openVersion' | 'pathRefusal' | 'includes'> &
    Partial<CurrentHeadClient>,
  opts: PullRecoveryOptions = {}
): Promise<{ held: ChangeItem[] }> {
  const report: { held: ChangeItem[] } = { held: [] }
  const cleanup = new PendingPullWrites(state, fs, true, client, opts.signal)
  await cleanup.recoverCleanup()
  checkCancellation(opts.signal)
  await cleanup.flushCleanup()
  const placerFor = (sequenceKnown: boolean) =>
    new PullPlacer(
      client ?? {
        getBlob: async () => {
          throw new ExternalStateError('recovery-required')
        },
      },
      fs,
      state,
      {
        signal: opts.signal,
        expected: opts.expected ?? new ExpectedWrites(),
        dirty: new Set(),
        filter: { excluded: () => false },
        log: opts.log,
      },
      sha256,
      sequenceKnown
    )
  for (const fileId of fileIds) {
    checkCancellation(opts.signal)
    const raw = await state.getMeta?.(`pull-write:${fileId}`)
    if (raw == null) {
      opts.absentIntents?.add(fileId)
      continue
    }
    let path = `pull-write:${fileId}`
    const owner = path
    if (opts.retries && !opts.retries.ready(path) && !opts.retries.retriesAtStart(path)) continue
    // A broken record may have displaced its original name. Keep that ledger
    // base protected as well as the destination until recovery settles.
    const entry = await state.byFileId(fileId)
    const protectedPaths = new Set(entry ? [entry.wirePath] : [])
    try {
      const intent = decodePullIntent(raw, fileId)
      if (intent.compatibilityHandoff) continue
      if (intent.base === null && intent.from === null) {
        const record = await reconciliationById(state, fileId)
        if (
          record?.schema === 2 ||
          (record?.interruptedMove &&
            (await passiveHandoff(
              fs,
              state,
              record,
              intent.target,
              intent.versionId,
              await generationOf(state)
            )) !== null)
        ) {
          const converted = await recoverPullWrites(fs, state, [fileId], client, opts, 'local')
          report.held.push(...converted.held)
          continue
        }
      }
      // An interrupted update can have installed bytes that the person then
      // moved away. Let the current head settle before scanning the old name.
      if (
        intent.from === null &&
        intent.base !== null &&
        intent.target === intent.base.path &&
        intent.sha !== null &&
        intent.sha !== intent.base.sha &&
        (await fs.stat(intent.target)) === null
      ) {
        const converted = await recoverPullWrites(fs, state, [fileId], client, opts, 'local')
        report.held.push(...converted.held)
        continue
      }
      if (
        intent.rollback ||
        touchesDeferred(opts.defer, intent.wirePath, intent.base?.wirePath) ||
        opts.filter?.excluded(intent.wirePath, intent.size!) ||
        (intent.base && opts.filter?.excluded(intent.base.wirePath, intent.base.size)) ||
        (await readStaged(state)).some((decision) => decision.file_id === fileId)
      ) {
        const converted = await recoverPullWrites(fs, state, [fileId], client, opts, 'local')
        report.held.push(...converted.held)
        continue
      }
      const placer = placerFor(intent.seq !== undefined)
      path = intent.wirePath
      protectedPaths.add(path)
      if (opts.retries && !opts.retries.ready(path) && !opts.retries.retriesAtStart(path)) continue
      const change: ChangeItem = {
        seq: intent.seq ?? 1,
        file_id: fileId,
        version_id: intent.versionId,
        path: intent.wirePath,
        op: intent.from === null ? 'modify' : 'move',
        prev_path: intent.from,
        sha: intent.sha,
        size: intent.size,
        mtime: intent.mtime,
        kind: 'attachment',
        actor: { kind: 'system', id: 'recovery', name: 'recovery' },
        at: '',
      }
      if (await placer.refusal(change, entry)) {
        report.held.push(change)
        continue
      }
      if (intent.retiring) {
        await placer.pending.recoverRetirement(fileId, raw)
        continue
      }
      await placer.pending.superseded(change)
      if (
        entry?.versionId === intent.versionId &&
        entry.wirePath === intent.wirePath &&
        entry.path === intent.target &&
        entry.sha === intent.sha &&
        entry.size === intent.size
      ) {
        await placer.settled(change)
        await opts.retries?.succeeded(path, 'recovery')
        await opts.retries?.succeeded(`pull-write:${fileId}`, 'recovery')
        for (const name of protectedPaths) await opts.retries?.succeeded(name, 'recovery')
        continue
      }
      const move = intent.from !== null && intent.base !== null
      if (
        intent.moveCompleted &&
        intent.from !== null &&
        intent.base !== null &&
        (await placer.pending.matching(change, entry)) !== null &&
        (await fs.stat(intent.from)) === null &&
        (await fs.stat(intent.target)) === null
      ) {
        await placer.pending.retireDecision(change)
        for (const name of [...protectedPaths, `pull-write:${fileId}`])
          await opts.retries?.succeeded(name, 'recovery')
        continue
      }
      // Once the case-only move is installed, an independent file at the
      // old spelling cannot upload there because the server owns that case key.
      if (
        intent.moveCompleted &&
        intent.receiptId &&
        intent.sha !== null &&
        intent.from !== null &&
        intent.from !== intent.target &&
        caseKey(intent.from) === caseKey(intent.target) &&
        fs.pathKey &&
        fs.pathKey(intent.from) !== fs.pathKey(intent.target) &&
        entry?.path === intent.from &&
        entry.versionId === intent.base?.versionId &&
        (await fs.stat(intent.from)) !== null &&
        (await fs.installedFile?.(intent.receiptId, intent.target, intent.sha))
      ) {
        const source = await proveMoveTarget(fs, intent.from, null, entry, opts.signal)
        if (source.sha !== entry.sha || source.size !== entry.size) {
          const copy = await moveToCopy(
            client ?? {},
            fs,
            opts.filter,
            {
              path: intent.from,
              label: 'local ',
              content: {
                sha: source.sha,
                size: source.size,
                identity: source.identity ?? undefined,
                mtime: source.stat.mtime,
              },
            },
            undefined,
            async (name) =>
              (await state.getMeta?.(owner)) === raw &&
              (await pathOccupant(fs, state, name, fileId)) === null
          )
          if (!copy) {
            report.held.push(change)
            continue
          }
        }
      }
      let adopted = move && (await placer.adopt(change, entry, true))
      const unchangedNote =
        intent.sha === intent.base?.sha && kindOf(intent.wirePath, '') === 'note'
      const canRebindStage =
        move && intent.stageId !== undefined && (!unchangedNote || intent.heldOrder === undefined)
      const retainHeld = async () => {
        report.held.push(change)
        await placer.pending.retain(fileId, undefined, opts.log)
        for (const name of [...protectedPaths, `pull-write:${fileId}`])
          await opts.retries?.succeeded(name, 'recovery')
      }
      // Private stages can stay held without probing or replaying their bytes.
      // Once a move reached the filesystem, settle its destination before scan.
      if (!adopted && intent.heldOrder !== undefined && !intent.moveCompleted && !canRebindStage) {
        await retainHeld()
        continue
      }
      if (!adopted && (await placer.pending.matching(change, entry)) === null)
        throw new ExternalStateError('recovery-required')
      let matchesOnlyBase = false
      let recreatedSource = false
      let preservedTarget: (FileInfo & { sha: string }) | undefined
      let ensureCopy: (() => Promise<void>) | undefined
      if (
        !adopted &&
        move &&
        intent.base !== null &&
        replayAuthority(
          fileId,
          intent.base,
          entry,
          await pathOccupant(fs, state, intent.target, fileId)
        )
      ) {
        if ((await fs.stat(intent.target)) !== null) {
          let proven
          try {
            proven = await proveMoveTarget(
              fs,
              intent.target,
              { sha: intent.sha!, size: intent.size! },
              intent.base,
              opts.signal
            )
          } catch (error) {
            if (!changedUnderRead(error) && !(error instanceof EngineError && error.code === 'io'))
              throw error
            report.held.push(change)
            if (opts.retries) throw new FileOperationError(intent.target, error)
            continue
          }
          const { stat: target, identity, sha, size } = proven
          const content = { sha, size }
          // Current-head recovery needs the sequence of the interrupted move.
          // A legacy alias alone cannot authorize releasing its pending stage.
          if (
            intent.stageId &&
            intent.seq !== undefined &&
            intent.heldOrder === undefined &&
            intent.from !== null &&
            intent.from !== intent.target &&
            fs.pathKey &&
            fs.pathKey(intent.from) === fs.pathKey(intent.target) &&
            sha !== intent.base.sha &&
            sha !== intent.sha
          ) {
            if (
              entry &&
              kindOf(intent.wirePath, '') === 'attachment' &&
              target.mtime > (intent.mtime ?? 0) &&
              !touchesDeferred(opts.defer, intent.base.wirePath, intent.wirePath) &&
              !opts.filter?.excluded(intent.wirePath, target.size)
            ) {
              // Keep the newer local body under the remote spelling. The staged
              // version is already on the server and can remain in history.
              for await (const file of fs.list()) {
                checkCancellation(opts.signal)
                if (file.path !== intent.from) continue
                if (
                  !(await fs.conditionalFile?.({
                    path: intent.from,
                    expected: { ...content, mtime: target.mtime, identity: identity ?? undefined },
                    effect: { kind: 'move', to: intent.target },
                  }))
                )
                  throw new FileOperationError(
                    intent.target,
                    'edited case alias could not be renamed'
                  )
                break
              }
              const retired = await placer.pending.retireDecisions(
                [change],
                undefined,
                undefined,
                async (tx) => {
                  if ((await tx.byFileId(fileId))?.versionId !== entry.versionId)
                    throw new ExternalStateError('recovery-required')
                  await tx.delete(entry.path)
                  await tx.put({ ...entry, path: intent.target, wirePath: intent.wirePath })
                }
              )
              if (retired.held.length) throw new ExternalStateError('recovery-required')
              continue
            }
            // Both names address the edited object. Preserve it under the
            // current-head restriction before releasing the tracked spelling.
            const converted = await recoverPullWrites(fs, state, [fileId], client, opts, 'local')
            report.held.push(...converted.held)
            continue
          }
          let renamedAlias = false
          if (
            intent.from !== null &&
            intent.from !== intent.target &&
            caseKey(intent.from) === caseKey(intent.target)
          ) {
            let listedSource = false
            let listedTarget = false
            for await (const file of fs.list()) {
              listedSource ||= file.path === intent.from
              listedTarget ||= file.path === intent.target
            }
            if (
              listedSource &&
              !listedTarget &&
              intent.stageId !== undefined &&
              intent.seq !== undefined &&
              intent.heldOrder === undefined &&
              !intent.moveCompleted &&
              intent.receiptId === undefined &&
              intent.sourceIdentity === undefined &&
              fs.pathKey &&
              fs.pathKey(intent.from) === fs.pathKey(intent.target) &&
              content.sha === intent.base.sha &&
              content.size === intent.base.size &&
              target.mtime === intent.base.mtime &&
              fs.reopenStage &&
              !(await fs.reopenStage(intent.stageId).catch((error: unknown) => {
                if (!stageMissing(error)) throw error
                return null
              }))
            ) {
              // The stage id can reach the ledger before allocation. The base
              // still occupies its original spelling, so retry normal placement.
              await placer.pending.retireDecision(change)
              continue
            }
            renamedAlias = listedTarget && !listedSource
            if (
              listedSource &&
              (!listedTarget ||
                (!intent.stageId && (content.sha !== intent.sha || intent.receiptId))) &&
              !(
                intent.stageId &&
                content.sha === intent.base.sha &&
                (intent.sourceIdentity === undefined || intent.sourceIdentity === identity)
              )
            ) {
              await placer.pending.retireDecision(change)
              continue
            }
            recreatedSource = listedTarget && (renamedAlias || content.sha === intent.base.sha)
          }
          if (
            (renamedAlias ||
              (intent.seq !== undefined &&
                intent.stageId !== undefined &&
                intent.from !== null &&
                intent.from !== intent.target &&
                caseKey(intent.from) === caseKey(intent.target))) &&
            identity == null &&
            (!intent.moveCompleted ||
              intent.stageId !== undefined ||
              intent.receiptId !== undefined ||
              kindOf(intent.wirePath, '') === 'note') &&
            content.sha !== intent.base.sha &&
            content.sha !== intent.sha &&
            entry &&
            (intent.seq !== undefined ||
              intent.stageId === undefined ||
              (await fs.stat(entry.path)) === null)
          ) {
            const retired = await placer.pending.retireDecisions(
              [change],
              undefined,
              undefined,
              async (tx) => {
                if ((await tx.byFileId(fileId))?.versionId !== entry.versionId)
                  throw new ExternalStateError('recovery-required')
                await tx.delete(entry.path)
                await tx.setMeta?.(
                  pullDepartureAliasKey(fileId),
                  JSON.stringify([(await tx.getMeta?.(GENERATION_KEY)) ?? null, intent.wirePath])
                )
              }
            )
            if (retired.held.length) throw new ExternalStateError('recovery-required')
            continue
          }
          if (
            intent.sourceIdentity !== undefined &&
            identity != null &&
            identity !== intent.sourceIdentity &&
            content.sha !== intent.sha
          ) {
            if (kindOf(intent.wirePath, '') === 'attachment' && entry && intent.from !== null) {
              const missingSource = renamedAlias || (await fs.stat(intent.from)) === null
              const retired = await placer.pending.retireDecisions(
                [change],
                undefined,
                undefined,
                missingSource
                  ? async (tx) => {
                      if ((await tx.byFileId(fileId))?.versionId !== entry.versionId)
                        throw new ExternalStateError('recovery-required')
                      await tx.delete(entry.path)
                    }
                  : undefined
              )
              if (retired.held.length) throw new ExternalStateError('recovery-required')
              continue
            }
            if (renamedAlias || (intent.from !== null && (await fs.stat(intent.from)) !== null)) {
              await placer.pending.retireDecision(change)
              continue
            }
            throw new ExternalStateError('recovery-required')
          }
          matchesOnlyBase =
            intent.from !== null && content.sha === intent.base.sha && content.sha !== intent.sha
          if (move && entry && content.sha === intent.sha && content.size === intent.size) {
            adopted = await placer.settleVerifiedMove(
              change,
              entry,
              target,
              !touchesDeferred(opts.defer, intent.base.wirePath, intent.wirePath)
            )
          } else if (
            content.sha === intent.base.sha &&
            intent.from !== null &&
            caseKey(intent.from) !== caseKey(intent.target) &&
            (await fs.stat(intent.from)) !== null
          ) {
            // The base is already at the destination. A source at a separate
            // name without matching object identity belongs to the person.
            recreatedSource = true
          }
          if (matchesOnlyBase && (!intent.stageId || renamedAlias))
            preservedTarget = { ...target, sha: content.sha }
          // A copy with exactly the old base's bytes is equivalent to that base.
          if (content.sha !== intent.base.sha && content.sha !== intent.sha) {
            const kind = kindOf(intent.wirePath, '')
            const restoreNewerSource =
              kind === 'attachment' &&
              !renamedAlias &&
              (intent.seq === undefined || intent.sha === intent.base.sha) &&
              intent.stageId === undefined &&
              intent.receiptId === undefined &&
              identity != null &&
              identity === intent.sourceIdentity &&
              target.mtime > (intent.mtime ?? 0) &&
              !touchesDeferred(opts.defer, intent.base.wirePath, intent.wirePath) &&
              !opts.filter?.excluded(intent.wirePath, target.size)
            if (
              renamedAlias &&
              kind === 'attachment' &&
              entry &&
              identity != null &&
              identity === intent.sourceIdentity
            ) {
              const retired = await placer.pending.retireDecisions(
                [change],
                undefined,
                undefined,
                async (tx) => {
                  if ((await tx.byFileId(fileId))?.versionId !== entry.versionId)
                    throw new ExternalStateError('recovery-required')
                  await tx.delete(entry.path)
                  await tx.put({ ...entry, path: intent.target, wirePath: intent.wirePath })
                }
              )
              if (retired.held.length) throw new ExternalStateError('recovery-required')
              continue
            }
            if (
              client &&
              kind !== 'settings' &&
              kind !== 'note' &&
              !restoreNewerSource &&
              !touchesDeferred(opts.defer, intent.base.wirePath, intent.wirePath) &&
              !opts.filter?.excluded(intent.wirePath, target.size) &&
              !opts.filter?.excluded(intent.wirePath, intent.size!)
            ) {
              // Publication may have replaced the moved object before crashing.
              // The move marker alone cannot identify the current object.
              const movedByPull = fs.fileIdentity
                ? identity != null && identity === intent.sourceIdentity
                : intent.moveCompleted === true &&
                  intent.stageId === undefined &&
                  intent.receiptId === undefined
              if (!movedByPull) {
                if (renamedAlias || intent.from === null)
                  throw new ExternalStateError('recovery-required')
                if ((await fs.stat(intent.from)) === null) {
                  if (!entry || intent.seq === undefined)
                    throw new ExternalStateError('recovery-required')
                  let targetStillNeeded = true
                  if (intent.sha !== intent.base.sha && client.state && client.manifest) {
                    const { head_seq: head } = await client.state()
                    const selected = await readCurrentHeads(
                      { state: client.state.bind(client), manifest: client.manifest.bind(client) },
                      new Set([fileId]),
                      head,
                      opts.signal,
                      undefined,
                      { skipDirectoryEffects: true }
                    )
                    if (selected) {
                      const then = selected.get(fileId)
                      targetStillNeeded =
                        then !== undefined && caseKey(then.path) === caseKey(intent.wirePath)
                    }
                  }
                  if (intent.sha !== intent.base.sha && targetStillNeeded) {
                    // Preserve the unclaimed bytes before ordinary pull can replace them.
                    try {
                      await keepCopy(
                        client,
                        fs,
                        opts.filter,
                        {
                          path: intent.target,
                          label: '',
                          content: {
                            ...content,
                            mtime: target.mtime,
                            identity: identity ?? undefined,
                          },
                        },
                        {
                          state,
                          authorize: async () => (await state.getMeta?.(owner)) === raw,
                          signal: opts.signal,
                        }
                      )
                    } catch (error) {
                      checkCancellation(opts.signal)
                      if (!(error instanceof ConflictCopyError) && !isFileFailure(error))
                        throw error
                      throw new FileOperationError(intent.target, error)
                    }
                  }
                  // No proof identifies the destination as the moved object.
                  // Release the missing source without offering a remote delete.
                  const retired = await placer.pending.retireDecisions(
                    [change],
                    undefined,
                    undefined,
                    async (tx) => {
                      if ((await tx.byFileId(fileId))?.versionId !== entry.versionId)
                        throw new ExternalStateError('recovery-required')
                      await tx.delete(entry.path)
                    }
                  )
                  if (retired.held.length) throw new ExternalStateError('recovery-required')
                } else await placer.pending.retireDecision(change)
                continue
              }
              if (
                !renamedAlias &&
                entry &&
                intent.sha === intent.base.sha &&
                (!fs.fileIdentity || intent.seq !== undefined)
              ) {
                // A completed pure rename has no incoming content to install.
                // Publish its name and let scan offer the bytes now at that path.
                if (!(await placer.settleVerifiedMove(change, entry, target, false, true)))
                  throw new ExternalStateError('recovery-required')
                continue
              }
              if (
                !fs.conditionalFile &&
                !(fs.beginAtomicWrite && fs.reopenStage && client.openVersion)
              )
                throw new FileOperationError(intent.target, 'host cannot publish a recovered file')
              ensureCopy = async () => {
                try {
                  await keepCopy(
                    client,
                    fs,
                    opts.filter,
                    {
                      path: intent.target,
                      label: '',
                      content: { ...content, mtime: target.mtime, identity: identity ?? undefined },
                    },
                    {
                      state,
                      authorize: async () =>
                        (await placer.pending.matching(change, entry)) !== null,
                      signal: opts.signal,
                    }
                  )
                } catch (error) {
                  checkCancellation(opts.signal)
                  if (
                    !(error instanceof ConflictCopyError) &&
                    !isFileFailure(error) &&
                    !(
                      error instanceof EngineError &&
                      (error.code === 'io' || error.code === 'conflict')
                    )
                  )
                    throw error
                  throw new FileOperationError(intent.target, error)
                }
              }
              await placer.pending.prepare(change, entry, intent.target, intent.from, null)
              preservedTarget = { ...target, sha: content.sha }
              recreatedSource = intent.from !== null && (await fs.stat(intent.from)) !== null
            } else if (kind === 'settings' || kind === 'note' || restoreNewerSource) {
              const movedByPull = fs.fileIdentity
                ? identity != null && identity === intent.sourceIdentity
                : intent.moveCompleted === true &&
                  target.size === intent.base.size &&
                  target.mtime === intent.base.mtime
              if (intent.from !== null && (await fs.stat(intent.from)) === null) {
                if (!movedByPull) throw new ExternalStateError('recovery-required')
                if (
                  !(await fs.conditionalFile?.({
                    path: intent.target,
                    expected: {
                      ...content,
                      mtime: target.mtime,
                      ...(identity == null ? {} : { identity }),
                    },
                    effect: { kind: 'move', to: intent.from },
                  }))
                )
                  throw new FileOperationError(intent.target, 'edited source could not be restored')
              }
              await placer.pending.retireDecision(change)
              continue
            }
          }
        } else if (client && (!intent.stageId || canRebindStage) && intent.from !== null) {
          const source = await fs.stat(intent.from)
          if (
            source &&
            caseKey(intent.from) === caseKey(intent.target) &&
            (!intent.stageId ||
              (!intent.moveCompleted &&
                intent.heldOrder === undefined &&
                intent.sourceIdentity !== undefined &&
                (await fs.fileIdentity?.(intent.from)) === intent.sourceIdentity))
          ) {
            await placer.pending.retireDecision(change)
            continue
          }
          const unprovenStageSource = canRebindStage && intent.sourceIdentity === undefined
          if (
            source &&
            unprovenStageSource &&
            !intent.moveCompleted &&
            intent.heldOrder === undefined &&
            kindOf(intent.wirePath, '') === 'attachment' &&
            source.size === intent.base.size &&
            source.mtime === intent.base.mtime &&
            (await proveMoveTarget(fs, intent.from, null, intent.base, opts.signal)).sha ===
              intent.base.sha
          ) {
            if (intent.sha === intent.base.sha && intent.size === intent.base.size) {
              // A different incoming body cannot consume a source that may
              // have been recreated while its private stage was downloading.
              await placer.pending.retireDecision(change)
              continue
            }
          }
          recreatedSource =
            source !== null &&
            (unprovenStageSource ||
              (intent.sourceIdentity !== undefined &&
                (await fs.fileIdentity?.(intent.from)) !== intent.sourceIdentity) ||
              (
                await freshFingerprintFile(fs, intent.from, sha256, opts.signal).catch((error) => {
                  if (
                    !changedUnderRead(error) &&
                    !(error instanceof EngineError && error.code === 'io')
                  )
                    throw error
                  return null
                })
              )?.sha !== intent.base.sha)
          if (recreatedSource || (canRebindStage && source === null)) {
            // This stage expected the base after a move. Publish against the
            // empty destination without consuming an unproven source object.
            if (intent.stageId) {
              if (unchangedNote) {
                try {
                  const stage = await fs.reopenStage?.(intent.stageId)
                  if (!stage || stage.offset !== intent.size)
                    throw new ExternalStateError('recovery-required')
                  await stage.seal({ sha: intent.sha!, size: intent.size! })
                } catch (error) {
                  if (error instanceof EngineError && error.code === 'conflict') {
                    // Neither public name can be claimed by an unverifiable
                    // stage. Transfer the restriction before discarding it.
                    const converted = await recoverPullWrites(
                      fs,
                      state,
                      [fileId],
                      client,
                      opts,
                      'local',
                      raw
                    )
                    report.held.push(...converted.held)
                    continue
                  }
                  if (!stageMissing(error)) throw error
                }
              }
            }
            await placer.pending.prepare(change, entry, intent.target, intent.from, null)
            recreatedSource = true
          }
        }
      }
      if (
        !adopted &&
        intent.heldOrder !== undefined &&
        !intent.moveCompleted &&
        !recreatedSource &&
        !preservedTarget
      ) {
        await retainHeld()
        continue
      }
      if (
        !adopted &&
        (!move || !client) &&
        !matchesOnlyBase &&
        !preservedTarget &&
        !recreatedSource
      )
        await placer.adopt(change, entry)
      // Adoption may have settled the ledger and discarded the stage. Retire
      // its acknowledged alias before deciding whether installation needs replay.
      await placer.pending.flushCleanup()
      if (
        (preservedTarget ||
          intent.stageId !== undefined ||
          (intent.from !== null && client !== undefined)) &&
        (await state.getMeta?.(`pull-write:${fileId}`)) != null
      ) {
        if (intent.stageId !== undefined && (!client?.openVersion || !fs.reopenStage))
          throw new ExternalStateError('recovery-required')
        if (intent.seq !== undefined && client?.state && client.manifest) {
          const { head_seq: head } = await client.state()
          if (head > intent.seq) {
            const selected = await readCurrentHeads(
              { state: client.state.bind(client), manifest: client.manifest.bind(client) },
              new Set([fileId]),
              head,
              opts.signal,
              undefined,
              { skipDirectoryEffects: true }
            )
            if (selected && selected.get(fileId)?.version_id !== intent.versionId) {
              // The old body is unnecessary when the feed already supersedes it.
              // Use the same guarded return to the source as a withdrawn download.
              const from = intent.from
              if (
                preservedTarget &&
                from !== null &&
                intent.sourceIdentity !== undefined &&
                (await fs.fileIdentity?.(intent.target)) === intent.sourceIdentity &&
                (await fs.stat(from)) === null &&
                (await fs.conditionalFile?.({
                  path: intent.target,
                  expected: { ...preservedTarget, identity: intent.sourceIdentity },
                  effect: { kind: 'move', to: from },
                }))
              ) {
                await placer.pending.retireDecision(change)
                continue
              }
              const converted = await recoverPullWrites(fs, state, [fileId], client, opts, 'local')
              report.held.push(...converted.held)
              continue
            }
          }
        }
        try {
          await placer.place(change, intent.sha!, entry, new Map(), new Map(), false, {
            recreatedSource,
            preservedTarget,
            ensureCopy,
          })
        } catch (error) {
          const gone = error instanceof AbeleError && error.code === 'not_found'
          if (gone) {
            const from = intent.from
            if (from === null || !intent.base || intent.sourceIdentity === undefined) {
              const converted = await recoverPullWrites(fs, state, [fileId], client, opts, 'local')
              report.held.push(...converted.held)
              continue
            }
            const there = await fs.stat(intent.target)
            if ((await fs.stat(from)) === null && there !== null) {
              const proof = await proveMoveTarget(fs, intent.target, null, intent.base, opts.signal)
              if (
                proof.identity === intent.sourceIdentity &&
                (preservedTarget ||
                  (proof.sha === intent.base.sha &&
                    proof.size === intent.base.size &&
                    proof.stat.mtime === intent.base.mtime))
              ) {
                if (
                  !(await fs.conditionalFile?.({
                    path: intent.target,
                    expected: {
                      sha: proof.sha,
                      size: proof.size,
                      mtime: proof.stat.mtime,
                      identity: proof.identity,
                    },
                    effect: { kind: 'move', to: from },
                  }))
                )
                  throw new FileOperationError(intent.target, error)
              }
            }
          } else if (!stageMissing(error) || intent.stageId === undefined) throw error
          await placer.pending.clear(fileId)
        }
      }
      // adopt either recorded the completed installation or preserved both local bytes
      // and the earlier base, retiring only a definite not-written intent.
      await placer.pending.flushCleanup()
      const remaining = await state.getMeta?.(`pull-write:${fileId}`)
      if (remaining != null && decodePullIntent(remaining, fileId).heldOrder === undefined)
        throw new ExternalStateError('recovery-required')
      await opts.retries?.succeeded(path, 'recovery')
      await opts.retries?.succeeded(`pull-write:${fileId}`, 'recovery')
      for (const name of protectedPaths) await opts.retries?.succeeded(name, 'recovery')
    } catch (error) {
      checkCancellation(opts.signal)
      if (
        !opts.retries ||
        !(
          isFileFailure(error) ||
          error instanceof ExternalStateError ||
          (error instanceof EngineError && (error.code === 'io' || error.code === 'conflict'))
        )
      )
        throw error
      await opts.retries.failed(
        path,
        'recovery',
        error,
        error instanceof ExternalStateError,
        state,
        owner
      )
      for (const name of protectedPaths)
        if (name !== path)
          await opts.retries.failed(
            name,
            'recovery',
            error,
            error instanceof ExternalStateError,
            state,
            owner
          )
    }
  }
  return report
}
