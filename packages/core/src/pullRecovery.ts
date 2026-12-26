import { keepCopy } from './conflictCopy.js'
import { readStaged } from './defer.js'
import { provenUninstalled } from './pullStages.js'
import {
  currentHeadOwners,
  journalRecoveryRestrictions,
  reconciliationById,
  reconciliationByPath,
  saveCurrentHeadOwners,
  writeReconciliation,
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
  EAGER_READ_CAP,
  freshFingerprintFile,
  proveAgain,
  type FileSystem,
} from './fs.js'
import type { EngineClient } from './engineClient.js'
import { PullPlacer } from './pullPlace.js'
import type { StateEntry, StateStore } from './state.js'
import { checkCancellation, SyncCancelled } from './cancellation.js'
import { FileOperationError, isFileFailure, type FileRetries } from './fileRetry.js'
import { PendingPullWrites, type PullRollback } from './pullWrite.js'
import { PeerBaselines, peerPullAllowed, type PeerPublicationAccess } from './peerPublications.js'
import { runPeerRecovery } from './peerEffectQueue.js'
import { pathOccupant } from './pathOccupant.js'
import type { ScanFilter } from './scanner.js'
import { transact } from './stateTransaction.js'
import { generationOf, olderPull, recordKnown } from './pullHistory.js'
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
    return content
  })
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
  absentIntents?: Set<string>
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
  client?: Pick<EngineClient, 'getBlob' | 'openVersion' | 'pathRefusal'>,
  opts: PullRecoveryOptions = {}
) {
  return recoverPullWrites(fs, state, fileIds, client, opts, null)
}

async function recoverPullWrites(
  fs: FileSystem,
  state: StateStore,
  fileIds: readonly string[],
  client: Parameters<typeof recoverPendingPullWrites>[3],
  opts: PullRecoveryOptions,
  connection: string | null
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
        connection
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
      if (intent.compatibilityHandoff) continue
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
      // The completed effect for a pure rename is the name itself. There is
      // no incoming body to overwrite an edit made at the new spelling.
      if (
        connection === null &&
        !peers &&
        intent.moveCompleted &&
        !intent.stageId &&
        !intent.receiptId &&
        !intent.rollback &&
        intent.seq !== undefined &&
        entry?.path === intent.from &&
        entry.versionId === intent.base?.versionId &&
        intent.sha === entry.sha &&
        intent.size === entry.size &&
        caseKey(entry.path) !== caseKey(intent.target) &&
        (await fs.stat(intent.target)) !== null &&
        (!fs.fileIdentity ||
          (intent.sourceIdentity !== undefined &&
            (await fs.fileIdentity(intent.target)) === intent.sourceIdentity))
      ) {
        const retired = await placer.pending.retireDecisions(
          [change],
          undefined,
          undefined,
          async (tx) => {
            const target = await fs.stat(intent.target)
            if (
              target === null ||
              (fs.fileIdentity &&
                (await fs.fileIdentity(intent.target)) !== intent.sourceIdentity) ||
              (await tx.getMeta?.(owner)) !== raw ||
              (await tx.byFileId(fileId))?.versionId !== entry.versionId ||
              (await pathOccupant(fs, tx, intent.target, fileId)) !== null ||
              (await overlaps(tx)) ||
              (await journalRecoveryRestrictions(tx))(fileId, protectedPaths)
            )
              throw new ExternalStateError('recovery-required')
            await tx.delete(entry.path)
            await tx.put({
              ...entry,
              path: intent.target,
              wirePath: intent.wirePath,
              versionId: intent.versionId,
              // The completed rename proves the name, so verify the bytes on the next scan.
              mtime: target.mtime === 0 ? 1 : 0,
              ctime: undefined,
            })
            await recordKnown(tx, change, await generationOf(tx))
          }
        )
        if (!retired.held.length) {
          await transact(state, clearRetries)
          continue
        }
      }
      if (
        connection === null &&
        !peers &&
        client &&
        intent.heldOrder === undefined &&
        !intent.rollback &&
        intent.from !== null &&
        intent.sha !== null &&
        intent.size !== null &&
        entry?.path === intent.from &&
        entry.versionId === intent.base?.versionId &&
        fs.pathKey &&
        (intent.stageId
          ? !!client.openVersion
          : (!intent.receiptId && fs.pathKey(intent.from) === fs.pathKey(intent.target)) ||
            (intent.seq === undefined &&
              intent.size <= EAGER_READ_CAP &&
              kindOf(intent.from, '') === 'attachment' &&
              kindOf(intent.wirePath, '') === 'attachment' &&
              (caseKey(intent.from) !== caseKey(intent.target) ||
                (await fs.stat(intent.target)) === null))) &&
        !opts.filter?.excluded(intent.wirePath, intent.size) &&
        !(await readStaged(state)).some((decision) => decision.file_id === fileId)
      ) {
        const onePhysicalName = fs.pathKey(intent.from) === fs.pathKey(intent.target)
        let actualTarget = false
        if (onePhysicalName) {
          for await (const file of fs.list()) {
            checkCancellation(opts.signal)
            if (file.path === intent.target) {
              actualTarget = true
              break
            }
          }
        }
        const targetStat = await fs.stat(intent.target)
        const target = targetStat
          ? await proveMoveTarget(fs, intent.target, null, entry, opts.signal)
          : null
        const source = onePhysicalName
          ? target
          : (await fs.stat(intent.from))
            ? await proveMoveTarget(fs, intent.from, null, entry, opts.signal)
            : null
        const sourceIsBase = source?.sha === entry.sha && source.size === entry.size
        const targetIsBase = target?.sha === entry.sha && target.size === entry.size
        const distinctAlias = !onePhysicalName && caseKey(intent.from) === caseKey(intent.target)
        const fetched = new Map<string, Uint8Array>()
        let recoverBufferedTarget =
          !intent.stageId && !onePhysicalName && (!target || (targetIsBase && !distinctAlias))
        if (recoverBufferedTarget) {
          const incoming = await client.getBlob(intent.sha).catch((error: unknown) => {
            if (error instanceof AbeleError && error.code === 'not_found') return null
            throw error
          })
          if (incoming === null) {
            recoverBufferedTarget = false
          } else {
            if (incoming.length !== intent.size || (await sha256(incoming)) !== intent.sha) {
              report.held.push(change)
              continue
            }
            fetched.set(intent.sha, incoming)
            if (
              !target &&
              sourceIsBase &&
              (!fs.fileIdentity ||
                (intent.sourceIdentity !== undefined &&
                  (await fs.fileIdentity(intent.from)) === intent.sourceIdentity))
            ) {
              if ((await placer.place(change, intent.sha, entry, fetched, new Map())) !== true)
                report.held.push(change)
              else {
                await placer.pending.flushCleanup()
                await transact(state, clearRetries)
              }
              continue
            }
          }
        }
        if (
          distinctAlias &&
          sourceIsBase &&
          target &&
          !targetIsBase &&
          (target.sha !== intent.sha || target.size !== intent.size)
        ) {
          // The source is still tracked and the other spelling is independent.
          // The private stage cannot authorize replacing that second file.
          const retired = await placer.pending.retireDecision(change)
          if (!retired.held.length) {
            await transact(state, clearRetries)
            continue
          }
        } else if (
          recoverBufferedTarget ||
          (onePhysicalName && actualTarget && targetIsBase) ||
          (distinctAlias && source !== null && !sourceIsBase && targetIsBase) ||
          (!!intent.stageId &&
            !onePhysicalName &&
            !target &&
            (!sourceIsBase ||
              intent.sourceIdentity === undefined ||
              (await fs.fileIdentity?.(intent.from)) !== intent.sourceIdentity))
        ) {
          // The baseline at the destination can keep its stage. An empty
          // destination needs fresh placement authority and no source effect.
          const moved = targetIsBase
            ? {
                ...entry,
                path: intent.target,
                wirePath: intent.wirePath,
                ...(recoverBufferedTarget && targetStat
                  ? { mtime: targetStat.mtime, ctime: undefined }
                  : {}),
              }
            : null
          if (
            !moved &&
            intent.stageId &&
            kindOf(intent.wirePath, '') === 'note' &&
            intent.sha === entry.sha
          ) {
            const stage = await fs.reopenStage?.(intent.stageId)
            if (!stage || stage.offset !== intent.size)
              throw new ExternalStateError('recovery-required')
            await stage.seal({ sha: intent.sha, size: intent.size })
          }
          const rebound = await transact(state, async (tx) => {
            const occupant = await pathOccupant(fs, tx, intent.target, fileId)
            if (
              (await tx.getMeta?.(owner)) !== raw ||
              (await tx.byFileId(fileId))?.versionId !== entry.versionId ||
              (occupant !== null && occupant.fileId !== fileId) ||
              (await overlaps(tx)) ||
              (await readStaged(tx)).some((decision) => decision.file_id === fileId) ||
              (await journalRecoveryRestrictions(tx))(fileId, protectedPaths)
            )
              return false
            const writes = new PendingPullWrites(tx, fs, intent.seq !== undefined, client)
            // Transfer superseded artifacts to the cleanup chain unless
            // the rebound destination can resume the same private stage.
            if (!moved || recoverBufferedTarget)
              await tx.setMeta!(owner, JSON.stringify({ ...intent, compatibilityHandoff: true }))
            await writes.prepare(
              change,
              moved,
              intent.target,
              null,
              moved ? intent.stageId : undefined
            )
            if ((await writes.matching(change, moved))?.from !== null) return false
            await tx.delete(entry.path)
            if (moved) await tx.put(moved)
            return true
          })
          if (rebound) {
            if ((await placer.place(change, intent.sha, moved, fetched, new Map())) !== true)
              report.held.push(change)
            else {
              if (!moved || recoverBufferedTarget) await placer.pending.recoverCleanup(false)
              await placer.pending.flushCleanup()
              await transact(state, clearRetries)
            }
            continue
          }
        }
      }
      if (connection !== null || intent.rollback) {
        if (
          intent.heldOrder !== undefined ||
          (await readStaged(state)).some((decision) => decision.file_id === fileId)
        ) {
          report.held.push(change)
          continue
        }
        const allowed = () => !peers || peerPullAllowed(peers, state, change, entry, intent.target)
        let priorPeerBase: { entry: StateEntry; seq: number } | undefined
        if (!(await allowed())) {
          // A stopped peer's move can already have been completed by this
          // connection. A crash before publication leaves our receipt and
          // both restrictions. Admit only ledger settlement from that receipt.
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
            previous.incoming?.versionId === intent.versionId &&
            previous.incoming.sha === intent.sha &&
            previous.incoming.size === intent.size &&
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
          // A peer installed a newer source version before this ledger moved
          // a different object. Import its baseline without adopting the move.
          const proof = await peers?.lookup({ fileId })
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
          } else {
            report.held.push(change)
            continue
          }
        }
        if (!priorPeerBase && (await placer.adopt(change, entry, true))) {
          await placer.pending.flushCleanup()
          await transact(state, clearRetries)
          continue
        }
        const uninstalledCreate =
          intent.base === null && intent.from === null && (await provenUninstalled(fs, intent))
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
          if (
            existing &&
            existing.revision !== intent.restriction &&
            existing.revision !== owners.get(fileId)
          )
            return false
          const generation = await generationOf(tx)
          if (priorPeerBase) {
            const current = await tx.byFileId(fileId)
            if (current?.path !== entry?.path || current?.versionId !== entry?.versionId)
              return false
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
          await writeReconciliation(tx, fileId, {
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
            artifacts: [
              ...(intent.stageId ? [{ kind: 'stage' as const, id: intent.stageId }] : []),
              ...(intent.receiptId ? [{ kind: 'receipt' as const, id: intent.receiptId }] : []),
            ],
          })
          owners.set(fileId, revision)
          await saveCurrentHeadOwners(tx, owners)
          if (intent.stageId || (intent.format === undefined && intent.from !== null)) {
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
        else opts.log?.(`pull: handed ${path} to current-head recovery`)
        continue
      }

      if (peers && entry === null) {
        const key = { fileId }
        const proof = await peers.lookup(key)
        if (
          proof.status === 'removed' &&
          proof.seq > change.seq &&
          proof.generation === (await generationOf(state))
        ) {
          // A pending create can have neither a public path nor a ledger row.
          // Reconcile its tombstone by identity before replaying a sealed stage.
          const baselines = new PeerBaselines(
            peers,
            fs,
            state,
            opts.filter ?? { excluded: () => false },
            opts.signal
          )
          await baselines.reconcile(key)
          if ((await state.getMeta?.(owner)) === null) await transact(state, clearRetries)
          else {
            report.held.push(change)
            opts.log?.(`pull: ${path} awaits proof that its private write can be retired`)
          }
          continue
        }
      }
      if (peers && (await placer.pending.retireUnwrittenCreate(fileId))) {
        await opts.retries?.succeeded(path, 'recovery')
        await opts.retries?.succeeded(`pull-write:${fileId}`, 'recovery')
        continue
      }
      const peerAuthority = () =>
        !opts.peerPublications ||
        peerPullAllowed(opts.peerPublications, state, change, entry, intent.target)
      const handoff = async () => {
        const converted = await recoverPullIntents(fs, state, [fileId], client, opts)
        report.held.push(...converted.held)
        // A compatibility caller may be finishing an earlier stage decision.
        // Reload the committed cleanup owner before acknowledging its bytes.
        await cleanup.recoverCleanup(false)
        await cleanup.flushCleanup()
      }
      if (!(await peerAuthority())) {
        report.held.push(change)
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
      const from = intent.base === null ? null : intent.from
      const move = from !== null
      const sourcePresent = from !== null && (await fs.stat(from)) !== null
      const targetAbsent = move && (await fs.stat(intent.target)) === null
      const pathsAbsent = move && !sourcePresent && targetAbsent
      // A completed rename marker with only the source present owns no destination.
      if (
        intent.moveCompleted &&
        sourcePresent &&
        targetAbsent &&
        (await placer.pending.matching(change, entry)) !== null
      ) {
        await placer.pending.retireDecision(change)
        for (const name of [...protectedPaths, `pull-write:${fileId}`])
          await opts.retries?.succeeded(name, 'recovery')
        continue
      }
      // Legacy standalone moves can settle from the exact durable destination
      // fingerprint. Ledger adoption leaves any recreated source on disk.
      const adopted =
        move &&
        (await placer.adopt(
          change,
          entry,
          true,
          !peers &&
            intent.seq === undefined &&
            intent.heldOrder === undefined &&
            caseKey(from) !== caseKey(intent.target)
        ))
      // Installation may have committed the ledger before retiring a formerly
      // held stage. Only unresolved refusals remain available to scan/push.
      if (!adopted && !pathsAbsent && intent.heldOrder !== undefined) {
        report.held.push(change)
        await placer.pending.retain(fileId, undefined, opts.log)
        for (const name of [...protectedPaths, `pull-write:${fileId}`])
          await opts.retries?.succeeded(name, 'recovery')
        continue
      }
      if (!adopted && (await placer.pending.matching(change, entry)) === null)
        throw new ExternalStateError('recovery-required')
      let matchesOnlyBase = false
      if (
        !adopted &&
        intent.from !== null &&
        intent.base !== null &&
        (await pathOccupant(fs, state, intent.target, fileId)) === null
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
          matchesOnlyBase = proven.sha === intent.base.sha && proven.sha !== intent.sha
          if (proven.sha !== intent.base.sha && proven.sha !== intent.sha) {
            if (
              !peers &&
              entry &&
              client &&
              fs.conditionalFile &&
              !intent.stageId &&
              intent.sourceIdentity !== undefined &&
              intent.sha !== null &&
              intent.size !== null &&
              intent.size <= EAGER_READ_CAP &&
              kindOf(intent.wirePath, '') === 'attachment' &&
              caseKey(intent.from) !== caseKey(intent.target) &&
              !opts.filter?.excluded(intent.wirePath, intent.size) &&
              (await fs.stat(intent.from)) === null
            ) {
              const target = await fs.stat(intent.target)
              if (target && (await fs.fileIdentity?.(intent.target)) === intent.sourceIdentity) {
                const bytes = await client.getBlob(intent.sha).catch((error: unknown) => {
                  if (error instanceof AbeleError && error.code === 'not_found') return null
                  throw error
                })
                if (bytes && bytes.length === intent.size && (await sha256(bytes)) === intent.sha) {
                  const copy = await keepCopy(
                    {},
                    fs,
                    opts.filter,
                    {
                      path: intent.target,
                      label: '',
                      content: { ...proven, mtime: target.mtime, identity: intent.sourceIdentity },
                    },
                    { state, authorize: async () => (await state.getMeta?.(owner)) === raw }
                  )
                  const retained = await proveMoveTarget(fs, copy, proven, null, opts.signal)
                  if (
                    retained.sha === proven.sha &&
                    retained.size === proven.size &&
                    (await state.getMeta?.(owner)) === raw &&
                    (await fs.stat(intent.from)) === null &&
                    (await fs.conditionalFile({
                      path: intent.target,
                      expected: { ...proven, mtime: target.mtime, identity: intent.sourceIdentity },
                      effect: { kind: 'remove' },
                    })) &&
                    (await placer.place(
                      change,
                      intent.sha,
                      entry,
                      new Map([[intent.sha, bytes]]),
                      new Map()
                    )) === true
                  ) {
                    await transact(state, clearRetries)
                    continue
                  }
                }
              }
            }
            await handoff()
            continue
          }
        }
      }
      if (!adopted && !matchesOnlyBase && !pathsAbsent) await placer.adopt(change, entry)
      // Adoption may have settled the ledger and discarded the stage. Retire
      // its acknowledged alias before deciding whether installation needs replay.
      await placer.pending.flushCleanup()
      const finish = async () => {
        await placer.pending.flushCleanup()
        const remaining = await state.getMeta?.(`pull-write:${fileId}`)
        if (
          remaining != null &&
          (!(await peerAuthority()) ||
            (intent.from !== null &&
              intent.sourceIdentity !== undefined &&
              (await fs.stat(intent.from)) === null &&
              (await fs.stat(intent.target)) !== null &&
              (await fs.fileIdentity?.(intent.target)) !== intent.sourceIdentity))
        ) {
          report.held.push(change)
          return
        }
        if (remaining != null && decodePullIntent(remaining, fileId).heldOrder === undefined)
          throw new ExternalStateError('recovery-required')
        await opts.retries?.succeeded(path, 'recovery')
        await opts.retries?.succeeded(`pull-write:${fileId}`, 'recovery')
        for (const name of protectedPaths) await opts.retries?.succeeded(name, 'recovery')
      }
      if (
        (intent.stageId !== undefined || (intent.from !== null && client !== undefined)) &&
        (await state.getMeta?.(owner)) != null
      ) {
        await handoff()
      } else await finish()
    } catch (error) {
      await failed(error)
    }
  }
  return report
}
