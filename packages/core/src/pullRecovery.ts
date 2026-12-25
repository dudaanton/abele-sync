import { readStaged } from './defer.js'
import {
  currentHeadOwners,
  reconciliationById,
  saveCurrentHeadOwners,
  writeReconciliation,
} from './pullReconciliation.js'
import { AbeleError, normalisePath, validatePath, type ChangeItem } from '@abele/sync-protocol'
import { ExpectedWrites } from './echo.js'
import { ExternalStateError } from './external/state.js'
import { sha256 } from './hash.js'
import {
  changedUnderRead,
  freshFingerprintFile,
  proveAgain,
  pullFingerprintFile,
  type FileSystem,
} from './fs.js'
import type { EngineClient } from './engineClient.js'
import { PullPlacer } from './pullPlace.js'
import type { StateEntry, StateStore } from './state.js'
import { checkCancellation, SyncCancelled } from './cancellation.js'
import { discardPullStage, stageMissing } from './pullStages.js'
import { FileOperationError, isFileFailure, type FileRetries } from './fileRetry.js'
import { PendingPullWrites, type PullRollback } from './pullWrite.js'
import { PeerBaselines, peerPullAllowed, type PeerPublicationAccess } from './peerPublications.js'
import { runPeerRecovery } from './peerEffectQueue.js'
import { pathOccupant } from './pathOccupant.js'
import { pullRecheckPrefix } from './scanHints.js'
import type { ScanFilter } from './scanner.js'
import { transact } from './stateTransaction.js'
import { generationOf, recordPull } from './pullHistory.js'
import { EngineError } from './errors.js'

interface Intent {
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
/**
 * Put the moved base back. An absent destination is not proof of rollback:
 * the source ledger must not survive as evidence of a local deletion.
 */
async function undoMove(
  fs: FileSystem,
  { from, target, base, sourceIdentity }: Intent,
  authorize: () => boolean | Promise<boolean>,
  allowLegacy: boolean
): Promise<'done' | 'absent' | 'held'> {
  if (from === null || (await fs.stat(from)) !== null) return 'done'
  if ((await fs.stat(target)) === null) return 'absent'
  if (base === null) return 'held'
  if (fs.fileIdentity && sourceIdentity === undefined && !allowLegacy) return 'held'
  if (!(await authorize())) return 'held'
  if (
    await fs.conditionalFile?.({
      path: target,
      expected: {
        sha: base.sha,
        size: base.size,
        mtime: base.mtime,
        ...(sourceIdentity === undefined ? {} : { identity: sourceIdentity }),
      },
      effect: { kind: 'move', to: from },
    })
  )
    return 'done'
  const there = await fs.stat(target)
  if (there === null) return 'absent'
  try {
    // Equal bytes can go through normal rename pairing. Unequal bytes need
    // the same provenance check as a save found at the start of recovery.
    return (await proveAgain(() => pullFingerprintFile(fs, target, base, sha256))).sha === base.sha
      ? 'done'
      : 'held'
  } catch (error) {
    if (changedUnderRead(error)) throw new FileOperationError(target, error)
    throw error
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
    return { target, identity, content }
  })
}

/** Settle durable pull effects before scan can classify their missing source as a delete.
 * Replay requires the exact intent, the current ledger base and applicable peer authority.
 */
export async function recoverPendingPullWrites(
  fs: FileSystem,
  state: StateStore,
  fileIds: readonly string[],
  client?: Pick<EngineClient, 'getBlob' | 'openVersion' | 'pathRefusal'>,
  opts: {
    signal?: AbortSignal
    filter?: ScanFilter
    expected?: ExpectedWrites
    retries?: FileRetries
    peerPublications?: PeerPublicationAccess
    currentHeadConnection?: string
    currentHeadMoves?: boolean
    resumeCurrentHead?: boolean
    replay?: { peers: PeerPublicationAccess; pending: (() => Promise<void>)[] }
    log?: (message: string) => void
  } = {}
): Promise<{ held: ChangeItem[] }> {
  const peers = opts.peerPublications
  if (peers?.withEffectTurn) {
    const pending: (() => Promise<void>)[] = []
    const recover = () =>
      recoverPendingPullWrites(fs, state, fileIds, client, {
        ...opts,
        replay: { peers, pending },
        peerPublications: {
          lookup: peers.lookup.bind(peers),
          lookupReconciliation: peers.lookupReconciliation?.bind(peers),
          reconciliationOwner: peers.reconciliationOwner,
          record: peers.record?.bind(peers),
        },
      })
    const report = await runPeerRecovery(peers, recover, opts.signal)
    for (const replay of pending) await replay()
    return report
  }
  const report: { held: ChangeItem[] } = { held: [] }
  const cleanup = new PendingPullWrites(state, fs, true, client, opts.signal)
  await cleanup.recoverCleanup()
  checkCancellation(opts.signal)
  await cleanup.flushCleanup()
  const placerFor = (sequenceKnown: boolean, port = opts.peerPublications) =>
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
        peerPublications: port,
        log: opts.log,
      },
      sha256,
      sequenceKnown
    )
  for (const fileId of fileIds) {
    checkCancellation(opts.signal)
    const raw = await state.getMeta?.(`pull-write:${fileId}`)
    if (raw == null) continue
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
      if (opts.filter?.excluded(intent.wirePath, intent.size!)) continue
      // Placement after a handoff can itself leave an interrupted intent.
      // Continue with the durable owner even when this caller uses legacy recovery.
      const ownerRevision =
        opts.resumeCurrentHead && !opts.currentHeadConnection
          ? (await currentHeadOwners(state)).get(fileId)
          : undefined
      const handoff = ownerRevision === undefined ? null : await reconciliationById(state, fileId)
      const ownerConnection = handoff?.revision === ownerRevision ? handoff?.connection : undefined
      const connection = opts.currentHeadConnection ?? ownerConnection
      if (
        connection &&
        (intent.from !== null
          ? opts.currentHeadMoves || ownerConnection
          : !intent.base || intent.base.path === intent.target)
      ) {
        if (
          intent.heldOrder !== undefined ||
          (await readStaged(state)).some((decision) => decision.file_id === fileId)
        ) {
          report.held.push(change)
          continue
        }
        const allowed = () => !peers || peerPullAllowed(peers, state, change, entry, intent.target)
        if (!(await allowed())) {
          report.held.push(change)
          continue
        }
        if (await placer.adopt(change, entry, true)) {
          await placer.pending.flushCleanup()
          await transact(state, clearRetries)
          continue
        }
        const converted = await transact(state, async (tx) => {
          if (!tx.getMeta || !tx.setMeta)
            throw new EngineError('io', 'reconciliation storage unavailable')
          if (
            (await tx.getMeta(owner)) !== raw ||
            (await readStaged(tx)).some((decision) => decision.file_id === fileId)
          )
            return false
          const existing = await reconciliationById(tx, fileId)
          const owners = await currentHeadOwners(tx)
          if (
            ownerConnection &&
            (existing?.revision !== ownerRevision || owners.get(fileId) !== ownerRevision)
          )
            return false
          if (
            existing &&
            existing.revision !== intent.restriction &&
            existing.revision !== owners.get(fileId)
          )
            return false
          const generation = await generationOf(tx)
          const revision = existing?.revision ?? crypto.randomUUID()
          await writeReconciliation(tx, fileId, {
            schema: 1,
            connection,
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
            ...(intent.from !== null || existing?.interruptedMove
              ? { interruptedMove: true as const }
              : {}),
            ...(intent.from !== null && intent.sourceIdentity
              ? { movedObject: { target: intent.target, identity: intent.sourceIdentity } }
              : existing?.movedObject
                ? { movedObject: existing.movedObject }
                : {}),
            ...(existing?.preservedCopies ? { preservedCopies: existing.preservedCopies } : {}),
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
          await placer.pending.publishCleanup(tx, change, true, 'retain')
          if ((await tx.getMeta(owner)) !== null)
            throw new EngineError('conflict', 'pull intent changed during handoff')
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
      // A completed rollback leaves the edit at its tracked source.
      if (
        intent.moveCompleted &&
        sourcePresent &&
        targetAbsent &&
        (await placer.pending.matching(change, entry)) !== null
      ) {
        if (intent.rollback && from !== null) {
          const { identity, mtime, sha, size } = intent.rollback
          // The old stage or receipt cannot tell whether rollback completed.
          // Prove the current source, including its identity on capable hosts.
          const observed = await proveMoveTarget(fs, from, null, null, opts.signal).catch(
            (error: unknown) => {
              if (changedUnderRead(error) || (error instanceof EngineError && error.code === 'io'))
                throw new FileOperationError(from, error)
              throw error
            }
          )
          if (
            observed.content.sha !== sha ||
            observed.content.size !== size ||
            observed.target.mtime !== mtime ||
            (fs.fileIdentity && observed.identity !== identity)
          ) {
            opts.log?.(`pull: local source changed after rollback of ${path}`)
          }
          if ((await fs.stat(from)) === null || (await fs.stat(intent.target)) !== null)
            throw new FileOperationError(
              path,
              new EngineError('conflict', 'pull paths changed after rollback')
            )
        }
        await placer.pending.retireDecision(change)
        for (const name of [...protectedPaths, `pull-write:${fileId}`])
          await opts.retries?.succeeded(name, 'recovery')
        continue
      }
      const adopted = move && (await placer.adopt(change, entry, true))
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
          const { target, identity, content } = proven
          matchesOnlyBase = content.sha === intent.base.sha && content.sha !== intent.sha
          // A copy with exactly the old base's bytes is equivalent to that base.
          if (content.sha !== intent.base.sha && content.sha !== intent.sha) {
            const sourceMissing = (await fs.stat(intent.from)) === null
            // On a checked host, a completed move plus matching size and mtime
            // lets recovery return the current bytes to the tracked name intact.
            const movedByPull = fs.fileIdentity
              ? identity != null && identity === intent.sourceIdentity
              : intent.moveCompleted === true &&
                target.size === intent.base.size &&
                target.mtime === intent.base.mtime
            if (sourceMissing && !movedByPull) {
              report.held.push(change)
              if (opts.retries) throw new ExternalStateError('recovery-required')
              continue
            }
            // The unfinished pull displaced the tracked name. Return the local
            // bytes to it before the scan can mistake that absence for a deletion.
            if (sourceMissing) {
              const occupant = await pathOccupant(fs, state, intent.from, fileId)
              const rollback = {
                ...content,
                mtime: target.mtime,
                ...(identity == null ? {} : { identity }),
              }
              if (
                (occupant !== null && occupant.fileId !== fileId) ||
                !(await peerAuthority()) ||
                !fs.conditionalFile ||
                !(await placer.pending.markMoveCompleted(change, entry, rollback))
              )
                throw new ExternalStateError('recovery-required')
              // The restored source may have the old size and mtime while
              // carrying edited bytes. Keep verification tied to this base
              // across a crash between the move and the next scan.
              await state.setMeta?.(
                pullRecheckPrefix + fileId,
                JSON.stringify({ path: intent.base.path, versionId: intent.base.versionId })
              )
              if (
                !(await fs.conditionalFile({
                  path: intent.target,
                  expected: rollback,
                  effect: { kind: 'move', to: intent.from },
                }))
              )
                throw new FileOperationError(
                  intent.target,
                  new EngineError('conflict', 'pull paths changed before recovery move')
                )
            }
            await placer.pending.retireDecision(change)
            await opts.retries?.succeeded(path, 'recovery')
            await opts.retries?.succeeded(`pull-write:${fileId}`, 'recovery')
            for (const name of protectedPaths) await opts.retries?.succeeded(name, 'recovery')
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
        (await state.getMeta?.(`pull-write:${fileId}`)) != null
      ) {
        if (intent.stageId !== undefined && (!client?.openVersion || !fs.reopenStage))
          throw new ExternalStateError('recovery-required')
        const deferred = opts.replay
        const resumed = deferred ? placerFor(intent.seq !== undefined, deferred.peers) : placer
        const replay = async () => {
          let failure: { error: unknown } | undefined
          try {
            if (!(await resumed.pending.matching(change, await state.byFileId(fileId)))) return
            await resumed.place(change, intent.sha!, entry, new Map(), new Map())
          } catch (error) {
            failure = { error }
          }
          const settle = async () => {
            if (failure) {
              const { error } = failure
              const gone = error instanceof AbeleError && error.code === 'not_found'
              if (!gone && (!stageMissing(error) || intent.stageId === undefined)) throw error
              // Only the still-current intent can authorize rollback of the moved base.
              const current = await placer.pending.matching(change, await state.byFileId(fileId))
              if (!current) return
              if (gone) {
                if (!(await peerAuthority())) {
                  report.held.push(change)
                  return
                }
                const absent = async () =>
                  (intent.from !== null
                    ? (await fs.stat(intent.from)) === null
                    : intent.base === null) && (await fs.stat(intent.target)) === null
                const outcome = (await absent())
                  ? 'absent'
                  : await undoMove(fs, intent, peerAuthority, !peers)
                if (outcome === 'held') {
                  if (!(await peerAuthority())) {
                    report.held.push(change)
                    return
                  }
                  throw error
                }
                const image = JSON.stringify(current)
                const retiring = JSON.stringify({ ...current, retiring: true })
                await transact(state, async (tx) => {
                  const ledger = await tx.byFileId(fileId)
                  const writes = new PendingPullWrites(tx, fs, true, client)
                  if (
                    JSON.stringify(await writes.matching(change, ledger)) !== image ||
                    (await writes.refused(fileId)) ||
                    !(await peerAuthority())
                  )
                    return
                  const missing = await absent()
                  if (outcome === 'absent' && !missing) return
                  if (missing && ledger) await tx.delete(ledger.path)
                  if (missing || !ledger) await recordPull(tx, change, true)
                  await tx.setMeta?.(owner, retiring)
                  await clearRetries(tx)
                })
                if ((await state.getMeta?.(owner)) !== retiring) {
                  report.held.push(change)
                  opts.log?.(
                    `pull: retrying withdrawal settlement for ${path} after its paths changed`
                  )
                  return
                }
                opts.log?.(`pull: dropping the unfinished download of ${path}: ${error.message}`)
                await retire(retiring)
                return
              }
              for (const id of new Set([intent.stageId, current.stageId]))
                if (id) await discardPullStage(fs, id)
              await placer.pending.clear(fileId, !!current.restriction)
            }
            await finish()
          }
          if (deferred?.peers.withEffectTurn)
            await deferred.peers.withEffectTurn(settle, opts.signal)
          else await settle()
        }
        if (deferred) {
          // Prepare immutable bytes outside both the recovery and installation turns.
          deferred.pending.push(async () => {
            try {
              await replay()
            } catch (error) {
              await failed(error)
            }
          })
        } else await replay()
      } else await finish()
    } catch (error) {
      await failed(error)
    }
  }
  return report
}
