import { AbeleError, normalisePath, validatePath, type ChangeItem } from '@abele/sync-protocol'
import { ExpectedWrites } from './echo.js'
import { ExternalStateError } from './external/state.js'
import { sha256 } from './hash.js'
import { freshFingerprintFile, type FileSystem } from './fs.js'
import type { EngineClient } from './engineClient.js'
import { PullPlacer } from './pullPlace.js'
import type { StateEntry, StateStore } from './state.js'
import { checkCancellation } from './cancellation.js'
import { discardPullStage, stageMissing } from './pullStages.js'
import { isFileFailure, type FileRetries } from './fileRetry.js'
import { PendingPullWrites } from './pullWrite.js'
import { peerPullAllowed, type PeerPublicationAccess } from './peerPublications.js'
import { runPeerRecovery } from './peerEffectQueue.js'

interface Intent {
  sourceIdentity?: string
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
 * Put a file back where it was before an unfinished pull moved it. True when nothing of that
 * move is left: it is back, or what is at the target now is somebody's work and stays there.
 */
async function undoMove(
  fs: FileSystem,
  { from, target, base, sourceIdentity }: Intent,
  authorize: () => boolean | Promise<boolean>,
  allowLegacy: boolean
): Promise<boolean> {
  if (from === null || (await fs.stat(from)) !== null || (await fs.stat(target)) === null)
    return true
  if (base === null) return false
  if (fs.fileIdentity) {
    if (sourceIdentity === undefined && !allowLegacy) return false
    if (sourceIdentity !== undefined && (await fs.fileIdentity(target)) !== sourceIdentity)
      return true
  }
  const { sha, size, mtime } = base
  if (!(await authorize())) return false
  if (
    await fs.conditionalFile?.({
      path: target,
      expected: {
        sha,
        size,
        mtime,
        ...(sourceIdentity === undefined ? {} : { identity: sourceIdentity }),
      },
      effect: { kind: 'move', to: from },
    })
  )
    return true
  const there = await fs.stat(target)
  if (there === null || there.size !== size || there.mtime !== mtime) return true
  if (sourceIdentity !== undefined && (await fs.fileIdentity?.(target)) !== sourceIdentity)
    return true
  return (await freshFingerprintFile(fs, target, sha256)).sha !== sha
}
/** Legacy intents use metadata-only recovery. Stage intents resume their authorized
 * immutable version before ordinary scanning, using the supplied streaming client.
 * Legacy recovery never installs,
 * overwrites, renames or removes a file. The established PullPlacer provenance check
 * requires this exact intent AND its still-current pre-write ledger base.
 */
export async function recoverPendingPullWrites(
  fs: FileSystem,
  state: StateStore,
  fileIds: readonly string[],
  client?: Pick<EngineClient, 'getBlob' | 'openVersion' | 'pathRefusal'>,
  opts: {
    signal?: AbortSignal
    expected?: ExpectedWrites
    retries?: FileRetries
    peerPublications?: PeerPublicationAccess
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
        filter: { excluded: () => false },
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
      await opts.retries.failed(path, 'recovery', error, error instanceof ExternalStateError)
      for (const name of protectedPaths)
        if (name !== path)
          await opts.retries.failed(name, 'recovery', error, error instanceof ExternalStateError)
    }
    try {
      const intent = decodePullIntent(raw, fileId)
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
      // Installation may have committed the ledger before retiring a formerly
      // held stage. Only unresolved refusals remain available to scan/push.
      if (intent.heldOrder !== undefined) {
        report.held.push(change)
        await placer.pending.retain(fileId, undefined, opts.log)
        for (const name of [...protectedPaths, `pull-write:${fileId}`])
          await opts.retries?.succeeded(name, 'recovery')
        continue
      }
      if ((await placer.pending.matching(change, entry)) === null)
        throw new ExternalStateError('recovery-required')
      // Legacy intents cannot distinguish a displaced file from an unrelated occupant.
      if (
        !peers &&
        intent.sourceIdentity !== undefined &&
        intent.from !== null &&
        intent.base !== null &&
        fs.conditionalFile &&
        (await fs.stat(intent.from)) === null &&
        (await state.get(intent.target)) === null
      ) {
        const target = await fs.stat(intent.target)
        if (target !== null) {
          const identity = await fs.fileIdentity?.(intent.target)
          const content = await freshFingerprintFile(fs, intent.target, sha256, opts.signal)
          if (content.sha !== intent.base.sha && content.sha !== intent.sha) {
            // The unfinished pull displaced the tracked name. Return the local
            // bytes to it before the scan can mistake that absence for a deletion.
            if (
              !(await fs.conditionalFile({
                path: intent.target,
                expected: {
                  ...content,
                  mtime: target.mtime,
                  ...(identity == null ? {} : { identity }),
                },
                effect: { kind: 'move', to: intent.from },
              }))
            )
              throw new ExternalStateError('recovery-required')
            await placer.pending.retireDecision(change)
            await opts.retries?.succeeded(path, 'recovery')
            await opts.retries?.succeeded(`pull-write:${fileId}`, 'recovery')
            continue
          }
        }
      }
      if (await peerAuthority()) {
        await placer.adopt(change, entry)
        // Retire the acknowledged alias before deciding whether to replay.
        await placer.pending.flushCleanup()
      }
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
                if (!(await undoMove(fs, intent, peerAuthority, !peers))) {
                  if (!(await peerAuthority())) {
                    report.held.push(change)
                    return
                  }
                  throw error
                }
                opts.log?.(`pull: dropping the unfinished download of ${path}: ${error.message}`)
              }
              for (const id of new Set([intent.stageId, current.stageId]))
                if (id) await discardPullStage(fs, id)
              await placer.pending.clear(fileId)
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
