import {
  currentHeadOwners,
  reconciliationById,
  reconciliationByPath,
  releaseReconciliation,
  writeReconciliation,
  type ReconciliationRecord,
} from './pullReconciliation.js'
import { generationOf } from './pullHistory.js'
import { ScanWork } from './scanWork.js'
import { checkCancellation } from './cancellation.js'
import { decodePullIntent } from './pullRecovery.js'
import { hostPathRefusal, pathAdmission } from './pathAdmission.js'
import type { ChangeItem } from '@abele/sync-protocol'
import { EngineError } from './errors.js'
import type { StateEntry, StateStore } from './state.js'
import { replayAuthority } from './replayAuthority.js'
import { pathOccupant } from './pathOccupant.js'
import type { FileInfo, FileSystem } from './fs.js'
import { discardPullStage, provenUninstalled } from './pullStages.js'
import { DEFERRED_KEY, parse, type Filed } from './deferredFile.js'
import { commitAppliedSettlement } from './settlement.js'
import { afterStateCommit, transact } from './stateTransaction.js'
import { pathRefusal } from './placementRefusal.js'
import type { EngineClient } from './engineClient.js'
import { hasStoredDirectoryRefusals } from './v2Directories.js'

export type PullRollback = Pick<StateEntry, 'sha' | 'size' | 'mtime'> & { identity?: string }

/** Intent saved before a pull touches the disk, retired atomically with its ledger update. */
interface PendingPullWrite {
  format?: 2
  compatibilityHandoff?: true
  restriction?: string
  sourceIdentity?: string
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

const keyFor = (fileId: string): string => `pull-write:${fileId}`
export { keyFor as pullWriteKey }
const ENTRY_FIELDS = ['path', 'wirePath', 'fileId', 'versionId', 'sha', 'size', 'mtime'] as const
const sameEntry = (a: StateEntry | null, b: StateEntry | null): boolean =>
  a === null || b === null ? a === b : ENTRY_FIELDS.every((key) => a[key] === b[key])

export function isUnreceiptedMove(
  pending: PendingPullWrite
): pending is PendingPullWrite & { from: string; base: StateEntry } {
  return (
    pending.from !== null &&
    pending.stageId === undefined &&
    pending.receiptId === undefined &&
    pending.base !== null &&
    pending.base.sha === pending.sha
  )
}

type Decision = Pick<ChangeItem, 'file_id' | 'version_id'>
type PullCleanup = {
  key: string
  pending: PendingPullWrite
  publication?: boolean
  acknowledged: boolean
  done: boolean
}
export interface DecisionRetirement {
  held: Decision[]
}

/** A store without durable metadata cannot prove a previous process's write; never infer it. */
export class PendingPullWrites {
  private decisionIndex?: { image: string | null; versions: Set<string> }
  private cleanups = new Map<string, PullCleanup[]>()
  constructor(
    private readonly state: StateStore,
    private readonly fs?: FileSystem,
    private readonly sequenceKnown = true,
    private readonly client: Pick<EngineClient, 'pathRefusal'> = {},
    private readonly signal?: AbortSignal
  ) {}

  inTransaction(tx: StateStore): PendingPullWrites {
    const writes = new PendingPullWrites(tx, this.fs, this.sequenceKnown, this.client, this.signal)
    writes.cleanups = this.cleanups
    return writes
  }

  /** Include durable intent names even when the caller no longer has its old base. */
  async refused(
    fileId: string,
    extra: Array<string | null | undefined> = [],
    base?: StateEntry | null,
    admit = true
  ) {
    // Most runs have no directory refusals. Revalidate that durable image once
    // per boundary before loading intent/ledger/decision names unnecessarily.
    if (
      !this.fs?.[pathAdmission] &&
      !this.client.pathRefusal &&
      !(await hasStoredDirectoryRefusals(this.state))
    )
      return
    const pending = await this.read(fileId)
    const destination = extra[0] ?? pending?.target
    if (admit && this.fs && destination) {
      const host = hostPathRefusal(this.fs, destination)
      if (host) return host
    }
    const current = await this.state.byFileId(fileId)
    const paths = [
      ...extra,
      base?.path,
      base?.wirePath,
      current?.path,
      current?.wirePath,
      pending?.wirePath,
      pending?.target,
      pending?.from,
      pending?.base?.path,
      pending?.base?.wirePath,
    ]
    {
      const filed = parse((await this.state.getMeta?.(DEFERRED_KEY)) ?? null)
      for (const item of filed.staged)
        if (item.change.file_id === fileId) paths.push(item.change.path, item.change.prev_path)
    }
    return pathRefusal(
      this.client,
      this.state,
      new Set(paths.filter((path): path is string => path != null)),
      admit ? destination : null
    )
  }

  async prepare(
    change: ChangeItem,
    base: StateEntry | null,
    target: string,
    from: string | null,
    stageId?: string | null,
    receiptId?: string,
    sourceIdentity?: string,
    moveCompleted?: true,
    connection?: string
  ): Promise<void> {
    if (await this.refused(change.file_id, [change.path, change.prev_path, target, from], base))
      return
    if (this.state.getMeta === undefined || this.state.setMeta === undefined) {
      if (connection && base !== null)
        throw new EngineError('io', 'reconciliation storage unavailable')
      return
    }
    const owner = this.state.effectOwner?.()
    const pending: PendingPullWrite = {
      format: 2,
      ...(sourceIdentity === undefined ? {} : { sourceIdentity }),
      ...(moveCompleted === undefined ? {} : { moveCompleted }),
      ...(this.sequenceKnown ? { seq: change.seq } : {}),
      ...(receiptId === undefined ? {} : { receiptId }),
      ...(stageId == null ? {} : { stageId }),
      ...(owner === undefined ? {} : { owner }),
      fileId: change.file_id,
      versionId: change.version_id,
      wirePath: change.path,
      sha: change.sha,
      size: change.size,
      mtime: change.mtime,
      target,
      from,
      base,
    }
    const transferArtifacts = async (tx: StateStore, previous: PendingPullWrite | null) => {
      if (!previous) return
      if (
        !previous.retiring &&
        !previous.compatibilityHandoff &&
        previous.versionId === pending.versionId &&
        previous.target === pending.target &&
        previous.wirePath === pending.wirePath &&
        previous.sha === pending.sha &&
        previous.size === pending.size &&
        previous.mtime === pending.mtime
      ) {
        if (previous.receiptId !== undefined) pending.receiptId ??= previous.receiptId
        if (stageId === undefined && previous.stageId !== undefined)
          pending.stageId ??= previous.stageId
      }
      const superseded = {
        ...previous,
        receiptId: previous.receiptId === pending.receiptId ? undefined : previous.receiptId,
        stageId: previous.stageId === pending.stageId ? undefined : previous.stageId,
      }
      if (!superseded.receiptId && !superseded.stageId) return
      await this.enqueueCleanup(tx, superseded)
      return superseded
    }
    if (connection && base !== null) {
      await transact(this.state, async (tx) => {
        const previous = await new PendingPullWrites(tx).read(change.file_id, true)
        const superseded = await transferArtifacts(tx, previous)
        const handoff = (await currentHeadOwners(tx)).get(change.file_id)
        if (handoff) {
          const restriction = await reconciliationById(tx, change.file_id)
          if (restriction?.revision !== handoff)
            throw new EngineError('conflict', 'current-head placement lost its restriction')
          const added = [...new Set([target, base.path, from])].filter(
            (path): path is string => path !== null && !restriction.paths.includes(path)
          )
          // A later rename may select a new target. Publish its restriction
          // with the intent, before any public filesystem effect.
          for (const path of added) {
            if ((await reconciliationByPath(tx, path)).some((row) => row.fileId !== change.file_id))
              throw new EngineError('conflict', 'current-head placement path is restricted')
          }
          const artifacts =
            superseded &&
            (superseded.restriction === undefined || superseded.restriction === handoff)
              ? this.remainingArtifacts(restriction, superseded)
              : restriction.artifacts
          if (added.length || artifacts.length !== restriction.artifacts.length)
            await writeReconciliation(tx, change.file_id, {
              ...restriction,
              paths: [...restriction.paths, ...added],
              artifacts,
            })
          await tx.setMeta!(keyFor(change.file_id), JSON.stringify(pending))
          return
        }
        pending.restriction =
          previous &&
          !previous.retiring &&
          !previous.compatibilityHandoff &&
          previous.versionId === change.version_id &&
          previous.from === from &&
          previous.target === target &&
          sameEntry(previous.base, base)
            ? (previous.restriction ?? crypto.randomUUID())
            : crypto.randomUUID()
        const artifacts = [
          ...(pending.stageId ? [{ kind: 'stage' as const, id: pending.stageId }] : []),
          ...(pending.receiptId ? [{ kind: 'receipt' as const, id: pending.receiptId }] : []),
        ]
        await writeReconciliation(tx, change.file_id, {
          schema: 1,
          connection,
          generation: await generationOf(tx),
          revision: pending.restriction,
          fileId: change.file_id,
          paths: [...new Set([target, base.path, ...(from === null ? [] : [from])])],
          ...(from !== null &&
            sourceIdentity !== undefined && {
              interruptedMove: true as const,
              movedObject: { target, identity: sourceIdentity },
            }),
          ...(from === null &&
            sourceIdentity !== undefined && { baselineIdentity: sourceIdentity }),
          baseline: base,
          incoming:
            change.sha === null || change.size === null
              ? null
              : { versionId: change.version_id, sha: change.sha, size: change.size },
          artifacts,
        })
        await tx.setMeta!(keyFor(change.file_id), JSON.stringify(pending))
      })
    } else {
      const previous = await this.read(change.file_id, true)
      if (previous?.stageId || previous?.receiptId) {
        // A host can report the same stage before allocation and again on
        // return. Its already durable intent needs no publication boundary.
        if (JSON.stringify(previous) === JSON.stringify(pending)) return
        await transact(this.state, async (tx) => {
          await transferArtifacts(tx, await new PendingPullWrites(tx).read(change.file_id, true))
          await tx.setMeta!(keyFor(change.file_id), JSON.stringify(pending))
        })
      } else await this.state.setMeta(keyFor(change.file_id), JSON.stringify(pending))
    }
  }

  async markMoveCompleted(change: ChangeItem, base: StateEntry | null): Promise<boolean> {
    if (!this.state.getMeta || !this.state.setMeta) return true
    const pending = await this.matching(change, base)
    if (!pending?.from || pending.retiring || (await this.refused(change.file_id))) return false
    if (!pending.moveCompleted)
      await this.state.setMeta?.(
        keyFor(change.file_id),
        JSON.stringify({ ...pending, moveCompleted: true })
      )
    return true
  }

  async matching(change: ChangeItem, base: StateEntry | null): Promise<PendingPullWrite | null> {
    const pending = await this.read(change.file_id)
    if (
      pending === null ||
      pending.versionId !== change.version_id ||
      pending.wirePath !== change.path ||
      pending.sha !== change.sha ||
      pending.size !== change.size ||
      pending.mtime !== change.mtime ||
      !sameEntry(pending.base, base)
    )
      return null
    return pending
  }

  /** A saved action must not become fresh work merely because its base no longer
   * matches. Check every adoption/placement path, and again inside publication. */
  async authorizes(change: ChangeItem, base: StateEntry | null, target: string): Promise<boolean> {
    const saved = await this.read(change.file_id)
    if (saved === null || saved.versionId !== change.version_id) return true
    const current = await this.state.byFileId(change.file_id)
    return (
      saved.target === target &&
      sameEntry(base, current) &&
      (await this.matching(change, current)) !== null &&
      replayAuthority(
        change.file_id,
        saved.base,
        current,
        await pathOccupant(this.fs, this.state, target, change.file_id)
      )
    )
  }

  /** A replay whose ledger already landed needs no recovery, but must retire its own intent. */
  async stageId(change: ChangeItem): Promise<string | undefined> {
    const pending = await this.read(change.file_id)
    return pending?.versionId === change.version_id ? pending.stageId : undefined
  }
  async receiptId(change: ChangeItem): Promise<string | undefined> {
    const pending = await this.read(change.file_id)
    return pending?.versionId === change.version_id ? pending.receiptId : undefined
  }
  async settled(change: ChangeItem, discard?: (id: string) => Promise<void>): Promise<void> {
    if (await this.refused(change.file_id, [change.path, change.prev_path])) return
    // Publication already landed. Leave durable cleanup owners for reload
    // instead of aborting the caller before it acknowledges that placement.
    if (this.signal?.aborted) return
    for (const cleanup of this.cleanups.get(change.file_id) ?? []) {
      if (
        !cleanup.publication ||
        cleanup.pending.versionId !== change.version_id ||
        !cleanup.acknowledged ||
        cleanup.done
      )
        continue
      await this.discardCleanup(cleanup, discard)
    }
    const pending = await this.read(change.file_id)
    if (
      this.cleanups
        .get(change.file_id)
        ?.some((row) => row.publication && row.pending.versionId === change.version_id)
    )
      return
    if (pending?.versionId === change.version_id) await this.retire(pending, discard)
  }

  /** Transfer private-byte ownership in the ledger's existing durable commit.
   * Nested savepoints may clear the installation intent, but cannot authorize
   * byte cleanup until their outermost host commit acknowledges this record. */
  async publishCleanup(
    tx: StateStore,
    change: ChangeItem,
    underTurn = false,
    restriction: 'release' | 'retain' = 'release',
    // Startup validated the live intent and claimed this revision in this transaction.
    handedOffClaim?: ReconciliationRecord
  ): Promise<void> {
    const current = new PendingPullWrites(tx, this.fs, this.sequenceKnown, this.client)
    if (await current.refused(change.file_id, [change.path, change.prev_path])) return
    const pending = await current.read(change.file_id)
    if (!pending || pending.versionId !== change.version_id) return
    // Held installations retain their exact decision order until recovery has
    // retired the decision and its stage together. Ordinary first pulls can
    // transfer ownership to the batched cleanup chain instead.
    if (pending.heldOrder !== undefined && !underTurn) return
    if (pending.restriction && restriction === 'release')
      await releaseReconciliation(tx, pending.fileId, pending.restriction)
    if (pending.stageId) pending.retiring = true
    await this.enqueueCleanup(tx, pending, true)
    // Legacy stage replay keeps a retirement alias until discard. With a turn,
    // the cleanup record owns the stage as soon as the ledger acknowledges it.
    if (pending.stageId && !underTurn)
      await tx.setMeta!(keyFor(pending.fileId), JSON.stringify(pending))
    // The restriction policy was applied above. clear() would also release
    // a restriction that has just been handed to current-head recovery.
    else {
      await tx.setMeta!(keyFor(pending.fileId), null)
      if (handedOffClaim) await this.unlinkTransferredArtifacts(tx, handedOffClaim, pending)
    }
  }

  /** Revoke older placement authority alongside authoritative scope loss. */
  async revokeDeparted(
    tx: StateStore,
    fileId: string,
    sequence: number,
    generation: string | null
  ): Promise<boolean> {
    const current = new PendingPullWrites(tx, this.fs, this.sequenceKnown, this.client)
    const pending = await current.read(fileId)
    if (
      !pending ||
      pending.heldOrder !== undefined ||
      pending.seq === undefined ||
      pending.seq > sequence ||
      (await current.refused(fileId)) ||
      (await generationOf(tx)) !== generation ||
      parse((await tx.getMeta?.(DEFERRED_KEY)) ?? null).staged.some(
        ({ change }) => change.file_id === fileId
      )
    )
      return false
    // A move can leave bytes at either public name. Leave it to current-head
    // recovery unless the departure has already cleared both names.
    if (
      pending.from !== null &&
      (!this.fs ||
        (await this.fs.stat(pending.from)) !== null ||
        (await this.fs.stat(pending.target)) !== null)
    )
      return false
    if (pending.restriction) await releaseReconciliation(tx, fileId, pending.restriction)
    await this.enqueueCleanup(tx, pending)
    await tx.setMeta!(keyFor(fileId), null)
    return true
  }

  private async enqueueCleanup(
    tx: StateStore,
    pending: PendingPullWrite,
    publication = false
  ): Promise<void> {
    const key = `pull-cleanup:${crypto.randomUUID()}`
    const next = await tx.getMeta!('pull-cleanup-head')
    await tx.setMeta!(key, JSON.stringify({ pending, next }))
    await tx.setMeta!('pull-cleanup-head', key)
    const cleanup = { key, pending, publication, acknowledged: false, done: false }
    // A live publication must recognize its retirement alias even inside a
    // savepoint. Other transfers only enter the batch after durable commit.
    if (publication) this.trackCleanup(cleanup)
    afterStateCommit(tx, () => {
      cleanup.acknowledged = true
      if (!publication) this.trackCleanup(cleanup)
    })
  }

  private trackCleanup(cleanup: PullCleanup): void {
    const id = cleanup.pending.fileId
    const group = this.cleanups.get(id) ?? []
    group.push(cleanup)
    this.cleanups.set(id, group)
  }

  private async discardCleanup(
    cleanup: PullCleanup,
    discard?: (id: string) => Promise<void>
  ): Promise<void> {
    const { pending } = cleanup
    checkCancellation(this.signal)
    if (pending.stageId) {
      if (discard) await discard(pending.stageId)
      else await discardPullStage(this.fs!, pending.stageId)
    }
    checkCancellation(this.signal)
    if (pending.receiptId) await this.fs!.discardInstallation?.(pending.receiptId)
    cleanup.done = true
  }

  /** One acknowledgement batch per pull, never two extra commits per file. */
  async flushCleanup(): Promise<void> {
    if (this.signal?.aborted) return
    const done = new Map<string, PendingPullWrite>()
    const work = new ScanWork({ signal: this.signal })
    for (const group of this.cleanups.values()) {
      await work.step()
      for (const row of group)
        if (
          row.acknowledged &&
          !(await this.refused(row.pending.fileId, [
            row.pending.wirePath,
            row.pending.target,
            row.pending.from,
          ]))
        ) {
          if (!row.done) await this.discardCleanup(row)
          done.set(row.key, row.pending)
        }
    }
    if (!done.size) return
    await commitAppliedSettlement(
      this.state,
      async () => ({ reached: await this.state.getCursor(), firstUnresolved: null }),
      async (tx) => {
        let previous: { key: string; pending: PendingPullWrite; next: string | null } | null = null
        for await (const row of this.cleanupRecords(tx)) {
          checkCancellation(this.signal)
          if (
            JSON.stringify(done.get(row.key)) !== JSON.stringify(row.pending) ||
            (await new PendingPullWrites(tx, this.fs, this.sequenceKnown, this.client).refused(
              row.pending.fileId,
              [row.pending.wirePath, row.pending.target, row.pending.from]
            ))
          ) {
            done.delete(row.key)
            previous = row
            continue
          }
          await tx.setMeta!(row.key, null)
          if (
            row.pending.stageId &&
            (await tx.getMeta!(keyFor(row.pending.fileId))) === JSON.stringify(row.pending)
          )
            await tx.setMeta!(keyFor(row.pending.fileId), null)
          if (previous) {
            previous.next = row.next
            await tx.setMeta!(
              previous.key,
              JSON.stringify({ pending: previous.pending, next: previous.next })
            )
          } else await tx.setMeta!('pull-cleanup-head', row.next)
        }
      }
    )
    for (const [id, group] of this.cleanups) {
      await work.step()
      const remaining = group.filter((row) => !done.has(row.key))
      if (remaining.length) this.cleanups.set(id, remaining)
      else this.cleanups.delete(id)
    }
  }

  private async *cleanupRecords(state: StateStore) {
    let key = await state.getMeta?.('pull-cleanup-head')
    const visited = new Set<string>(),
      work = new ScanWork({ signal: this.signal })
    while (key) {
      await work.step()
      if (!/^pull-cleanup:[a-f0-9-]{36}$/.test(key) || visited.has(key))
        throw new EngineError('io', 'invalid pull cleanup chain')
      visited.add(key)
      const raw = await state.getMeta!(key)
      if (!raw) throw new EngineError('io', 'missing pull cleanup owner')
      const row = JSON.parse(raw) as { pending: PendingPullWrite; next: string | null }
      if (row.next !== null && typeof row.next !== 'string')
        throw new EngineError('io', 'invalid pull cleanup link')
      const pending = decodePullIntent(JSON.stringify(row.pending), row.pending?.fileId)
      yield { key, pending, next: row.next }
      key = row.next
    }
  }

  /** Root recovery supplies committed owner images after reload. The linked
   * metadata index works even on hosts without metadata enumeration. */
  async recoverCleanup(reloaded = true): Promise<void> {
    const records: Array<{ key: string; pending: PendingPullWrite; next: string | null }> = []
    for await (const row of this.cleanupRecords(this.state)) {
      if (
        this.cleanups
          .get(row.pending.fileId)
          ?.some((known) => known.key === row.key && known.acknowledged && known.done)
      )
        continue
      records.push(row)
    }
    if (!reloaded && records.length) {
      // Direct pull can run inside a caller's transaction. A read alone is
      // not a reload acknowledgement: certify this exact chain in a commit.
      let acknowledged = false
      await commitAppliedSettlement(
        this.state,
        async () => ({ reached: await this.state.getCursor(), firstUnresolved: null }),
        async (tx) => {
          const work = new ScanWork({ signal: this.signal })
          for (const row of records) {
            await work.step()
            if (
              (await tx.getMeta!(row.key)) !==
              JSON.stringify({ pending: row.pending, next: row.next })
            )
              return
          }
          afterStateCommit(tx, () => {
            acknowledged = true
          })
        }
      )
      if (!acknowledged) return
    }
    for (const row of records) {
      const { pending } = row
      if (await this.refused(pending.fileId, [pending.wirePath, pending.target, pending.from]))
        continue
      const known = this.cleanups.get(pending.fileId)?.find(({ key }) => key === row.key)
      const cleanup = known ?? { key: row.key, pending, acknowledged: true, done: false }
      cleanup.acknowledged = true
      if (!cleanup.done) await this.discardCleanup(cleanup)
      if (!known) this.trackCleanup(cleanup)
    }
  }

  async clear(fileId: string, restricted = false): Promise<void> {
    if (await this.refused(fileId)) return
    const pending = restricted ? undefined : await this.read(fileId, true)
    if (restricted || pending?.restriction || pending?.stageId || pending?.receiptId) {
      await transact(this.state, async (tx) => {
        const image = await new PendingPullWrites(
          tx,
          this.fs,
          this.sequenceKnown,
          this.client
        ).read(fileId, true)
        if (image?.restriction) await releaseReconciliation(tx, fileId, image.restriction)
        if (image?.stageId || image?.receiptId) await this.enqueueCleanup(tx, image)
        await tx.setMeta?.(keyFor(fileId), null)
      })
    } else await this.state.setMeta?.(keyFor(fileId), null)
  }

  private async unlinkTransferredArtifacts(
    tx: StateStore,
    record: ReconciliationRecord,
    pending: PendingPullWrite
  ) {
    const artifacts = this.remainingArtifacts(record, pending)
    if (artifacts.length !== record.artifacts.length)
      await writeReconciliation(tx, record.fileId, { ...record, artifacts })
  }

  private remainingArtifacts(record: ReconciliationRecord, pending: PendingPullWrite) {
    return record.artifacts.filter(
      ({ kind, id }) =>
        !(kind === 'stage' && id === pending.stageId) &&
        !(kind === 'receipt' && id === pending.receiptId)
    )
  }

  async retireCompatibilityHandoff(
    tx: StateStore,
    fileId: string,
    claim?: ReconciliationRecord
  ): Promise<void> {
    const pending = await new PendingPullWrites(tx).read(fileId, true)
    if (!pending?.compatibilityHandoff) return
    await this.enqueueCleanup(tx, pending)
    await tx.setMeta?.(keyFor(fileId), null)
    if (claim && (pending.restriction === undefined || pending.restriction === claim.revision))
      await this.unlinkTransferredArtifacts(tx, claim, pending)
  }

  /** Retire an obsolete stage only when its private ownership is accounted for. */
  async retireRestoreHandoff(
    record: ReconciliationRecord,
    fs?: Pick<FileSystem, 'privateArtifactMissing'>
  ): Promise<boolean> {
    if (await this.refused(record.fileId, [...record.paths])) return false
    const raw = await this.state.getMeta?.(keyFor(record.fileId))
    let pending: PendingPullWrite | null = null
    try {
      if (raw != null) pending = decodePullIntent(raw, record.fileId)
    } catch {
      return false
    }
    if (
      pending &&
      (pending.compatibilityHandoff !== true ||
        pending.heldOrder !== undefined ||
        pending.rollback ||
        pending.retiring ||
        (pending.restriction !== undefined && pending.restriction !== record.revision) ||
        !record.paths.includes(pending.target))
    )
      return false
    const owns = (intent: PendingPullWrite | null, kind: string, id: string) =>
      intent?.fileId === record.fileId &&
      ((kind === 'stage' && intent.stageId === id) ||
        (kind === 'receipt' && intent.receiptId === id))
    let unmatched = record.artifacts.filter(({ kind, id }) => !owns(pending, kind, id))
    if (unmatched.length) {
      for await (const { pending: cleanup } of this.cleanupRecords(this.state)) {
        unmatched = unmatched.filter(({ kind, id }) => !owns(cleanup, kind, id))
        if (!unmatched.length) break
      }
      for (const { kind, id } of unmatched) {
        if (
          (kind !== 'stage' && kind !== 'receipt') ||
          typeof id !== 'string' ||
          (await fs?.privateArtifactMissing?.(kind, id)) !== true
        )
          return false
      }
    }
    if (pending) await this.retireCompatibilityHandoff(this.state, record.fileId)
    return true
  }

  async resumeCurrentHeadStage(change: ChangeItem, revision: string): Promise<void> {
    if (
      !this.fs?.reopenStage ||
      (await this.refused(change.file_id, [change.path, change.prev_path]))
    )
      return
    await transact(this.state, async (tx) => {
      if ((await currentHeadOwners(tx)).get(change.file_id) !== revision) return
      const current = new PendingPullWrites(tx)
      const pending = await current.read(change.file_id, true)
      if (
        !pending?.compatibilityHandoff ||
        !pending.stageId ||
        pending.versionId !== change.version_id ||
        pending.wirePath !== change.path ||
        pending.sha !== change.sha ||
        pending.size !== change.size ||
        pending.mtime !== change.mtime ||
        !sameEntry(pending.base, await tx.byFileId(change.file_id)) ||
        (pending.base === null && (await this.fs!.stat(pending.target)) !== null) ||
        // A stage cannot publish an unproven move. A fresh conditional move
        // can use the one accounted object when it already holds the head.
        (pending.from !== null &&
          pending.sourceIdentity === undefined &&
          ((this.fs?.pathKey !== undefined &&
            this.fs.pathKey(pending.from) === this.fs.pathKey(pending.target)) ||
            (pending.base?.sha === change.sha &&
              pending.base.size === change.size &&
              (await this.fs!.stat(pending.from)) !== null &&
              (await this.fs!.stat(pending.target)) === null)))
      )
        return
      if (
        (pending.from !== null || pending.base !== null) &&
        (await reconciliationById(tx, change.file_id))?.schema === 2
      )
        return
      const { compatibilityHandoff: _, ...resumable } = pending
      await tx.setMeta?.(keyFor(change.file_id), JSON.stringify(resumable))
    })
  }

  async retireSupersededHandoff(change: ChangeItem, revision: string): Promise<void> {
    if (await this.refused(change.file_id, [change.path, change.prev_path])) return
    const retired = await transact(this.state, async (tx) => {
      if ((await currentHeadOwners(tx)).get(change.file_id) !== revision) return false
      const saved = await new PendingPullWrites(tx).read(change.file_id, true)
      if (
        !saved?.compatibilityHandoff ||
        saved.format !== 2 ||
        saved.versionId === change.version_id
      )
        return false
      const claim = await reconciliationById(tx, change.file_id)
      await this.retireCompatibilityHandoff(
        tx,
        change.file_id,
        claim?.revision === revision ? claim : undefined
      )
      return true
    })
    if (retired) {
      await this.recoverCleanup(false)
      await this.flushCleanup()
    }
  }

  /** Private byte cleanup (also used by cache eviction, which keeps its decision).
   * Retire bytes before their ownership record. An interrupted retirement is
   * resumed, never interpreted as permission to install or fetch the old stage. */
  private async retire(
    pending: PendingPullWrite,
    discard?: (id: string) => Promise<void>,
    reloaded?: string,
    authorize?: () => Promise<boolean>
  ): Promise<void> {
    if (await this.refused(pending.fileId)) return
    if (!this.fs && (pending.stageId || pending.receiptId))
      throw new EngineError('io', 'host cannot retire a held pull stage without its filesystem')
    const original = JSON.stringify(pending)
    const retiring = JSON.stringify({ ...pending, retiring: true })
    let owned = false
    let selected = false
    await commitAppliedSettlement(
      this.state,
      async () => ({ reached: await this.state.getCursor(), firstUnresolved: null }),
      async (tx) => {
        const current = new PendingPullWrites(tx, this.fs, this.sequenceKnown, this.client)
        if (
          JSON.stringify(await current.read(pending.fileId)) !== original ||
          (await current.refused(pending.fileId)) ||
          (authorize && !(await authorize()))
        )
          return
        await tx.setMeta?.(keyFor(pending.fileId), retiring)
        selected = true
        // A caller may itself be inside a raw host transaction. Its rollback
        // must not lose private bytes; recovery finishes cleanup after commit.
        afterStateCommit(tx, () => {
          owned = true
        })
      }
    )
    // Root recovery supplied an already committed image, not a read-your-writes
    // observation from this transaction. Revalidate its exact ownership above.
    if (!owned && !(selected && pending.retiring && reloaded === original)) return
    if (pending.stageId) {
      if (discard) await discard(pending.stageId)
      else await discardPullStage(this.fs!, pending.stageId)
    }
    if (pending.receiptId) await this.fs!.discardInstallation?.(pending.receiptId)
    await commitAppliedSettlement(
      this.state,
      async () => ({ reached: await this.state.getCursor(), firstUnresolved: null }),
      async (tx) => {
        const current = new PendingPullWrites(tx, this.fs, this.sequenceKnown, this.client)
        if (
          JSON.stringify(await current.read(pending.fileId)) !== retiring ||
          (await current.refused(pending.fileId))
        )
          return
        if (pending.restriction)
          await releaseReconciliation(tx, pending.fileId, pending.restriction)
        await tx.setMeta?.(keyFor(pending.fileId), null)
      }
    )
  }

  /** Root recovery only, before dispatch and outside any host transaction.
   * The caller has reloaded this exact durable image after the prior run ended. */
  async recoverRetirement(fileId: string, image: string): Promise<void> {
    const pending = await this.read(fileId)
    if (pending?.retiring && JSON.stringify(pending) === image)
      await this.retire(pending, undefined, image)
  }

  /** Recovery may retire an empty buffered create without asking a peer. */
  async retireUnwrittenCreate(fileId: string): Promise<boolean> {
    const pending = await this.read(fileId)
    if (
      !pending?.receiptId ||
      pending.stageId ||
      pending.base ||
      pending.from !== null ||
      !pending.sha
    )
      return false
    const { target, receiptId, sha } = pending
    const unwritten = async () =>
      (await this.fs?.stat(target)) === null &&
      (await this.fs?.installedFile?.(receiptId, target, sha)) === false
    if (!(await unwritten())) return false
    await this.retire(pending, undefined, undefined, unwritten)
    return (await this.read(fileId)) === null
  }

  /** A peer can replace a move baseline once its original object has left the
   * source. At the old destination, that object must either be accounted for
   * by the peer installation or have left as well. A recreated object belongs
   * to the scanner. Keep the intent when the host cannot establish this. */
  private async relinquishedMove(
    pending: PendingPullWrite,
    peerOwnsTarget: boolean
  ): Promise<boolean> {
    if (!this.fs || pending.from === null || pending.base?.path !== pending.from) return false
    const fs = this.fs
    const stillOwns = async (path: string) => {
      if ((await fs.stat(path)) === null) return false
      const identity = await fs.fileIdentity?.(path)
      return (
        identity == null ||
        pending.sourceIdentity === undefined ||
        identity === pending.sourceIdentity
      )
    }
    return (
      !(await stillOwns(pending.from)) && (peerOwnsTarget || !(await stillOwns(pending.target)))
    )
  }

  /** A newer peer state can supersede a write that no longer owns public bytes. */
  async retireUnwrittenUpdate(
    fileId: string,
    versionId: string,
    seq: number,
    reverify: () => Promise<boolean>
  ): Promise<void> {
    const pending = await this.read(fileId)
    if (
      !pending ||
      (pending.from === null && pending.base !== null && pending.target !== pending.base.path) ||
      pending.versionId === versionId ||
      pending.seq === undefined ||
      pending.seq >= seq
    )
      return
    await this.retire(pending, undefined, undefined, async () => {
      if (pending.from !== null && !(await this.relinquishedMove(pending, false))) return false
      // The buffered move records its receipt before the installation.
      const onlyMove = pending.from !== null && !pending.stageId && !pending.receiptId
      return (onlyMove || (await provenUninstalled(this.fs, pending))) && (await reverify())
    })
  }

  /** A verified peer owns the same target. Release a superseded private download
   * or a rename whose original object has already reached that target. */
  async retirePeerStage(
    entry: StateEntry,
    observed: FileInfo,
    seq: number,
    reverify: () => Promise<boolean>
  ): Promise<void> {
    const pending = await this.read(entry.fileId)
    if (!this.fs || !pending || (await this.refused(entry.fileId, [entry.path]))) return
    const sameVersion = pending.versionId === entry.versionId
    if (sameVersion) {
      if (pending.sha !== entry.sha || pending.size !== entry.size) return
    } else {
      if (pending.seq === undefined || pending.seq >= seq) return
    }
    const movedBeyondTarget = !sameVersion && pending.from !== null && pending.target !== entry.path
    if (pending.target !== entry.path && !movedBeyondTarget) return
    const current = await this.fs.stat(entry.path)
    if (
      current === null ||
      current.size !== observed.size ||
      current.mtime !== observed.mtime ||
      current.ctime !== observed.ctime
    )
      return
    // At this exact target the verified newer publication accounts for
    // equal content even if the previous installation receipt still binds.
    await this.retire(
      pending,
      undefined,
      undefined,
      async () =>
        (pending.from !== null
          ? await this.relinquishedMove(pending, !movedBeyondTarget)
          : (pending.sha === entry.sha && pending.size === entry.size) ||
            (await provenUninstalled(this.fs, pending))) && (await reverify())
    )
  }

  async superseded(change: ChangeItem, preserveMove = false): Promise<boolean> {
    if (await this.refused(change.file_id, [change.path, change.prev_path])) return true
    const pending = await this.read(change.file_id)
    if (!pending) return true
    // Keep a move whose disk outcome cannot yet be established.
    if (
      preserveMove &&
      this.fs &&
      !pending.retiring &&
      pending.versionId !== change.version_id &&
      isUnreceiptedMove(pending) &&
      ((await this.fs.stat(pending.from)) === null || (await this.fs.stat(pending.target)) !== null)
    )
      return false
    const newer =
      pending.versionId !== change.version_id &&
      pending.seq !== undefined &&
      change.seq > pending.seq
    if (pending.retiring) await this.retire(pending)
    else if (newer)
      await this.retireDecision({ file_id: pending.fileId, version_id: pending.versionId })
    return true
  }

  /** Only the atomic owner transition may publish a retirement marker. */
  private async prepareRetirement(
    change: Pick<ChangeItem, 'file_id' | 'version_id'>
  ): Promise<void> {
    if (await this.refused(change.file_id))
      throw new EngineError('conflict', `decision retirement held: ${change.file_id}`)
    const pending = await this.read(change.file_id)
    if (pending?.versionId !== change.version_id) return
    if (!this.fs)
      throw new EngineError('io', 'host cannot retire a held pull stage without its filesystem')
    if (!pending.retiring)
      await this.state.setMeta!(
        keyFor(pending.fileId),
        JSON.stringify({ ...pending, retiring: true })
      )
  }

  /** One publication path for exclusion, deferred drop/replacement and newer
   * heads. Revoke exact versions (or publish their replacement document) with
   * every retirement marker, then finish byte cleanup outside the transaction. */
  async retireDecisions(
    changes: readonly Pick<ChangeItem, 'file_id' | 'version_id'>[],
    replacement?: Filed,
    replacementRevision?: string | null,
    settle?: (tx: StateStore) => Promise<void>
  ): Promise<DecisionRetirement> {
    const result: DecisionRetirement = { held: [] }
    if (!this.state.getMeta || !this.state.setMeta) return result
    const identity = (change: Pick<ChangeItem, 'file_id' | 'version_id'>) =>
      JSON.stringify([change.file_id, change.version_id])
    const kept = new Set(replacement?.staged.map((one) => identity(one.change)))
    const ended: Decision[] = []
    for (const change of changes.filter((change) => !kept.has(identity(change)))) {
      if (await this.refused(change.file_id)) result.held.push(change)
      else ended.push(change)
    }
    if (!replacement && !ended.length) return result
    await commitAppliedSettlement(
      this.state,
      async () => ({ reached: await this.state.getCursor(), firstUnresolved: null }),
      async (tx) => {
        if (
          replacementRevision !== undefined &&
          (await tx.getMeta!(DEFERRED_KEY)) !== replacementRevision
        )
          throw new EngineError('conflict', 'deferred decision revision changed')
        const pending = new PendingPullWrites(tx, this.fs, this.sequenceKnown, this.client)
        await settle?.(tx)
        for (const change of ended) await pending.prepareRetirement(change)
        const filed = parse(await tx.getMeta!(DEFERRED_KEY))
        const gone = new Set(ended.map(identity))
        let staged =
          replacement?.staged ?? filed.staged.filter((one) => !gone.has(identity(one.change)))
        if (replacement && result.held.length) {
          const blocked = new Set(result.held.map((one) => one.file_id))
          const previous = new Map(filed.staged.map((one) => [one.change.file_id, one]))
          staged = staged.map((one) =>
            blocked.has(one.change.file_id) ? (previous.get(one.change.file_id) ?? one) : one
          )
          const present = new Set(staged.map((one) => one.change.file_id))
          for (const one of filed.staged)
            if (blocked.has(one.change.file_id) && !present.has(one.change.file_id))
              staged.push(one)
        }
        if (replacement || staged.length !== filed.staged.length)
          await tx.setMeta!(DEFERRED_KEY, staged.length ? JSON.stringify({ staged }) : null)
      }
    )
    for (const change of ended) await this.finishRetirement(change)
    return result
  }

  /** Pull can end a decision before staging.tidy; skip absent owners without
   * creating an empty transaction for every ordinary excluded feed item. */
  async retireDecision(
    change: Pick<ChangeItem, 'file_id' | 'version_id'>
  ): Promise<DecisionRetirement> {
    if (await this.refused(change.file_id)) return { held: [change] }
    if (!this.state.getMeta || !this.state.setMeta) return { held: [] }
    const pending = await this.read(change.file_id)
    if (pending?.versionId !== change.version_id) {
      const image = await this.state.getMeta(DEFERRED_KEY)
      if (this.decisionIndex?.image !== image)
        this.decisionIndex = {
          image,
          versions: new Set(
            parse(image).staged.map((one) =>
              JSON.stringify([one.change.file_id, one.change.version_id])
            )
          ),
        }
      if (!this.decisionIndex.versions.has(JSON.stringify([change.file_id, change.version_id])))
        return { held: [] }
    }
    return this.retireDecisions([change])
  }

  async retireInPlaceUpdate(fileId: string): Promise<void> {
    const pending = await this.read(fileId)
    if (pending?.from === null && pending.base !== null)
      await this.retireDecision({ file_id: fileId, version_id: pending.versionId })
  }

  /** Cleanup may only finish a retirement whose atomic publication already landed. */
  async finishRetirement(change: Pick<ChangeItem, 'file_id' | 'version_id'>): Promise<void> {
    if (await this.refused(change.file_id)) return
    const pending = await this.read(change.file_id)
    if (pending?.versionId === change.version_id && pending.retiring) await this.retire(pending)
  }

  async retain(
    fileId: string,
    limits?: { count: number; bytes: number },
    log?: (message: string) => void
  ): Promise<boolean> {
    if (await this.refused(fileId)) return true
    const pending = await this.read(fileId)
    if (!pending?.stageId) return false
    const held: PendingPullWrite[] = []
    // Enumeration is required to bound retention across process restarts.
    if (!this.state.metadataKeys) {
      log?.(`pull: evicting held stage ${pending.wirePath}: host cannot enumerate owned stages`)
      await this.retire(pending)
      return true
    }
    for (const key of await this.state.metadataKeys('pull-write:')) {
      const saved = await this.read(key.slice('pull-write:'.length))
      if (saved?.retiring) await this.retire(saved)
      else if (saved?.heldOrder !== undefined && saved.fileId !== fileId) held.push(saved)
    }
    pending.heldOrder ??= 1 + Math.max(0, ...held.map((saved) => saved.heldOrder!))
    await this.state.setMeta?.(keyFor(fileId), JSON.stringify(pending))
    held.push(pending)
    held.sort((a, b) => a.heldOrder! - b.heldOrder! || a.fileId.localeCompare(b.fileId))
    const bounded = (value: number | undefined, fallback: number) =>
      value !== undefined && Number.isSafeInteger(value) && value >= 0 ? value : fallback
    const count = bounded(limits?.count, 64)
    const cap = bounded(limits?.bytes, 256 * 1024 * 1024)
    let bytes = held.reduce((sum, saved) => sum + (saved.size ?? 0), 0)
    while (held.length > count || bytes > cap) {
      const oldest = held.shift()!
      log?.(
        `pull: evicting held stage ${oldest.wirePath} (${oldest.size ?? 0} bytes): retained stage limit`
      )
      await this.retire(oldest)
      bytes -= oldest.size ?? 0
    }
    return true
  }

  private async read(fileId: string, includeHandoff = false): Promise<PendingPullWrite | null> {
    if (this.state.getMeta === undefined || this.state.setMeta === undefined) return null
    const raw = await this.state.getMeta(keyFor(fileId))
    if (raw === null) return null
    try {
      const pending = JSON.parse(raw) as PendingPullWrite
      if (
        pending === null ||
        pending.fileId !== fileId ||
        typeof pending.versionId !== 'string' ||
        typeof pending.target !== 'string' ||
        typeof pending.wirePath !== 'string' ||
        !(pending.from === null || typeof pending.from === 'string') ||
        !(pending.base === null || (typeof pending.base === 'object' && pending.base !== undefined))
      ) {
        throw new Error('invalid pending pull write')
      }
      return pending.compatibilityHandoff && !includeHandoff ? null : pending
    } catch (cause) {
      throw new EngineError('io', 'cannot read pending pull write', cause)
    }
  }
}
