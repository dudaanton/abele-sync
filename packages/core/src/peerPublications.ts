import {
  hasUnresolvedReconciliation,
  lookupReconciliation,
  recoveryScanPaths,
  type ReconciliationLookup,
  type ReconciliationRecord,
} from './pullReconciliation.js'
import { caseKey, type ChangeItem, type CommitOp } from '@abele/sync-protocol'
import type { FileInfo, FileSystem } from './fs.js'
import { pathOccupant } from './pathOccupant.js'
import { generationOf, olderPull, recordPull } from './pullHistory.js'
import type { ScanFilter } from './scanner.js'
import type { StateEntry, StateStore } from './state.js'
import { checkCancellation } from './cancellation.js'
import { ScanWork, type ScanScheduling } from './scanWork.js'
import { sourceRecreationKey } from './sourceRecreation.js'
import { transact } from './stateTransaction.js'
import { PendingPullWrites } from './pullWrite.js'
import { commitRemoval } from './removalRetention.js'

export type PeerPublicationKey = { path: string } | { fileId: string }

export type PeerPublication =
  | { status: 'none' | 'unavailable' }
  | {
      status: 'published'
      /** The actual installed version, with its publication stamp. */
      entry: StateEntry
      /** Current verified stamp, or null when the installed file is now gone. */
      observed: FileInfo | null
      /** Feed sequence of this exact version, independent of the publishing ledger's cursor. */
      seq: number
      /** Server restore generation of this publication. */
      generation: string | null
      /** Host token changes whenever the evidence or its publication ownership changes. */
      revision: string
    }
  | {
      status: 'removed'
      fileId: string
      path: string
      wirePath: string
      versionId: string
      seq: number
      generation: string | null
      revision: string
    }

/** A settlement to store, before the host attaches its filesystem ownership evidence. */
export type PeerPublicationRecord =
  | (Omit<Extract<PeerPublication, { status: 'published' }>, 'observed' | 'revision'> & {
      from?: string
      stageId?: string
      receiptId?: string
    })
  | Omit<Extract<PeerPublication, { status: 'removed' }>, 'revision'>

export type PeerEffectTurn = {
  <T>(work: () => Promise<T>, signal?: AbortSignal): Promise<T>
  /** Queue recovery and wait for all overlapping startup recoveries to finish. */
  recover?<T>(work: () => Promise<T>, signal?: AbortSignal): Promise<T>
}

/** Evidence from other connections on this disk, in this server/vault and caller path space.
 * Keep one durable publication row per server generation and file ID, indexed by physical
 * path for lookup. Write it in record(), using the supplied settlement transaction.
 * Store an installation's entry, exact version sequence and verified object ownership.
 * If using a write receipt, copy the verified object evidence before core retires the receipt.
 * Store a removal's former physical and wire paths, file ID, version and sequence as a tombstone. A
 * manifest-confirmed absence carries a synthetic version and the manifest/feed fence.
 * Update the path index in the same transaction. A file-ID lookup must also honor a
 * superseding placement at its recorded path. Retain the last completed placement or
 * removal until a newer observation supersedes it or overlapping ledgers have caught up.
 *
 * Before starting either engine, read these rows and any outstanding filesystem effects.
 * Index unsettled pull-write:<fileId> intents by ID, source and target. Before a removal
 * capture, removal-source:<fileId> links to the removal-decision:<id> containing the
 * base and its path. For a push, the commit journal precedes the request. Retained
 * push-receipt:<fileId> results and the host's conditional installation receipts
 * name affected IDs and paths when settlement must resume.
 * Recovery examines outstanding effects in the shared turn before ordinary work.
 * Lookup uses completed rows. Private stages carry no ownership claim.
 * Recovery can settle the intent and publish the completed row before retiring its receipt.
 * An intent, equal bytes or the publishing ledger's cursor cannot prove an installation.
 * On hosts without stable file identity, a ready host index supplies this evidence: matching size
 * and mtime preserve the verified baseline, a changed stamp denotes a subsequent
 * edit, and an absent path has no live placement. An unready index is unavailable.
 * Compare stable file identity in addition where available. Return none after a
 * successful lookup that found no applicable evidence. Lookups can run during conditional
 * filesystem effects, so they must neither acquire placement locks nor wait on an engine. */
export interface PeerPublicationAccess {
  /** Internal recovery can supply evidence alone while it already owns the turn. */
  withEffectTurn?: PeerEffectTurn

  lookup(key: PeerPublicationKey): Promise<PeerPublication>
  /** Observation for each requested key, in order, from one host snapshot. */
  lookupPage?(keys: readonly PeerPublicationKey[]): Promise<readonly PeerPublication[]>
  /** Recovery-only read of the existing installation row, without checking current bytes.
   * Undefined means the host cannot establish whether a record exists. */
  lookupInstallationHistory?(
    fileId: string
  ): Promise<Extract<PeerPublicationRecord, { status: 'published' }> | null | undefined>
  /** Stable connection ID enabling atomic registration in this ledger.
   * A host with one connection can omit both reconciliation ports. */
  reconciliationOwner?: string
  /** Read committed restrictions from other overlapping ledgers, including
   * stopped connections, in the caller's physical path space. Return unavailable
   * if an applicable ledger could not be checked. Never start an engine, read
   * file contents, or acquire the effect turn to answer this lookup. */
  lookupReconciliation?(key: PeerPublicationKey): Promise<ReconciliationLookup>
  /** Read committed restrictions for a page in key order. Unknown members
   * must be reported as unavailable. Call again under the effect turn. */
  lookupReconciliationPage?(
    keys: readonly PeerPublicationKey[]
  ): Promise<readonly ReconciliationLookup[]>
  /** Probe existing pull intents only for a fresh upload candidate. */
  matchesPendingInstallation?(candidate: {
    path: string
    sha: string
    size: number
    generation: string | null
  }): Promise<boolean>
  /** Optional scan hint. False requires a successful check of every overlapping
   * ledger, including stopped peers. Effect authorization still checks each key. */
  hasUnresolvedReconciliation?(): Promise<boolean>
  /** Called under the effect turn. Include the exact prior publication key in
   * absentMetadata. Return null if record cannot stage its work from the
   * supplied scope and existing under-turn evidence alone. */
  pointSettlementKeys?(
    entry: StateEntry,
    generation: string | null
  ): Promise<{ absentMetadata: readonly string[]; metadata: readonly string[] } | null>
  /** Called after the filesystem effect, inside the transaction that updates the ledger
   * and acknowledges the intent. Use only tx for state writes and expose the record only
   * after commit. The callback may replay after rollback. Receipt references are available
   * here before normal pull cleanup.
   * Peer baseline adoption does not republish another connection's evidence. */
  record?(tx: StateStore, publication: PeerPublicationRecord): Promise<void>
}

export interface PeerPublications extends PeerPublicationAccess {
  /** Shared FIFO turn for engines in the same server and vault. Abort while queued.
   * Once admitted, retain exclusion until work settles. Callbacks do local work only
   * and must not acquire another turn. */
  withEffectTurn: PeerEffectTurn
}

/** The sole host publication boundary. Call inside the transaction settling the row. */
export async function publishPeerSettlement(
  port: PeerPublicationAccess | undefined,
  tx: StateStore,
  entry: StateEntry,
  change: Pick<ChangeItem, 'seq' | 'version_id'>,
  effect:
    | { status: 'removed' }
    | {
        status: 'published'
        from?: string
        stageId?: string
        receiptId?: string
      }
): Promise<void> {
  if (!port?.record) return
  const shared = { seq: change.seq, generation: await generationOf(tx) }
  await port.record(
    tx,
    effect.status === 'removed'
      ? {
          ...shared,
          status: 'removed',
          fileId: entry.fileId,
          path: entry.path,
          wirePath: entry.wirePath,
          versionId: change.version_id,
        }
      : { ...shared, ...effect, entry }
  )
}

type Proof = Extract<PeerPublication, { revision: string }>
const identity = (proof: Proof) =>
  proof.status === 'published' ? proof.entry.fileId : proof.fileId
const physical = (proof: Proof) => (proof.status === 'published' ? proof.entry.path : proof.path)
const wire = (proof: Proof) =>
  proof.status === 'published' ? proof.entry.wirePath : proof.wirePath
const version = (proof: Proof) =>
  proof.status === 'published' ? proof.entry.versionId : proof.versionId

/** Reassign only complete components of the path/identity graph. A displaced ledger
 * row must have its own proven destination or departure in the same transaction. */
export class PeerBaselines {
  changed = false
  readonly blocked = new Set<string>()
  readonly restricted = new Set<string>()
  private readonly blockedIds = new Set<string>()
  private readonly visited = new Set<string>()
  private context?: Promise<[string | null, number]>

  constructor(
    private readonly port: PeerPublicationAccess,
    private readonly fs: FileSystem,
    private readonly state: StateStore,
    private readonly filter: ScanFilter,
    private readonly signal?: AbortSignal,
    private readonly restrictionScan?: { local: boolean; peers: boolean }
  ) {}

  blocks(change: Pick<ChangeItem, 'file_id' | 'path' | 'prev_path'>): boolean {
    return (
      this.blockedIds.has(change.file_id) ||
      this.blocked.has(change.path) ||
      (change.prev_path !== null && this.blocked.has(change.prev_path))
    )
  }

  private readonly clearPageRoots = new Set<string>()

  screenedPlainCreate(change: Pick<ChangeItem, 'file_id' | 'path'>): boolean {
    return (
      this.clearPageRoots.has('id:' + change.file_id) &&
      this.clearPageRoots.has('path:' + change.path)
    )
  }

  async reconcilePage(
    keys: readonly PeerPublicationKey[],
    planPlainCreates = false
  ): Promise<void> {
    if (!this.port.lookupPage || keys.length < 2) {
      for (const key of keys) await this.reconcile(key)
      return
    }
    const publications = await this.port.lookupPage(keys)
    const restrictions =
      this.restrictionScan?.peers !== false
        ? await this.port.lookupReconciliationPage?.(keys)
        : undefined
    const complete =
      planPlainCreates &&
      publications.length === keys.length &&
      restrictions?.length === keys.length
    for (const [index, key] of keys.entries())
      await this.reconcile(key, publications[index], restrictions?.[index], complete)
  }

  async reconcile(
    root: PeerPublicationKey,
    publication?: PeerPublication,
    restriction?: ReconciliationLookup,
    pageScreen = false
  ): Promise<void> {
    const keys = [root]
    const rows = new Map<string, StateEntry>()
    const proofs = new Map<string, Proof>()
    const checked: {
      key: PeerPublicationKey
      status: PeerPublication['status']
      revision?: string
    }[] = []
    const paths = new Set<string>()
    const ids = new Set<string>()
    const [generation, cursor] = await (this.context ??= Promise.all([
      generationOf(this.state),
      this.state.getCursor(),
    ]))
    let blocked = false
    for (const key of keys) {
      checkCancellation(this.signal)
      const byPath = 'path' in key
      if (byPath) paths.add(key.path.normalize('NFC'))
      else ids.add(key.fileId)
      const label = byPath ? 'path:' + key.path : 'id:' + key.fileId
      if (this.visited.has(label)) {
        if (byPath ? this.blocked.has(key.path.normalize('NFC')) : this.blockedIds.has(key.fileId))
          blocked = true
        continue
      }
      this.visited.add(label)
      const row = byPath ? await this.state.get(key.path) : await this.state.byFileId(key.fileId)
      if (row && !rows.has(row.fileId)) {
        rows.set(row.fileId, row)
        paths.add(row.wirePath)
        keys.push({ path: row.path }, { fileId: row.fileId })
      }
      const restrictions: ReconciliationLookup[] = []
      if (key === root && restriction) restrictions.push(restriction)
      else if (this.port.lookupReconciliation && this.restrictionScan?.peers !== false)
        restrictions.push(await this.port.lookupReconciliation(key))
      if (this.restrictionScan?.local)
        restrictions.push(await lookupReconciliation([this.state], key))
      for (const restriction of restrictions) {
        if (restriction.status === 'none') continue
        blocked = true
        if (restriction.status === 'unresolved')
          for (const effect of restriction.records) {
            ids.add(effect.fileId)
            for (const path of effect.paths) {
              paths.add(path.normalize('NFC'))
              this.restricted.add(path.normalize('NFC'))
            }
            if (row?.fileId === effect.fileId) this.restricted.add(row.wirePath)
          }
      }
      const result = (key === root ? publication : undefined) ?? (await this.port.lookup(key))
      if (
        pageScreen &&
        key === root &&
        !row &&
        publication?.status === 'none' &&
        restriction?.status === 'none' &&
        restrictions.every((answer) => answer.status === 'none')
      )
        this.clearPageRoots.add(label)
      checked.push({
        key,
        status: result.status,
        revision: 'revision' in result ? result.revision : undefined,
      })
      if (result.status === 'unavailable') blocked = true
      if (!('revision' in result) || result.generation !== generation) continue
      const base = await this.state.byFileId(identity(result))
      // A held feed can pin the cursor behind a version already recorded by
      // this ledger. Older peer evidence cannot obstruct that version.
      if (
        await olderPull(
          this.state,
          { file_id: identity(result), seq: result.seq },
          base,
          result.status === 'removed' && base !== null && base.wirePath !== result.wirePath
        )
      )
        continue
      if (result.seq <= cursor) {
        if (result.status === 'removed') {
          if (!base && (await this.state.getMeta?.(`pull-write:${result.fileId}`)) == null) continue
        } else if (base?.path === result.entry.path && base.versionId === result.entry.versionId)
          continue
      }
      const id = identity(result)
      const name = physical(result)
      if (
        ('path' in key ? key.path !== name : key.fileId !== id) ||
        this.filter.excluded(wire(result), result.status === 'published' ? result.entry.size : 0)
      )
        continue
      const previous = proofs.get(id)
      if (previous && previous.revision !== result.revision) blocked = true
      proofs.set(id, result)
      paths.add(wire(result))
      keys.push({ fileId: id }, { path: name })
      const occupant = await pathOccupant(this.fs, this.state, name, id)
      if (occupant) keys.push({ fileId: occupant.fileId })
    }
    const reject = () => {
      for (const path of paths) this.blocked.add(path)
      for (const id of ids) this.blockedIds.add(id)
      for (const id of rows.keys()) this.blockedIds.add(id)
    }
    if (blocked) return reject()
    if (!proofs.size) return
    // The cursor stays where it is. Replay must remember that each adopted
    // version may already be ahead of the page it is about to read.
    if (!this.state.getMeta || !this.state.setMeta || (await this.state.getJournal()))
      return reject()
    const destinations = new Set<string>()
    const pending = new PendingPullWrites(this.state, this.fs, true, undefined, this.signal)
    const reverify = async () => {
      const keys = checked.map(({ key }) => key)
      const peerRestrictions = await this.port.lookupReconciliationPage?.(keys)
      const publications = await this.port.lookupPage?.(keys)
      if (
        (peerRestrictions &&
          (peerRestrictions.length !== keys.length ||
            peerRestrictions.some((row) => row.status !== 'none'))) ||
        (publications && publications.length !== keys.length)
      )
        return false
      for (const [index, { key, revision, status }] of checked.entries()) {
        if (
          !peerRestrictions &&
          this.port.lookupReconciliation &&
          (await this.port.lookupReconciliation(key)).status !== 'none'
        )
          return false
        if (
          this.restrictionScan &&
          this.port.reconciliationOwner &&
          (await lookupReconciliation([this.state], key)).status !== 'none'
        )
          return false
        const current = publications ? publications[index] : await this.port.lookup(key)
        if (!current) return false
        if (
          current.status !== status ||
          ('revision' in current ? current.revision : undefined) !== revision
        )
          return false
      }
      return true
    }
    for (const [id, proof] of proofs) {
      const row = rows.get(id)
      if (
        (await olderPull(this.state, { file_id: id, seq: proof.seq }, row ?? null)) ||
        (await this.state.getMeta?.('pull-evict:' + id)) != null ||
        (await this.state.getMeta?.(sourceRecreationKey(id))) != null
      )
        return reject()
      if ((await this.state.getMeta?.('pull-write:' + id)) != null) {
        const retire = async () => {
          if (proof.status === 'removed' || proof.observed?.path === proof.entry.path)
            await pending.retireUnwrittenUpdate(id, version(proof), proof.seq, reverify)
          if (proof.status === 'published' && proof.observed?.path === proof.entry.path)
            await pending.retirePeerStage(proof.entry, proof.observed, proof.seq, reverify)
        }
        if (this.port.withEffectTurn) await this.port.withEffectTurn(retire, this.signal)
        else await retire()
        if ((await this.state.getMeta?.('pull-write:' + id)) != null) return reject()
      }
      if (proof.status === 'removed') continue
      const occupant = await pathOccupant(this.fs, this.state, proof.entry.path, id)
      if (occupant && !proofs.has(occupant.fileId)) return reject()
      const destination = this.fs.pathKey?.(proof.entry.path) ?? caseKey(proof.entry.path)
      if (destinations.has(destination)) return reject()
      destinations.add(destination)
    }
    const installed = await transact(this.state, async (tx) => {
      if ((await tx.getJournal()) || !(await reverify())) return false
      for (const proof of proofs.values()) {
        const row = rows.get(identity(proof))
        const current = await tx.byFileId(identity(proof))
        if (current?.path !== row?.path || current?.versionId !== row?.versionId) return false
        if (proof.status === 'published') {
          const occupant = await tx.get(proof.entry.path)
          if (occupant && !proofs.has(occupant.fileId)) return false
        }
        const stat = await this.fs.stat(physical(proof))
        if (proof.status === 'removed') {
          const name = this.fs.pathKey?.(proof.path) ?? caseKey(proof.path)
          if (
            stat &&
            !destinations.has(name) &&
            !checked.some(
              ({ key, status }) => 'path' in key && key.path === proof.path && status === 'none'
            )
          )
            return false
        } else if (proof.observed === null) {
          if (stat) return false
        } else if (
          !stat ||
          proof.observed.path !== proof.entry.path ||
          stat.size !== proof.observed.size ||
          stat.mtime !== proof.observed.mtime ||
          (proof.observed.ctime !== undefined && stat.ctime !== proof.observed.ctime)
        )
          return false
      }
      checkCancellation(this.signal)
      for (const [id, proof] of proofs) {
        const row = rows.get(id)
        if (row) {
          // Retiring the baseline also hands its captured bytes to retention.
          if (
            (proof.status === 'removed' && proof.path === row.path) ||
            (proof.status === 'published' && proof.observed !== null)
          )
            await commitRemoval(tx, row, this.fs)
          await tx.delete(row.path)
        }
      }
      for (const proof of proofs.values()) {
        if (proof.status === 'published') await tx.put(proof.entry)
        await recordPull(
          tx,
          {
            file_id: identity(proof),
            version_id: version(proof),
            seq: proof.seq,
          },
          proof.status === 'removed',
          generation
        )
      }
      return true
    })
    if (installed) this.changed = true
    else reject()
  }
}

/** Classify before the scanner pairs absent rows with new names. */
export async function peerScanFilter(
  port: PeerPublicationAccess | undefined,
  fs: FileSystem,
  state: StateStore,
  filter: ScanFilter,
  scheduling: ScanScheduling,
  pendingCaptures?: { paths: ReadonlySet<string>; fileIds: ReadonlySet<string> },
  knownRecoveryPaths?: ReadonlySet<string>,
  noPullIntents = false
) {
  const protectedPaths = knownRecoveryPaths
    ? new Set(knownRecoveryPaths)
    : await recoveryScanPaths(state, noPullIntents, undefined, !port)
  for (const path of pendingCaptures?.paths ?? []) protectedPaths.add(caseKey(path))
  for (const id of pendingCaptures?.fileIds ?? []) {
    const entry = await state.byFileId(id)
    if (entry) protectedPaths.add(caseKey(entry.wirePath))
  }
  const excluded = (path: string, size: number) =>
    protectedPaths.has(caseKey(path)) || filter.excluded(path, size)
  const peers = port
    ? new PeerBaselines(port, fs, state, filter, scheduling.signal, {
        local: !!port.reconciliationOwner && (await hasUnresolvedReconciliation([state])),
        peers: (await port.hasUnresolvedReconciliation?.().catch(() => true)) ?? true,
      })
    : undefined
  const unresolved: FileInfo[] = []
  if (peers) {
    const work = new ScanWork(scheduling)
    for await (const row of state.all()) {
      await work.step()
      if (!filter.excluded(row.wirePath, row.size)) await peers.reconcile({ fileId: row.fileId })
    }
    for await (const info of fs.list()) {
      await work.step()
      if (filter.excluded(info.path.normalize('NFC'), info.size)) continue
      await peers.reconcile({ path: info.path })
      const wirePath = info.path.normalize('NFC')
      if (peers.blocked.has(wirePath) && !peers.restricted.has(wirePath)) unresolved.push(info)
    }
  }
  return {
    filter:
      peers?.blocked.size || protectedPaths.size
        ? {
            unresolved,
            excluded: (path: string, size: number) =>
              peers?.blocked.has(path) === true || excluded(path, size),
          }
        : filter,
    peers,
    protectedPaths,
  }
}

/** The receiving ledger already owns the exact installation named by the claim. */
export async function isAdoptedPeerMove(
  fs: FileSystem,
  state: StateStore,
  record: ReconciliationRecord
): Promise<boolean> {
  if (!record.baseline || !record.incoming || record.paths[0] === record.baseline.path) return false
  if (!record.artifacts.some(({ kind }) => kind === 'receipt' || kind === 'stage')) return false
  const entry = await state.byFileId(record.fileId)
  return (
    entry !== null &&
    entry.path === record.paths[0] &&
    entry.versionId === record.incoming.versionId &&
    entry.sha === record.incoming.sha &&
    entry.size === record.incoming.size &&
    (await fs.stat(record.baseline.path)) === null
  )
}

/** Current physical ownership is independent of the consumer's feed position.
 * A removal record only retires a logical identity. It makes no claim to a
 * later occupant at the same path. */
export async function peerOwnershipAllowed(
  port: PeerPublicationAccess | undefined,
  state: StateStore,
  keys: readonly PeerPublicationKey[],
  base?: { row: StateEntry | null; version?: string },
  observeGeneration?: (generation: string | null) => void
): Promise<boolean> {
  if (!port) return true
  const generation = await generationOf(state)
  observeGeneration?.(generation)
  const restrictions = keys.length > 1 ? await port.lookupReconciliationPage?.(keys) : undefined
  if (
    restrictions &&
    (restrictions.length !== keys.length || restrictions.some((result) => result.status !== 'none'))
  )
    return false
  const publications = keys.length > 1 ? await port.lookupPage?.(keys) : undefined
  if (publications && publications.length !== keys.length) return false
  for (const [index, key] of keys.entries()) {
    if (
      !restrictions &&
      port.lookupReconciliation &&
      (await port.lookupReconciliation(key)).status !== 'none'
    )
      return false
    const proof = publications ? publications[index] : await port.lookup(key)
    if (!proof) return false
    if (proof.status === 'unavailable') return false
    if (!('revision' in proof) || proof.generation !== generation) continue
    const id = identity(proof)
    const row = base ? base.row : await state.byFileId(id)
    if (proof.status === 'removed') {
      if (
        row?.fileId === id &&
        !(await olderPull(
          state,
          { file_id: id, seq: proof.seq },
          row,
          row.wirePath !== proof.wirePath
        ))
      )
        return false
      continue
    }
    if (proof.observed === null) {
      const current = row?.fileId === id ? row : await state.byFileId(id)
      if (await olderPull(state, { file_id: id, seq: proof.seq }, current)) continue
    }
    if (row?.fileId !== id) return false
    if (base?.version !== undefined && row.versionId !== base.version) return false
    if (row.path === proof.entry.path && row.versionId === proof.entry.versionId) continue
    // An older publication of this identity can still resolve through a
    // physical alias. The ledger's newer version and feed sequence supersede it.
    if (!(await olderPull(state, { file_id: id, seq: proof.seq }, row))) return false
  }
  return true
}

/** Queued work has the authority of the ledger row it was scanned against. */
export async function peerPushAllowed(
  port: PeerPublicationAccess,
  state: StateStore,
  op: CommitOp,
  row: StateEntry | null,
  destination?: string
): Promise<boolean> {
  const keys: PeerPublicationKey[] = []
  if (row) keys.push({ path: row.path })
  if ('file_id' in op) keys.push({ fileId: op.file_id })
  if (destination !== undefined) keys.push({ path: destination })
  if (port.reconciliationOwner) {
    for (const key of keys)
      if ((await lookupReconciliation([state], key)).status !== 'none') return false
  }
  return peerOwnershipAllowed(port, state, keys, {
    row,
    version: 'base_version_id' in op ? op.base_version_id : undefined,
  })
}

/** A placement prepared earlier in a page may have become stale during prefetch. */
export async function peerPullAllowed(
  port: PeerPublicationAccess,
  state: StateStore,
  change: Pick<ChangeItem, 'file_id' | 'path' | 'prev_path'>,
  entry: StateEntry | null,
  target = change.path,
  observeGeneration?: (generation: string | null) => void
): Promise<boolean> {
  const keys: PeerPublicationKey[] = [{ fileId: change.file_id }, { path: target }]
  if (entry && entry.path !== target) keys.push({ path: entry.path })
  if (change.prev_path && change.prev_path !== entry?.path) keys.push({ path: change.prev_path })
  return peerOwnershipAllowed(port, state, keys, undefined, observeGeneration)
}
