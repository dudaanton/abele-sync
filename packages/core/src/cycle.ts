import { olderPull } from './pullHistory.js'
import { peerScanFilter } from './peerPublications.js'
import type { StateStore } from './state.js'
import { prepareRemovalHeads, recoverRemovals } from './removalRetention.js'
import { transact } from './stateTransaction.js'
import type { CommitOp } from '@abele/sync-protocol'
import { bytesFor } from './apply.js'
import type { FileSystem } from './fs.js'
import type { EngineClient } from './engineClient.js'
import { DeleteGate } from './deleteGate.js'
import { DeleteHolds } from './deletes.js'
import type { Staged } from './defer.js'
import type { ExpectedWrites } from './echo.js'
import {
  fold,
  foldPush,
  messageOf,
  type EngineOptions,
  type EngineStatus,
  type SyncReport,
} from './engineTypes.js'
import { EngineError } from './errors.js'
import { sha256 } from './hash.js'
import { pull, type PullReport } from './puller.js'
import { push, resumeJournal, resumeReceipts, type PushReport, type Refusal } from './pusher.js'
import { scan, type CaseCollision, type ScanFilter } from './scanner.js'
import { AsideMarks, ScopeMarks, type ScopeRecord } from './scope.js'
import { isExcluded } from './selective.js'
import { Staging } from './staging.js'
import type { StateEntry } from './state.js'
import type { WatchReports } from './watchReports.js'
import { unsyncableReason, type UnsyncableName } from './unsyncable.js'
import { refreshLocalPaths } from './localPaths.js'
import { stoppableListings } from './guard.js'
import { followedTo, resumesScopeRecheck } from './pullRun.js'
import { importLegacyPullHolds } from './pullHolds.js'
import { scanSnapshot } from './scanSnapshot.js'
import { readReconciliation } from './reconciliation.js'
import { recoverPendingPullWrites, recoverPullIntents } from './pullRecovery.js'
import { recoverOrphanStages } from './stageRecovery.js'
import { runPeerRecovery, runPeerStartup } from './peerEffectQueue.js'
import { recoverPullEvictions } from './pullEvictions.js'
import { FileRetries, retryAttempt } from './fileRetry.js'
import { giveUpCopyMoves, recoverCopyMoves } from './conflictCopy.js'
import { FINAL_REFUSALS } from './pushRecord.js'
import { GENERATION_KEY, MEMBERS_KEY, RECONCILING_KEY } from './restoreGeneration.js'
import {
  reconciliationScan,
  preserveRestoredEdits,
  preserveGenerationConflicts,
  RECONCILIATION_KEY,
} from './reconciliation.js'

/**
 * One sync, and what the engine remembers from one to the next to run it: pull, scan, push,
 * pull (see `engine.ts`), the scope and the refusals it runs under, and the paths no pull may
 * write over. The engine decides when a sync runs; this is what one does.
 */

export const DEFAULT_SCRIPTS_FOLDER = 'Scripts'

/** The engine, as one sync needs it. */
export interface CycleContext {
  /** The options, through the guard when the host handed in `stillHeld`. */
  opts: EngineOptions
  expected: ExpectedWrites
  watch: WatchReports
  log: (line: string) => void
  now: () => number
  signal?: () => AbortSignal
  scanning?: (active: boolean) => void
  /** Change the status. */
  set: (patch: Partial<EngineStatus>) => void
  /** The status as it stands. */
  status: () => EngineStatus
  /** Whether the host's watcher is reporting. */
  watching: () => boolean
  /** Stop requested: settle the push already sent, but do not start another pull. */
  stopping: () => boolean
}

/**
 * The state's mark of a join in progress: set when a run starts joining, cleared once that
 * join's push is answered. While it is there the engine is joining, whatever the cursor says.
 */
const JOIN_KEY = 'join-open'

/** Read a lost note's prior bytes for edited-rename comparison. */
export function previousBytesForRename(
  client: Pick<EngineClient, 'getBlob'>,
  fs: FileSystem,
  entry: StateEntry,
  signal?: AbortSignal,
  local = new Map<string, StateEntry>()
): Promise<Uint8Array | null> {
  // The lost path itself may be gone, but its ledger SHA is still a bounded
  // search hint for a verified copy elsewhere on this disk.
  local.set(entry.sha, entry)
  return bytesFor(client, fs, entry.sha, local, sha256, entry.size, signal)
}

export class SyncCycle {
  readonly retries: FileRetries
  readonly filter: ScanFilter
  /**
   * The server's own cap. Pulls exclude larger files; clients opting into size
   * refusals still scan local files so the push reports their pending work.
   */
  private serverCap: number | null = null
  /** What the scans take in: the scope, less the files busy for the moment. */
  private readonly scanFilter: ScanFilter
  private readonly connectionDecisions = new Map<string, boolean>()
  private readonly localDecisions = new Map<string, Map<number, boolean>>()
  private readonly scopedDecisions = new Map<string, Map<number, boolean>>()
  /** sha → the refusal the server gave it for good, until the cap or the quota change. */
  private readonly refused = new Map<string, Refusal>()
  /** The cap and the quota the refusals were given under; a change empties the map. */
  private refusedUnder: string | null = null

  /** Wire paths the last push kept on their old base: unpushed typing until the next scan. */
  kept = new Set<string>()
  /** The last scan's dirty paths, until a push has recorded them. */
  unsettled = new Set<string>()
  /** The wire paths the last scan held back as case collisions, so each is logged once. */
  private collided = new Set<string>()
  /** The names the last scan found that the wire refuses; nothing before one has run. */
  unsyncable: UnsyncableName[] = []
  /** What was logged of them, so each is logged once. */
  private misnamed = new Set<string>()
  /** Until a scan has run in this process, the disk may hold edits nobody reported. */
  unscanned = true
  /** Set by `rescan`: the next run winds the cursor back to 0 before it pulls. */
  rewind = false
  retryRefusedDirectories = false
  private readonly retryRefused = new Map<string, ReadonlyMap<string, Refusal>>()
  /** Set once a run has started or ended with the cursor above 0: no preference is sent again. */
  private joined = false
  /** Only a batch this live engine just sent is known not to originate in a restored profile. */
  private liveJournalKey: string | undefined
  /** The synced files out of scope since this device last saw them in it; see `ScopeMarks`. */
  private readonly scope: ScopeMarks
  /** The marks this engine last asked for, which a run waits for before it reviews them. */
  private marked: Promise<void> = Promise.resolve()
  /** Server files passed over for a local file this device does not sync; see `AsideMarks`. */
  private readonly asides: AsideMarks
  /** The deletes the guard holds, and the decision a host filed about them; see `deletes.ts`. */
  readonly holds: DeleteHolds
  /** The changes staged for the host rather than written; see `defer.ts` and `staging.ts`. */
  readonly staging: Staging
  private readonly gate: DeleteGate
  /** How many times a run has set the held count, so a read of the filed hold never undoes one. */
  private heldSet = 0

  constructor(private readonly ctx: CycleContext) {
    const { opts } = ctx
    this.retries = new FileRetries(opts.state, ctx.now, ctx.log)
    const scriptsFolder = opts.scriptsFolder ?? DEFAULT_SCRIPTS_FOLDER
    const localFilter: ScanFilter = {
      excluded: (path, size) =>
        this.decide(
          this.localDecisions,
          path,
          size,
          () =>
            isExcluded(path, size, opts.selective, scriptsFolder) ||
            (opts.ignore?.ignores(path) ?? false)
        ),
    }
    // Pull can change connection membership without applying any file effects.
    const outsideConnection = (path: string) => {
      if (opts.client.readEffects) return opts.client.includes?.(path) === false
      if (!opts.client.includes) return false
      const cached = this.connectionDecisions.get(path)
      if (cached !== undefined) return cached
      const excluded = opts.client.includes(path) === false
      this.connectionDecisions.set(path, excluded)
      return excluded
    }
    this.filter = {
      excluded: (path, size) =>
        outsideConnection(path) ||
        this.decide(
          this.scopedDecisions,
          path,
          size,
          () =>
            (this.serverCap !== null && size > this.serverCap) || localFilter.excluded(path, size)
        ),
    }
    const scoped = opts.client.reportSizeRefusals ? localFilter : this.filter
    // Asked afresh each time: a listing changes what is busy, and never what is in scope.
    this.scanFilter = {
      excluded: (path, size) =>
        (opts.busy?.ignores(path) ?? false) ||
        (scoped === localFilter && outsideConnection(path)) ||
        scoped.excluded(path, size),
    }
    // Through the guard like every other state write.
    this.scope = new ScopeMarks(opts.state)
    this.asides = new AsideMarks(opts.state)
    this.holds = new DeleteHolds(opts.state)
    this.staging = new Staging({
      peerPublications: opts.peerPublications,
      placementConcurrency: opts.placementConcurrency,
      signal: ctx.signal,
      client: opts.client,
      fs: opts.fs,
      state: opts.state,
      filter: this.filter,
      expected: ctx.expected,
      onApplied: opts.onApplied,
      defer: opts.defer,
      log: (line) => ctx.log(line),
    })
    this.gate = new DeleteGate({
      state: opts.state,
      fs: opts.fs,
      filter: this.filter,
      holds: this.holds,
      deleteGuard: opts.deleteGuard,
      now: () => ctx.now(),
      log: (line) => ctx.log(line),
      onHeld: (count) => {
        this.heldSet++
        ctx.set({ heldDeletes: count })
      },
      rewind: () => {
        this.rewind = true
      },
    })
  }

  /** The wire paths busy for the moment, which nothing may write over; see `BusyPaths`. */
  busy(): Iterable<string> {
    return this.ctx.opts.busy?.paths() ?? []
  }

  /** Mark the synced files this scope leaves out; see `SyncEngine.recordScope`. */
  recordScope(signal?: AbortSignal): Promise<void> {
    const { opts } = this.ctx
    const record: ScopeRecord = {
      selective: opts.selective,
      scriptsFolder: opts.scriptsFolder ?? DEFAULT_SCRIPTS_FOLDER,
      ...(opts.ignoreText === undefined ? {} : { ignore: opts.ignoreText }),
    }
    const marking = this.scope
      .record(
        stoppableListings(opts.fs, () => signal),
        structuredClone(record),
        this.filter,
        { signal, yieldTask: opts.yieldTask }
      )
      .catch((error: unknown) => {
        if (!(error instanceof EngineError && error.code === 'lost'))
          this.ctx.log(`scope: not recorded: ${messageOf(error)}`)
        throw error
      })
    this.marked = marking
    return marking
  }

  /** Host decisions share state with constructor/start scope publication. */
  async scopeRecorded(): Promise<void> {
    const marked = this.marked
    // Scope failures are already reported; this barrier drains its writes.
    await marked.catch(() => {})
    if (marked !== this.marked) await this.scopeRecorded()
  }

  /**
   * The hold as filed, onto the status, asking the server nothing: an engine built over a hold
   * an earlier process filed says so before a run reaches the delete check, which a paused or
   * offline one may not do for a while. A count a run
   * set while the list was read is newer, and is left alone.
   */
  async countHeld(): Promise<void> {
    const seen = this.heldSet
    const held = await this.holds.list()
    if (this.heldSet === seen) this.ctx.set({ heldDeletes: held.length })
  }

  /** The staged count, onto the status. */
  async countStaged(): Promise<number> {
    const count = await this.staging.count()
    this.ctx.set({ deferred: count })
    return count
  }

  /**
   * Pull, scan, push, pull.
   *
   * The first pull is told which paths it must not write over: what the last push kept
   * because the file changed under it, what the watcher has reported since the last scan,
   * what the last scan found and no push has recorded yet — and, when no watcher could have
   * said, every synced file whose size or mtime no longer match its entry. The scan then
   * reads the disk; a held change to a path it found clean is applied straight away, before
   * the push, and the pull after the push brings back what the server made of it all.
   *
   * `again` when one sync starts over.
   */
  async cycle(again = false): Promise<SyncReport> {
    this.connectionDecisions.clear()
    this.localDecisions.clear()
    this.scopedDecisions.clear()
    const { client, fs, state } = this.ctx.opts
    const peerPort = this.ctx.opts.peerPublications
    const copyTurns = peerPort && { peers: peerPort, state, signal: this.ctx.signal?.() }
    const scheduling = { signal: this.ctx.signal?.(), yieldTask: this.ctx.opts.yieldTask }
    let work = new ScanWork(scheduling)
    const inventory = scanSnapshot(fs, () => this.ctx.signal?.(), scheduling)
    const invalidateInventory = () => {
      inventory.invalidate()
      this.localDecisions.clear()
      this.scopedDecisions.clear()
    }
    const scanningFs = stoppableListings(inventory.fs, () => this.ctx.signal?.())
    const log = this.ctx.log
    // Recovery already owns the turn. Keep publication checks and writes available
    // without letting an inner recovery path enqueue itself behind that turn.
    const recoveryPeers = peerPort && {
      lookup: peerPort.lookup.bind(peerPort),
      lookupInstallationHistory: peerPort.lookupInstallationHistory?.bind(peerPort),
      lookupReconciliation: peerPort.lookupReconciliation?.bind(peerPort),
      reconciliationOwner: peerPort.reconciliationOwner,
      record: peerPort.record?.bind(peerPort),
    }
    const connectionPrepared = !!peerPort && !!client.prepareConnection
    const pendingCaptures = { paths: new Set<string>(), fileIds: new Set<string>() }
    const absentIntents = state.metadataKeys ? undefined : new Set<string>()
    let noStartupIntents = false
    const recover = async (preparedHead?: Awaited<ReturnType<typeof prepareRemovalHeads>>) => {
      await this.retries.load()
      if (this.retryRefusedDirectories) this.rewind = true
      const generationBefore = await state.getMeta?.(GENERATION_KEY)
      await client.prepare?.(
        fs,
        state,
        (path) =>
          this.ctx.opts.ignore?.ignores(path + '/') === true ||
          (this.ctx.opts.selective?.excludedFolders ?? []).some(
            (folder) =>
              path === folder.normalize('NFC') || path.startsWith(folder.normalize('NFC') + '/')
          ),
        this.ctx.signal?.(),
        true,
        this.ctx.opts.peerPublications,
        connectionPrepared
      )
      if (generationBefore !== (await state.getMeta?.(GENERATION_KEY))) {
        await this.retries.load()
        this.staging.records.invalidate()
        this.refused.clear()
        this.retryRefused.clear()
        this.kept.clear()
        this.unsettled.clear()
        this.unscanned = true
        this.ctx.log('sync: server generation observed; reconciling with local files preserved')
      }
      const retryPaths: string[] = []
      for (const row of await this.retries.list(work)) {
        const checkpoint = work.step()
        if (checkpoint) await checkpoint
        if (this.retries.ready(row.path)) retryPaths.push(row.path)
      }
      if (retryPaths.length) await client.retryRefusedDirectories?.(retryPaths)
      await fs.recoverConditionalFiles?.()
      const goneCopies = await recoverCopyMoves(fs, state, this.retries, log, again, recoveryPeers)
      // These recovery passes can retire each other's keys. They do not allocate
      // new pull intents, evictions or private stages in a standalone turn.
      const standalonePullKeys = peerPort ? undefined : await state.metadataKeys?.('pull-')
      await recoverPullEvictions(
        fs,
        state,
        this.ctx.signal?.(),
        this.retries,
        client,
        recoveryPeers,
        standalonePullKeys?.filter((key) => key.startsWith('pull-evict:'))
      )
      await recoverRemovals(fs, state, {
        ...this.ctx.opts.removalRetention,
        currentHead: peerPort ? undefined : client,
        preparedHead,
        pendingCaptures,
        peerPublications: recoveryPeers,
        log,
        signal: this.ctx.signal?.(),
      })
      const pendingFiles = await work.set(
        await work.map(
          standalonePullKeys?.filter((key) => key.startsWith('pull-write:')) ??
            (await state.metadataKeys?.('pull-write:')) ??
            [],
          (key) => key.slice('pull-write:'.length)
        )
      )
      if (!state.metadataKeys)
        for await (const entry of state.all()) {
          const checkpoint = work.step()
          if (checkpoint) await checkpoint
          pendingFiles.add(entry.fileId)
        }
      noStartupIntents = !!state.metadataKeys && pendingFiles.size === 0
      const recover = recoveryPeers ? recoverPullIntents : recoverPendingPullWrites
      await recover(fs, state, await work.collect(pendingFiles), client, {
        filter: this.filter,
        defer: this.ctx.opts.defer,
        absentIntents,
        peerPublications: recoveryPeers,
        log,
        expected: this.ctx.expected,
        signal: this.ctx.signal?.(),
        retries: this.retries,
      })
      await recoverOrphanStages(
        fs,
        state,
        log,
        this.ctx.signal?.(),
        !!this.ctx.opts.peerPublications,
        standalonePullKeys?.filter((key) => key.startsWith('pull-private:'))
      )
      const common = {
        peerPublications: this.ctx.opts.peerPublications,
        retries: this.retries,
        signal: this.ctx.signal?.(),
        ...(this.ctx.opts.transferBudget === undefined
          ? {}
          : { transferBudget: this.ctx.opts.transferBudget }),
        expected: this.ctx.expected,
        onApplied: this.ctx.opts.onApplied,
        refused: this.refused,
        retryRefused: this.retryRefused,
        maxFileBytes: undefined as number | undefined,
        filter: this.filter,
        // A push answered with the server's bytes for a staged path stages them, as a pull would
        ...(this.ctx.opts.defer === undefined
          ? {}
          : {
              defer: this.ctx.opts.defer,
              onDefer: (staged: Staged[]) => this.staging.stage(staged),
            }),
        log,
      }
      if (!peerPort) await resumeReceipts(client, fs, state, common)
      if (!peerPort) await client.settleDirectory?.()
      return { common, goneCopies }
    }
    const startup = async () => {
      if (connectionPrepared) await client.prepareConnection?.(scheduling.signal)
      const preparedHead = peerPort
        ? await prepareRemovalHeads(state, client, scheduling.signal)
        : undefined
      const recovered = await runPeerRecovery(
        peerPort,
        () => recover(preparedHead),
        scheduling.signal
      )
      if (peerPort) {
        await resumeReceipts(client, fs, state, recovered.common)
        await client.settleDirectory?.()
      }
      return recovered
    }
    const { common, goneCopies } = await runPeerStartup(peerPort, startup, scheduling.signal)

    // Read before a rescan winds the cursor back: only a device that has not joined yet joins.
    // A join a process started and did not finish is marked in the state, so a restart after
    // its first pull moved the cursor still joins, with the side the person chose.
    const marked = await this.joinMarked()
    if ((await state.getCursor()) > 0 && !marked) this.joined = true
    const reconciling = (await state.getMeta?.(RECONCILING_KEY)) != null
    const joining = !this.joined && !reconciling
    const joinReview = await readReconciliation(state)
    const prefer =
      joining && (!joinReview || joinReview.phase === 'complete')
        ? this.ctx.opts.joinPrefer
        : undefined
    if (joining && !marked) await this.markJoin(true)
    if (prefer !== undefined) log(`sync: joining the vault; where both hold a file, ${prefer} wins`)

    // Before the server is asked anything, so a narrowing is recorded even offline. A file
    // that came back into scope is settled by a manifest walk, so a widening always walks it,
    // whether or not the host asked for the rescan.
    await importLegacyPullHolds(state, client)
    if (goneCopies.length > 0)
      await giveUpCopyMoves(state, goneCopies, this.retries, log, (tx) => this.rewindFeed(tx))
    await this.recordScope(this.ctx.signal?.())
    const scope = await this.scope.review(scanningFs, this.filter, {
      signal: this.ctx.signal?.(),
      yieldTask: this.ctx.opts.yieldTask,
      copying: (fileId) => this.retries.copying(fileId),
    })
    for (const path of scope.forgotten) {
      const checkpoint = work.step()
      if (checkpoint) await checkpoint
      log(`scope: ${path} went while this device did not sync it; the vault's copy is kept`)
    }
    if (
      scope.forgotten.length > 0 ||
      (scope.recheck.size > 0 && !(await resumesScopeRecheck(state, scope.recheck)))
    )
      this.rewind = true
    if (await this.asides.due(scanningFs, this.filter)) {
      log('scope: a local file a server file was passed over for has gone; walking the vault')
      this.rewind = true
    }
    const vault = await client.state()
    this.ctx.set({ headSeq: vault.head_seq, cursor: await state.getCursor() })
    this.learnLimits(vault.settings.max_file_bytes, vault.settings.quota_bytes)
    common.maxFileBytes = vault.settings.max_file_bytes
    await this.retries.refreshServerPolicy(this.refusedUnder!, vault.head_seq)
    const comparisonCursor = await followedTo(state)
    let earlyPull: PullReport | null = null
    const priorReconciliation = await readReconciliation(state)
    if (
      !reconciling &&
      (!priorReconciliation || priorReconciliation.phase === 'complete') &&
      (await state.getJournal()) === null &&
      (await this.holds.decision()) === null
    ) {
      if (this.rewind) {
        await this.rewindPull()
      }
      const holding = await this.holds.held()
      await this.ctx.watch.examine()
      if (this.ctx.watch.reported.size) {
        this.localDecisions.clear()
        this.scopedDecisions.clear()
      }
      earlyPull = await this.pull(
        await work.set(chain(this.kept, this.unsettled, holding, this.ctx.watch.reported)),
        scope.recheck,
        holding
      )
      this.ctx.set({ cursor: earlyPull.cursor })
      // Retire empty remote departures before directory publication can mistake
      // their old local spellings for newly created local directories.
      await client.finishPull?.()
    }
    await this.scanWork(() =>
      refreshLocalPaths(scanningFs, state, {
        noPullIntents:
          !peerPort &&
          noStartupIntents &&
          earlyPull?.applied === 0 &&
          earlyPull.held.length === 0 &&
          !earlyPull.deferred,
        absentIntents:
          earlyPull?.applied === 0 && earlyPull.held.length === 0 && !earlyPull.deferred
            ? absentIntents
            : undefined,
        signal: this.ctx.signal?.(),
        yieldTask: this.ctx.opts.yieldTask,
      })
    )
    if (reconciling || (priorReconciliation && priorReconciliation.phase !== 'complete'))
      await this.scanWork(
        () => client.scanLocal?.(scanningFs, this.ctx.signal?.()) ?? Promise.resolve()
      )
    const quietStandalonePull =
      !peerPort && earlyPull?.applied === 0 && earlyPull.held.length === 0 && !earlyPull.deferred
    const inspection = await this.scanWork(async () => {
      const { filter, peers, protectedPaths } = await peerScanFilter(
        this.ctx.opts.peerPublications,
        scanningFs,
        state,
        this.scanFilter,
        scheduling,
        pendingCaptures,
        undefined,
        quietStandalonePull && noStartupIntents
      )
      if (peers?.changed) invalidateInventory()
      const scan = await reconciliationScan(
        scanningFs,
        state,
        filter,
        vault.head_seq,
        this.liveJournalKey,
        reconciling
          ? (JSON.parse((await state.getMeta?.(MEMBERS_KEY)) ?? '[]') as StateEntry[])
          : undefined,
        this.unscanned,
        client,
        this.ctx.signal?.(),
        comparisonCursor,
        this.retries,
        this.ctx.opts.yieldTask
      )
      return { ...scan, protectedPaths }
    })
    const reconciliation = inspection.reconciliation
    if (!reconciling && reconciliation && reconciliation.phase !== 'complete')
      await preserveRestoredEdits(
        client,
        fs,
        inspection.basis,
        inspection.found,
        this.scanFilter,
        false,
        this.ctx.opts.defer,
        copyTurns
      )
    if (!reconciling && reconciliation && reconciliation.phase !== 'complete') invalidateInventory()
    this.ctx.set({ reconciliation })

    // Read through the guarded state, and every step it leads to is a guarded write: a daemon
    // whose lock lapsed takes nothing of it (see `stillHeld`).
    const filed = await this.holds.decision()
    // What went out before a decision counts no more toward the guard.
    if (filed !== null) await this.holds.resetTally()
    const confirmed = new Set(filed?.decision.kind === 'confirm' ? filed.decision.fileIds : [])
    // Counted as each commit lands, so a push cut off half way still counts what it sent — and
    // so does a replay, whose batch may have landed before its answer was lost.
    const tally = (ops: readonly CommitOp[], tx: StateStore): Promise<void> =>
      this.gate.tallySent(ops, confirmed, tx)
    if (filed?.decision.kind === 'restore') await this.gate.putBack(filed.decision)

    if (this.rewind) {
      await this.rewindPull()
    }
    // Carried out once the feed is rewound: killed before that, the next run does it again.
    if (filed?.decision.kind === 'restore') await this.holds.settle(filed.raw)

    // A batch the last run never finished recording goes first: a scan taken over it would
    // describe a disk the state does not know about yet.
    const replayed = await resumeJournal(client, fs, state, { ...common, onCommitted: tally })
    if (replayed?.reconciliationRequired) return this.cycle(true)
    // Receipt settlement may replace bytes before the resumed pull. Inventory
    // and persisted-hint validation must use those installed source stamps.
    if (replayed !== null) invalidateInventory()
    this.liveJournalKey = undefined
    for (const path of replayed?.kept ?? []) {
      const checkpoint = work.step()
      if (checkpoint) await checkpoint
      this.kept.add(path)
    }
    const leaving =
      !reconciliation || reconciliation.phase === 'complete'
        ? await client.syncDirectories?.()
        : undefined

    // The watcher's latest batch, without waiting for the debounce: what it holds is exactly
    // what the pull must not write over.
    const reported = this.ctx.watch.reported
    await this.ctx.watch.examine()
    if (this.ctx.watch.reported.size) {
      this.localDecisions.clear()
      this.scopedDecisions.clear()
    }
    const holding = await this.holds.held()
    const protect = await work.set(chain(this.kept, reported, this.unsettled, holding))
    if (inspection.found.dirty.size)
      for await (const entry of state.all()) {
        const checkpoint = work.step()
        if (checkpoint) await checkpoint
        if (inspection.found.dirty.has(entry.wirePath)) protect.add(entry.wirePath)
      }
    const recheck = new Set(scope.recheck)
    const fencedGeneration = inspection.fencedMoves.length
      ? ((await state.getMeta?.(GENERATION_KEY)) ?? null)
      : null
    for (const fenced of inspection.fencedMoves) {
      if (
        !fenced.commitAttempted ||
        !fenced.origin ||
        fenced.origin.generation !== fencedGeneration
      )
        continue
      for (const op of fenced.ops) {
        if (op.op !== 'move') continue
        const base = await state.byFileId(op.file_id)
        if (
          base?.versionId !== op.base_version_id ||
          holding.has(base.wirePath) ||
          (await fs.stat(base.path)) !== null ||
          (await fs.stat(op.to_path)) === null
        )
          continue
        // The archived local move accounts for the missing source. Recheck
        // its remote identity before scan can infer a delete at the old name.
        recheck.add(op.file_id)
        protect.delete(base.wirePath)
      }
    }
    const first = earlyPull ?? (await this.pull(protect, recheck, holding))
    if (earlyPull === null && first.applied > 0) invalidateInventory()
    if (reconciling)
      await preserveGenerationConflicts(
        client,
        fs,
        state,
        inspection.found,
        first.held,
        this.scanFilter,
        copyTurns
      )
    if (reconciling) invalidateInventory()
    // Content inspection and conflict preservation are durable independently of upload.
    // A later network failure must not request another full content sweep on restart.
    if (reconciliation?.phase === 'requested') {
      reconciliation.phase = 'review'
      await state.setMeta?.(RECONCILIATION_KEY, JSON.stringify(reconciliation))
      this.ctx.set({ reconciliation })
    }
    this.ctx.set({ cursor: first.cursor })
    const releasedStaged = await this.staging.tidy(await work.set(chain(protect, this.busy())))
    if (releasedStaged) invalidateInventory()
    // A walk that finished has confirmed every file back in scope, or taken it.
    if (first.bootstrapped) await this.scope.settle(scope.recheck)

    // Paths reported before the scan are taken in by it; anything reported while it reads
    // the tree may or may not be, and stays for the next run.
    const seen = await work.collect(reported)
    // A lost note's text is only on the server now; it is read back to tell an edited rename
    // from a delete and an unrelated create (`likeness.ts`).
    const previousLocal = new Map<string, StateEntry>()
    const previous = (entry: StateEntry): Promise<Uint8Array | null> =>
      previousBytesForRename(client, scanningFs, entry, this.ctx.signal?.(), previousLocal)
    await this.scanWork(
      () => client.scanLocal?.(scanningFs, this.ctx.signal?.(), reported) ?? Promise.resolve()
    )
    const observed =
      !releasedStaged &&
      (earlyPull !== null || (first.applied === 0 && replayed === null && !reconciling))
        ? inspection.found
        : undefined
    // Deletes that wait for the person, and what the server refused a moment ago.
    const waiting = await work.set(
      chain(
        await work.map(await this.holds.list(), (one) => one.fileId),
        await this.staging.settledDeletes()
      )
    )
    const withheld = (op: CommitOp, path: string): boolean =>
      ('file_id' in op && waiting.has(op.file_id) && !confirmed.has(op.file_id)) ||
      client.pathRefusal?.(path) !== undefined ||
      !this.retries.ready(path, 'push', retryAttempt(op))
    const quietInspection =
      quietStandalonePull &&
      replayed === null &&
      !releasedStaged &&
      !reconciling &&
      (!reconciliation || reconciliation.phase === 'complete')
    const {
      filter: currentFilter,
      peers,
      protectedPaths,
    } = await this.scanWork(() =>
      peerScanFilter(
        this.ctx.opts.peerPublications,
        scanningFs,
        state,
        this.scanFilter,
        scheduling,
        pendingCaptures,
        quietInspection ? inspection.protectedPaths : undefined
      )
    )
    if (peers?.changed) invalidateInventory()
    const known = peers?.changed || currentFilter !== this.scanFilter ? undefined : observed
    const verifyPaths = await work.set(
      chain(known === undefined ? inspection.found.dirty : [], reported)
    )
    const found = await this.scanWork(() =>
      scan(scanningFs, state, currentFilter, {
        recoveryPaths: peerPort ? undefined : protectedPaths,
        hintEpoch: quietInspection ? inspection.hintEpoch : undefined,
        yieldTask: this.ctx.opts.yieldTask,
        retries: this.retries,
        signal: this.ctx.signal?.(),
        persistHints: true,
        known,
        log,
        previous,
        withheld,
        verifyPaths,
        // On identityless shared hosts the digest pairing is the only rename
        // evidence that survives a peer publishing the other name.
        pairMoves:
          !reconciliation ||
          reconciliation.phase === 'complete' ||
          (peerPort !== undefined && scanningFs.fileIdentity === undefined),
        exactMovesOnly: reconciliation != null && reconciliation.phase !== 'complete',
        reviewMoveSource:
          peerPort && reconciliation?.phase === 'review' && scanningFs.fileIdentity
            ? async (row) => {
                const proof = await peerPort.lookup({ fileId: row.fileId })
                return (
                  proof.status === 'published' &&
                  proof.observed === null &&
                  proof.generation === ((await state.getMeta?.(GENERATION_KEY)) ?? null) &&
                  proof.entry.path === row.path &&
                  proof.entry.versionId === row.versionId
                )
              }
            : undefined,
      })
    )
    for (const path of seen) {
      const checkpoint = work.step()
      if (checkpoint) await checkpoint
      if (!peers?.blocked.has(path)) reported.delete(path)
    }
    const generation = peerPort ? ((await state.getMeta?.(GENERATION_KEY)) ?? null) : null
    const movedSources = new Set<string>()
    const heldById = new Map(
      await work.map(first.held, (change) => [change.file_id, change] as const)
    )
    const ops = []
    for (const op of found.ops) {
      const checkpoint = work.step()
      if (checkpoint) await checkpoint
      if (
        op.op === 'create' &&
        peerPort?.matchesPendingInstallation &&
        !(await state.get(op.path)) &&
        (await peerPort.matchesPendingInstallation({
          path: op.path,
          sha: op.sha,
          size: op.size,
          generation,
        }))
      )
        continue
      if (op.op === 'delete') {
        const row = await state.byFileId(op.file_id)
        const pendingMove = heldById.get(op.file_id)
        const heldMoveAtLocalDestination =
          row &&
          pendingMove?.op === 'move' &&
          pendingMove.prev_path === row.wirePath &&
          pendingMove.path !== row.wirePath &&
          // A divergent note in recovery review still needs its explicit
          // delete decision, even after its old bytes reached the new name.
          !(
            reconciliation?.phase === 'review' &&
            pendingMove.kind === 'note' &&
            pendingMove.sha !== row.sha
          ) &&
          found.hashes.get(pendingMove.path) === row.sha &&
          found.infos.get(pendingMove.path)?.size === row.size &&
          !(await olderPull(state, pendingMove, row))
        // Matching bytes elsewhere explain why the old name may be missing.
        // They do not prove ownership of the file at the other name.
        let heldBytesElsewhere = false
        if (
          row &&
          !confirmed.has(op.file_id) &&
          ((peerPort && pendingMove?.op === 'modify' && pendingMove.path === row.wirePath) ||
            pendingMove?.op === 'move')
        ) {
          for (const [path, sha] of found.hashes) {
            const checkpoint = work.step()
            if (checkpoint) await checkpoint
            if (
              path !== row.wirePath &&
              sha === pendingMove.sha &&
              found.infos.get(path)?.size === pendingMove.size
            ) {
              heldBytesElsewhere = true
              break
            }
          }
        }
        // A held create can be current-head recovery of a tracked identity.
        // An update at another name likewise proves our ledger path is stale.
        // A current server tombstone should settle locally before another delete.
        // A held move can find the old bytes already at its exact destination.
        if (
          row &&
          !confirmed.has(op.file_id) &&
          (heldMoveAtLocalDestination ||
            pendingMove?.op === 'create' ||
            (pendingMove?.op === 'delete' && !(await olderPull(state, pendingMove, row))) ||
            (pendingMove?.op === 'modify' &&
              (pendingMove.path !== row.wirePath || heldBytesElsewhere)) ||
            (pendingMove?.op === 'move' &&
              (heldBytesElsewhere ||
                (peerPort &&
                  pendingMove.prev_path !== null &&
                  pendingMove.prev_path !== row.wirePath &&
                  (await fs.stat(pendingMove.prev_path)) !== null))))
        ) {
          movedSources.add(op.file_id)
          found.dirty.delete(row.wirePath)
          continue
        }
        const proof = await peerPort?.lookup({ fileId: op.file_id })
        if (
          row &&
          proof &&
          (proof.status === 'published' || proof.status === 'removed') &&
          proof.generation === generation &&
          (proof.status === 'removed'
            ? proof.fileId === row.fileId &&
              proof.path === row.path &&
              !(await olderPull(state, { file_id: row.fileId, seq: proof.seq }, row))
            : proof.entry.fileId === row.fileId &&
              proof.entry.path !== row.path &&
              !(await olderPull(state, { file_id: row.fileId, seq: proof.seq }, row)))
        ) {
          found.dirty.delete(row.wirePath)
          continue
        }
      }
      ops.push(op)
    }
    this.unscanned = false
    const unsettled = await work.set(found.dirty)
    for (const path of peers?.blocked ?? [])
      if (this.unsettled.has(path) || this.kept.has(path)) unsettled.add(path)
    this.unsettled = unsettled
    const judged = await this.gate.judge(
      await this.staging.settleDeletes(ops),
      confirmed,
      await work.set(await work.map(first.held, (change) => change.file_id))
    )
    this.ctx.set({ pending: judged.length })
    await this.noteCollisions(found.collisions, work)
    this.noteUnsyncable(found.unsyncable ?? [])

    let before = first
    if (first.held.length > 0) {
      const holding = await this.holds.held()
      const again = await this.pull(
        await work.set(chain(found.dirty, this.kept, holding)),
        movedSources,
        holding
      )
      before = await fold(first, again, work)
      this.ctx.set({ cursor: again.cursor })
    }

    let sent: PushReport
    try {
      sent = await push(
        client,
        fs,
        state,
        { ...found, ops: judged },
        {
          ...common,
          ...(prefer === undefined ? {} : { prefer }),
          onProgress: (left) => this.ctx.set({ pending: left }),
          onCommitted: tally,
        }
      )
    } catch (error) {
      this.liveJournalKey = (await state.getJournal())?.idempotencyKey
      // A push that failed says nothing reliable about what is left: the scan's count stands.
      this.ctx.set({ pending: judged.length })
      throw error
    }
    // Drain acknowledged bookkeeping even if pause arrived during the issued commit.
    work = new ScanWork({ yieldTask: this.ctx.opts.yieldTask })
    // The confirmed deletes have gone out with the rest; the decision is done with.
    if (filed?.decision.kind === 'confirm') await this.holds.settle(filed.raw)
    const pushed = await foldPush(replayed, sent, work)
    await this.staging.afterPush(judged)
    // The join's creates have been answered: whatever the pulls still hold is ordinary sync
    // from here, and no later create carries the preference.
    if (joining) await this.markJoin(false)
    this.joined = true
    this.kept = await this.leftBy(pushed)
    this.unsettled = new Set()
    this.ctx.set({
      pending: this.kept.size,
      headSeq: pushed.committed?.head_seq ?? this.ctx.status().headSeq,
    })

    // The files of a deleted folder have gone, so the folder can: before the pull, which brings
    // back whatever another device has put into it.
    if (
      leaving &&
      !this.ctx.stopping() &&
      judged.some((op) => op.op === 'delete' && leaving.has(op.file_id))
    )
      await client.syncDirectories?.()

    let secondPull: PullReport | null = null
    // A stop during upload/commit still records its ledger and clears the journal. Once
    // those durable writes have finished there is no reason to start another server read.
    if (!this.ctx.stopping() && (pushed.committed !== null || before.held.length > 0)) {
      const holding = await this.holds.held()
      secondPull = await this.pull(await work.set(chain(this.kept, holding)), movedSources, holding)
      this.ctx.set({ cursor: secondPull.cursor })
    }
    if (!this.ctx.stopping()) await client.finishPull?.()
    // Include refusals discovered by either pull, not only directory publication.
    for (const refusal of client.directoryRefusals?.() ?? []) {
      const checkpoint = work.step()
      if (checkpoint) await checkpoint
      pushed.rejected.push({
        op: { op: 'mkdir', path: refusal.path },
        path: refusal.path,
        code: refusal.code,
        message: refusal.message,
      })
      this.kept.add(refusal.path)
    }
    this.ctx.set({ pending: this.kept.size })
    for (const { op, code, message } of pushed.rejected) {
      const checkpoint = work.step()
      if (checkpoint) await checkpoint
      const path =
        'path' in op
          ? op.path
          : op.op === 'move'
            ? op.to_path
            : 'file_id' in op
              ? (await state.byFileId(op.file_id))?.wirePath
              : undefined
      if (path !== undefined)
        await this.retries.failed(
          path,
          'push',
          new Error(`${code}: ${message}`),
          false,
          state,
          undefined,
          retryAttempt(op),
          // Refused for these bytes, not for a batch that was too long to read.
          'sha' in op && code === this.refused.get(op.sha)?.code && FINAL_REFUSALS.has(code)
        )
    }
    const rejectedOps = new Set<object>()
    for (const refusal of pushed.rejected) {
      const checkpoint = work.step()
      if (checkpoint) await checkpoint
      rejectedOps.add(refusal.op)
    }
    const finals = new Map<string, string | undefined>()
    for (const row of await this.retries.list(work))
      if (row.final) finals.set(row.path, row.attempt)
    /** Paths with nothing left to settle: the server has said no to the bytes they still hold. */
    const settledNo = new Set<string>()
    for (const op of judged) {
      const checkpoint = work.step()
      if (checkpoint) await checkpoint
      const path =
        op.op === 'create'
          ? op.path
          : op.op === 'move'
            ? op.to_path
            : (await state.byFileId(op.file_id))?.wirePath
      if (path !== undefined && !this.kept.has(path) && !rejectedOps.has(op))
        await this.retries.succeeded(path, 'push')
      if (path !== undefined && finals.has(path) && finals.get(path) === retryAttempt(op))
        settledNo.add(path)
    }
    if (reconciliation && reconciliation.phase !== 'complete') {
      // A file over the cap is reported and stays as it is. It would keep the check open for
      // ever, and with it every folder change and every delete of this device. So would a file on
      // its way to a conflict copy, which has a record of its own and is held by that alone.
      const copies = this.retries.heldForCopies()
      const open = (path: string | undefined): boolean =>
        path === undefined || !(settledNo.has(path) || copies.has(path))
      const unresolved =
        (await work.collect(this.retries.list(), (row) => open(row.path))).length > 0 ||
        (await this.holds.list()).length > 0 ||
        (await work.collect(sent.rejected, (one) => open(one.path))).length > 0 ||
        (await work.collect(sent.kept, open)).length > 0 ||
        (await work.collect(this.kept, open)).length > 0 ||
        (
          await work.collect(
            (secondPull ?? before).held,
            (one) => !settledNo.has(one.path) && !this.retries.copying(one.file_id)
          )
        ).length > 0 ||
        this.ctx.stopping()
      reconciliation.phase = unresolved ? 'review' : 'complete'
      await transact(state, async (tx) => {
        await tx.setMeta?.(RECONCILIATION_KEY, JSON.stringify(reconciliation))
        if (reconciling && !unresolved) {
          await tx.setMeta?.(MEMBERS_KEY, null)
          await tx.setMeta?.(RECONCILING_KEY, null)
        }
      })
      this.ctx.set({ reconciliation })
    }
    const skippedPaths = new Set<string>(),
      heldPaths = new Set<string>()
    for (const item of found.skipped) {
      const checkpoint = work.step()
      if (checkpoint) await checkpoint
      skippedPaths.add(item.path)
    }
    for (const item of (secondPull ?? before).held) {
      const checkpoint = work.step()
      if (checkpoint) await checkpoint
      heldPaths.add(item.path)
    }
    for (const row of await this.retries.list(work)) {
      const checkpoint = work.step()
      if (checkpoint) await checkpoint
      if (!this.retries.ready(row.path)) continue
      if (
        (row.phase === 'scan' && !skippedPaths.has(row.path)) ||
        (row.phase === 'pull' && !heldPaths.has(row.path)) ||
        (row.phase === 'push' && !this.kept.has(row.path))
      )
        await this.retries.succeeded(row.path, row.phase)
    }
    // An issued push may have settled after pause. Return its acknowledged
    // report without starting a new retention pass; resume owns that work.
    if (!this.ctx.signal?.().aborted) {
      const prune = () =>
        recoverRemovals(fs, state, {
          ...this.ctx.opts.removalRetention,
          peerPublications: recoveryPeers,
          log,
          signal: this.ctx.signal?.(),
        })
      if (peerPort?.withEffectTurn) await peerPort.withEffectTurn(prune, this.ctx.signal?.())
      else await prune()
    }
    return {
      pull: before,
      push: pushed,
      secondPull,
      collisions: found.collisions,
      unsyncable: found.unsyncable ?? [],
      deferred: await this.countStaged(),
      joined: joining,
    }
  }

  /** Whether the state holds a join a run started and no run finished (`JOIN_KEY`). */
  private async joinMarked(): Promise<boolean> {
    const state = this.ctx.opts.state
    return state.getMeta !== undefined && (await state.getMeta(JOIN_KEY)) !== null
  }

  private async rewindPull(): Promise<void> {
    const { client, state } = this.ctx.opts
    this.rewind = false
    await transact(state, (tx) => this.rewindFeed(tx))
    // After a crash, either the refusal remains visible or the durable cursor
    // forces a fresh manifest. Never retire the obligation before its rewind.
    if (this.retryRefusedDirectories) {
      await client.retryRefusedDirectories?.()
      this.retryRefusedDirectories = false
    }
  }

  /** The next pull walks the manifest from the start; the caller owns the transaction. */
  private async rewindFeed(tx: StateStore): Promise<void> {
    const cursor = await tx.getCursor()
    const generation = (await tx.getMeta?.(GENERATION_KEY)) ?? null
    const prior = JSON.parse((await tx.getMeta?.('pull-rewind-frontier')) ?? 'null')
    let since: number | null =
      cursor > 0
        ? cursor
        : prior?.generation === generation && Number.isSafeInteger(prior.since) && prior.since >= 0
          ? prior.since
          : null
    if (since === null) {
      for await (const _entry of tx.all()) {
        since = 0
        break
      }
    }
    // A live manifest omits tombstones. Keep the old feed frontier until
    // its tail is consumed, including deletions racing with this inventory.
    await tx.setMeta?.(
      'pull-rewind-frontier',
      since === null ? null : JSON.stringify({ since, generation })
    )
    await tx.setCursor(0)
    await tx.setMeta?.('pull-manifest-progress', null)
    await tx.setMeta?.('pull-manifest-page', null)
  }

  private async scanWork<T>(work: () => Promise<T>): Promise<T> {
    this.ctx.scanning?.(true)
    try {
      return await work()
    } finally {
      this.ctx.scanning?.(false)
    }
  }

  /**
   * Mark a join begun, before its first pull, or finished, once its push is answered. A store
   * that keeps nothing beside its entries keeps no mark, and a restart there joins only while
   * the cursor is still 0.
   */
  private async markJoin(open: boolean): Promise<void> {
    await this.ctx.opts.state.setMeta?.(JOIN_KEY, open ? 'open' : null)
  }

  /** A line for each collision the scan has not held before; none for one it still holds. */
  private async noteCollisions(collisions: CaseCollision[], work: ScanWork): Promise<void> {
    const now = new Set<string>()
    for (const { path, wirePath, with: synced } of collisions) {
      const checkpoint = work.step()
      if (checkpoint) await checkpoint
      now.add(wirePath)
      if (this.collided.has(wirePath)) continue
      const points = (text: string) =>
        Array.from(text)
          .map((ch) => 'U+' + ch.codePointAt(0)!.toString(16).toUpperCase())
          .join(' ')
      this.ctx.log(
        (path.normalize('NFC') === synced.normalize('NFC')
          ? `scan: normalization collision: ${path} (${points(path)}): ${synced} (${points(synced)}); `
          : `scan: held ${path}: ${synced} is synced under the same name but for case; `) +
          'rename one of them to sync both'
      )
    }
    this.collided = now
  }

  /** A line for each name the wire refuses when it is met, and again when what it keeps changes. */
  private noteUnsyncable(names: UnsyncableName[]): void {
    this.unsyncable = names
    const now = new Set<string>()
    for (const name of names) {
      const line = `scan: ${JSON.stringify(name.path)}: ${unsyncableReason(name)}`
      now.add(line)
      if (!this.misnamed.has(line)) this.ctx.log(line)
    }
    this.misnamed = now
  }

  /**
   * The server's cap and quota, as this run heard them. A refusal was given under some cap
   * and some quota; when either moves, the shas refused under the old ones get another try.
   */
  private decide(
    cache: Map<string, Map<number, boolean>>,
    path: string,
    size: number,
    compute: () => boolean
  ): boolean {
    let sizes = cache.get(path)
    if (sizes?.has(size)) return sizes.get(size)!
    const decision = compute()
    if (!sizes) {
      sizes = new Map()
      cache.set(path, sizes)
    }
    sizes.set(size, decision)
    return decision
  }

  private learnLimits(maxFileBytes: number, quotaBytes: number | null): void {
    if (this.serverCap !== maxFileBytes) this.scopedDecisions.clear()
    this.serverCap = maxFileBytes
    const under = `${this.ctx.opts.selective.maxFileBytes ?? ''}/${maxFileBytes}/${quotaBytes ?? ''}`
    if (this.refusedUnder !== null && this.refusedUnder !== under && this.refused.size > 0) {
      this.ctx.log(
        `push: the cap or the quota changed; ${this.refused.size} refused files get another try`
      )
      this.refused.clear()
      this.retryRefused.clear()
    }
    this.refusedUnder = under
  }

  /** Explicit host retry may probe a refusal again; an unrelated due timer may not. */
  retryFileRefusals(paths?: readonly string[]): void {
    if (paths !== undefined) {
      if (!paths.length) return
      const observed = new Map(this.refused)
      for (const path of paths) this.retryRefused.set(path, observed)
      return
    }
    this.retryRefused.clear()
    this.refused.clear()
  }

  /**
   * The wire paths a push left as unpushed typing, which no pull may write over until the
   * next scan has sent them: what it kept on the old base, and the files of every op the
   * server refused — the pusher leaves those exactly as the scan found them, so the next
   * scan sends them again. A refused move names both ends: the entry still says the old
   * path, and the file lies at the new one — unless the pusher has put it back, in which
   * case there is nothing left to send, and the pull may settle the file where the server did.
   */
  private async leftBy(pushed: PushReport): Promise<Set<string>> {
    const work = new ScanWork({ yieldTask: this.ctx.opts.yieldTask })
    const kept = await work.set(pushed.kept)
    for (const { op } of pushed.rejected) {
      const checkpoint = work.step()
      if (checkpoint) await checkpoint
      if (op.op === 'mkdir') {
        kept.add(op.path)
        continue
      }
      if (op.op === 'create') {
        // A refused create whose bytes the state now records under that path was sent again
        // in this very run — a replayed batch the server turned away, then the scan's own —
        // and there is nothing left of it to protect.
        if ((await this.ctx.opts.state.get(op.path))?.sha !== op.sha) kept.add(op.path)
        continue
      }
      const entry = await this.ctx.opts.state.byFileId(op.file_id)
      if (op.op === 'modify' && entry?.sha === op.sha) continue
      if (op.op === 'move' && entry !== null && (await this.back(entry))) continue
      if (entry !== null) kept.add(entry.wirePath)
      if (op.op === 'move') kept.add(op.to_path)
    }
    return kept
  }

  /** Whether the file is at its entry's path, as the entry describes it. */
  private async back(entry: StateEntry): Promise<boolean> {
    const have = await this.ctx.opts.fs.stat(entry.path)
    return have !== null && have.size === entry.size && have.mtime === entry.mtime
  }

  /** One pull, over none of `dirty` and none of the files busy now. */
  private async pull(
    dirty: Set<string>,
    recheck?: Set<string>,
    noted?: Set<string>
  ): Promise<PullReport> {
    const { client, fs, state } = this.ctx.opts
    const report = await pull(client, fs, state, {
      localChanges: async () => {
        await this.ctx.watch.examine()
        return this.ctx.watch.reported
      },
      prefetchBytes: this.ctx.opts.prefetchBytes,
      peerPublications: this.ctx.opts.peerPublications,
      stillHeld: this.ctx.opts.stillHeld,
      placementConcurrency: this.ctx.opts.placementConcurrency,
      retries: this.retries,
      signal: this.ctx.signal?.(),
      protectMissing: true,
      ...(this.ctx.opts.transferBudget === undefined
        ? {}
        : { transferBudget: this.ctx.opts.transferBudget }),
      filter: this.filter,
      dirty: await new ScanWork(scanScheduling(state)).set(chain(dirty, this.busy())),
      ...(recheck === undefined || recheck.size === 0 ? {} : { recheck }),
      ...(noted === undefined || noted.size === 0 ? {} : { noted }),
      expected: this.ctx.expected,
      onApplied: this.ctx.opts.onApplied,
      // Filed as each one is passed, before the pull saves a cursor past it.
      onAside: (path, wirePath) => this.asides.add(new Map([[path, wirePath]])),
      // Filed the same way, before the cursor moves past them.
      ...(this.ctx.opts.defer === undefined
        ? {}
        : {
            defer: (path: string) => {
              if (this.ctx.opts.stillHeld?.() === false)
                throw new EngineError('lost', 'runtime lost its vault claim')
              return this.ctx.opts.defer!(path)
            },
            onDefer: (staged: Staged[]) => this.staging.stage(staged),
          }),
      log: this.ctx.log,
    })
    if ((report.noted ?? 0) > 0) await this.holds.setNoted(true)
    if (report.settled !== undefined) await this.gate.release(report.settled)
    // A staged change whose file this pull moved on is out of date: it goes now, not at a push
    // that may never land.
    await this.staging.afterPull()
    await this.countStaged()
    return report
  }
}
import { chain, ScanWork, scanScheduling } from './scanWork.js'
