import { ScanWork, scanScheduling, type ScanScheduling } from './scanWork.js'
import { transact } from './stateTransaction.js'
import { isFileFailure, type FileRetries } from './fileRetry.js'
import type { FileInfo, FileSystem } from './fs.js'
import { revalidationPaths, scan, type ScanFilter, type ScanResult } from './scanner.js'
import type { Journal, StateEntry, StateStore } from './state.js'
import type { EngineClient } from './engineClient.js'
import { fingerprintFile, freshFingerprintFile, sweepFingerprintFile } from './fs.js'
import { encodeText, sha256 } from './hash.js'
import { downloadToStage, MAX_TEXT_BYTES, TransferBudget } from './streaming.js'
import { AbeleError, fitGeneratedName, type ChangeItem } from '@abele/sync-protocol'
import { isEngineOwn } from './selective.js'
import { refusedName } from './unsyncable.js'
import { StagedChanges } from './defer.js'
import { DeleteHolds, DEFAULT_DELETE_WINDOW_MS } from './deletes.js'
import { checkCancellation } from './cancellation.js'
import { authoredDirectory, authoredJournal } from './journalOrigin.js'
import { wentWithFolder } from './v2Directories.js'
import { scanHintEpoch, readScanHint, writeScanHint } from './scanHints.js'
import { retentionSnapshot } from './removalRetention.js'

/** Reserved engine storage, not an arbitrary file under .abele-sync. Payloads
 * here still participate in SHA absence proofs and durable owner checks; only
 * housekeeping metadata is excluded from the before/after mutation comparison. */
function recoveryHousekeeping(path: string): boolean {
  return (
    /^\.abele-sync\/(?:lock|journal\.json|state\.db(?:-wal|-shm)?|agent\.sqlite(?:-wal|-shm)?)$/.test(
      path
    ) ||
    path === '.abele-sync/retained-removals/summary.json' ||
    /^\.abele-sync\/tmp\/[a-f0-9]{24}$/.test(path) ||
    /^\.abele-sync\/(?:stages|conditional|installations|retained-removals)\/(?:[a-f0-9]{32}|[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12})\/(?:meta\.json|meta\.next|intent\.json|data|base|victim)$/.test(
      path
    )
  )
}

async function currentUnsubmittedJournal(state: StateStore, journal: Journal): Promise<boolean> {
  const age = Date.now() - Date.parse(journal.startedAt)
  return (
    journal.commitAttempted === false &&
    journal.origin !== undefined &&
    Number.isFinite(age) &&
    age >= 0 &&
    age < 86400000 &&
    journal.origin.cursor === (await state.getCursor()) &&
    journal.origin.generation === ((await state.getMeta?.('server-restore-generation')) ?? null)
  )
}

/** Archiving grants no delete/move authority and never replaces current bytes.
 * Preserve an independently available old payload, or a proven later local
 * version of a recent authored, never-submitted create. */
async function recoverableEditedCreate(
  state: StateStore,
  journal: Journal,
  op: Extract<Journal['ops'][number], { op: 'create' }>,
  fs: FileSystem,
  client?: EngineClient
): Promise<false | { path: string | null; current?: { sha: string; size: number } }> {
  const source = journal.conflictSources?.find(
    (row) =>
      row.op === JSON.stringify(op) &&
      row.source.path === op.path &&
      row.source.sha === op.sha &&
      row.source.size === op.size
  )?.source
  if (
    !(await currentUnsubmittedJournal(state, journal)) ||
    !source ||
    (await fs.stat(op.path)) === null
  )
    return false
  if (client && (await client.hasBlob(op.sha))) return { path: null }
  if (fs.listRecoveryFiles)
    for await (const file of fs.listRecoveryFiles()) {
      if (file.path === op.path || file.size !== op.size) continue
      const proof = await freshFingerprintFile(fs, file.path, sha256)
      if (proof.size === op.size && proof.sha === op.sha) return { path: file.path }
    }
  // With recent same-generation authorship and no attempted submission, a
  // physically different, later local version supersedes the captured create.
  // No engine action discarded the old bytes: the local writer replaced them.
  // Same-stat/older replacements remain ambiguous and retain the refusal.
  const before = await fs.stat(op.path)
  if (!source.identity || !before || before.mtime <= source.mtime) return false
  const current = await freshFingerprintFile(fs, op.path, sha256)
  const after = await fs.stat(op.path)
  if (
    current.sha === op.sha ||
    current.size !== before.size ||
    after?.size !== before.size ||
    after.mtime !== before.mtime ||
    after.ctime !== before.ctime
  )
    return false
  return { path: op.path, current }
}

/** A deleted, never-submitted create is superseded intent, not lost user content.
 * Never infer this from missing bytes alone: old/uncertain journals remain fenced. */
async function supersededCreates(
  state: StateStore,
  journal: Journal,
  fs?: FileSystem,
  client?: EngineClient
): Promise<boolean> {
  const age = Date.now() - Date.parse(journal.startedAt)
  if (
    !fs ||
    !client ||
    !state.setMeta ||
    journal.commitAttempted !== false ||
    !journal.origin ||
    !Number.isFinite(age) ||
    age < 0 ||
    age >= 86400000 ||
    journal.origin.cursor !== (await state.getCursor()) ||
    journal.origin.generation !== ((await state.getMeta?.('server-restore-generation')) ?? null)
  )
    return false
  const dropped = new Set<Journal['ops'][number]>()
  for (const op of journal.ops) {
    if (op.op !== 'create' && op.op !== 'modify') continue
    const path = op.op === 'create' ? op.path : (await state.byFileId(op.file_id))?.path
    if (!path) return false
    if ((await fs.stat(path)) !== null) {
      if (
        (await freshFingerprintFile(fs, path, sha256)).sha !== op.sha &&
        (op.op !== 'create' || !(await recoverableEditedCreate(state, journal, op, fs, client)))
      )
        return false
      continue
    }
    if (
      op.op !== 'create' ||
      !journal.conflictSources?.some(
        (row) =>
          row.op === JSON.stringify(op) &&
          row.source.path === path &&
          row.source.sha === op.sha &&
          row.source.size === op.size
      )
    )
      return false
    dropped.add(op)
  }
  if (!dropped.size) return false
  // Validate the entire proposed retirement together. A later create's server
  // probe can race with a copy of an earlier create, even with unchanged stat.
  // Ordinary filtered listings cannot establish this absence proof.
  const list = fs.listRecoveryFiles?.bind(fs)
  if (!list) return false
  const sizes = new Set<number>(),
    shas = new Set<string>()
  for (const op of dropped) {
    if (op.op !== 'create') return false
    sizes.add(op.size)
    shas.add(op.sha)
  }
  const inventory = async (): Promise<string | null> => {
    const rows: string[] = []
    for await (const file of list()) {
      const housekeeping = recoveryHousekeeping(file.path)
      // Lock/ledger/journal metadata is not a user-payload candidate. Reserved
      // payload objects still need fresh SHA checks, even when their stat changes
      // are housekeeping; ownership checks below cover stages and retention too.
      if (
        housekeeping &&
        !/\/(?:data|base|victim)$/.test(file.path) &&
        !/^\.abele-sync\/tmp\/[a-f0-9]{24}$/.test(file.path)
      )
        continue
      let sha: string | null = null
      if (sizes.has(file.size)) {
        sha = (await freshFingerprintFile(fs, file.path, sha256)).sha
      }
      if (sha !== null && shas.has(sha)) return null
      // Record candidate content as well as stat: same-stat rewrites are mutations.
      if (!housekeeping) rows.push(JSON.stringify({ ...file, sha }))
    }
    return JSON.stringify(rows.sort())
  }
  const before = await inventory()
  if (before === null) return false
  if ((await retentionSnapshot(fs)).some((row) => shas.has(row.expected.sha))) return false
  if (fs.listStages) for await (const _stage of fs.listStages()) return false
  for (const sha of shas) if (await client.hasBlob(sha)) return false
  // One fresh complete inventory AFTER ALL probes checks every proposed drop.
  const after = await inventory()
  if (after === null || after !== before) return false
  if ((await retentionSnapshot(fs)).some((row) => shas.has(row.expected.sha))) return false
  if (fs.listStages) for await (const _stage of fs.listStages()) return false
  // Recheck absence after the read-only search. No recovery filesystem mutation is allowed.
  for (const op of dropped)
    if (op.op !== 'create' || (await fs.stat(op.path)) !== null) return false
  const key = crypto.randomUUID()
  await transact(state, async (tx) => {
    await tx.setMeta!(`superseded-create-journal:${key}`, JSON.stringify(journal))
    await tx.setJournal({
      ...journal,
      idempotencyKey: key,
      batchId: crypto.randomUUID(),
      ops: journal.ops.filter((op) => !dropped.has(op)),
      conflictSources: journal.conflictSources?.filter(
        (row) => ![...dropped].some((op) => row.op === JSON.stringify(op))
      ),
    })
  })
  return true
}

async function stagedPaths(
  state: StateStore,
  work = new ScanWork(scanScheduling(state))
): Promise<Set<string>> {
  const paths = new Set<string>()
  for (const record of await new StagedChanges(state).list()) {
    const checkpoint = work.step()
    if (checkpoint) await checkpoint
    const entry = await state.byFileId(record.change.file_id)
    for (const path of [
      record.change.path,
      record.change.prev_path,
      record.settled?.path,
      entry?.wirePath,
    ])
      if (path) paths.add(path)
  }
  return paths
}

export const RECONCILIATION_KEY = 'content-reconciliation'
export interface ReconciliationState {
  phase: 'requested' | 'review' | 'complete'
  reason: string
}

export async function readReconciliation(state: StateStore): Promise<ReconciliationState | null> {
  const raw = await state.getMeta?.(RECONCILIATION_KEY)
  if (!raw) return null
  const value = JSON.parse(raw) as ReconciliationState
  if (
    !['requested', 'review', 'complete'].includes(value.phase) ||
    typeof value.reason !== 'string'
  )
    throw new Error('invalid reconciliation state; preserve the ledger for recovery')
  return value
}

export async function requestReconciliation(
  state: StateStore,
  reason = 'requested by host'
): Promise<void> {
  if (!state.setMeta) throw new Error('reconciliation requires durable metadata')
  const decision = await state.getMeta?.('delete-decision')
  const decisionKey = decision
    ? `reconciliation-decision:${await sha256(encodeText(decision))}`
    : null
  await transact(state, async (tx) => {
    if (decisionKey) {
      await tx.setMeta!(decisionKey, decision!)
      await tx.setMeta!('delete-decision', null)
    }
    await tx.setMeta!(RECONCILIATION_KEY, JSON.stringify({ phase: 'requested', reason }))
    await tx.setMeta!('scan-hint-epoch', crypto.randomUUID())
  })
}

/** Hosts that replay publication during startup must call this before replay, too. */
export async function fenceRestoredJournal(
  state: StateStore,
  head: number,
  fs?: FileSystem,
  liveJournalKey?: string,
  client?: EngineClient
): Promise<void> {
  let journal = await state.getJournal()
  if (!journal?.ops.some((op) => op.op === 'delete' || op.op === 'move')) return
  if (await supersededCreates(state, journal, fs, client)) {
    journal = (await state.getJournal())!
    // Pruning content intent confers no authority on the remaining deletes/moves.
    // In particular, retain authoredJournal's restored-source checks and active review.
    liveJournalKey = undefined
  }
  let reconciliation = await readReconciliation(state)
  if (
    (journal.idempotencyKey === liveJournalKey ||
      (fs !== undefined && (await authoredJournal(state, journal, fs)))) &&
    (!reconciliation || reconciliation.phase === 'complete')
  )
    return
  if (
    head > (await state.getCursor()) &&
    (!reconciliation ||
      reconciliation.phase === 'complete' ||
      (await state.getMeta?.('delete-decision')))
  ) {
    await requestReconciliation(
      state,
      'server advanced with an unresolved destructive journal; possible restored profile'
    )
    reconciliation = await readReconciliation(state)
  }
  if (!reconciliation || reconciliation.phase === 'complete') return
  if (!state.setMeta) throw new Error('cannot preserve a restored publication journal')
  const payloads: { path: string; sha: string; size: number }[] = []
  let editedCreate = false
  for (const op of journal.ops) {
    if (op.op !== 'create' && op.op !== 'modify') continue
    const path = op.op === 'create' ? op.path : (await state.byFileId(op.file_id))?.path
    let recoverable = false,
      observedDifferent = false,
      payloadPath = path,
      payload = { sha: op.sha, size: op.size }
    if (fs && path) {
      try {
        const proof = await freshFingerprintFile(fs, path, sha256)
        recoverable = proof.sha === op.sha && proof.size === op.size
        observedDifferent = !recoverable
      } catch {
        // The ledger and exact journal stay intact for operator recovery.
      }
    }
    if (observedDifferent && fs && op.op === 'create') {
      const proof = await recoverableEditedCreate(state, journal, op, fs, client)
      recoverable = proof !== false
      if (proof) {
        editedCreate = true
        payloadPath = proof.path ?? undefined
        payload = proof.current ?? payload
      }
    }
    if (!recoverable)
      throw new Error(
        'restored mixed publication has unsent bytes missing or changed on disk; journal preserved, manual recovery required'
      )
    if (payloadPath) payloads.push({ path: payloadPath, ...payload })
  }
  let alreadyDeleted = 0
  const generation = (await state.getMeta?.('server-restore-generation')) ?? 'legacy'
  const tallyKey = `reconciliation-tallied:${generation}:${journal.idempotencyKey}`
  if (client && (await state.getMeta?.(tallyKey)) !== 'yes')
    for (const op of journal.ops) {
      if (op.op !== 'delete') continue
      const history = await client.versions(op.file_id, { limit: 2 }).catch((error) => {
        if (error instanceof AbeleError && error.code === 'not_found') return []
        throw error
      })
      // Read evidence only: never replay ambiguous destructive intent to discover a receipt.
      if (history[0]?.op === 'delete' && history[1]?.version_id === op.base_version_id)
        alreadyDeleted++
    }
  // New server probes must not invalidate an earlier local-copy proof. Recheck
  // all local payloads after ALL probes, including the destructive history reads.
  if (editedCreate && fs)
    for (const payload of payloads) {
      const proof = await freshFingerprintFile(fs, payload.path, sha256)
      if (proof.sha !== payload.sha || proof.size !== payload.size)
        throw new Error(
          'restored mixed publication has unsent bytes missing or changed on disk; journal preserved, manual recovery required'
        )
    }
  await transact(state, async (tx) => {
    await tx.setMeta!(`reconciliation-journal:${journal.idempotencyKey}`, JSON.stringify(journal))
    await tx.setJournal(null)
    if (alreadyDeleted && (await tx.getMeta?.(tallyKey)) !== 'yes') {
      await new DeleteHolds(tx).tally(Date.now(), alreadyDeleted, DEFAULT_DELETE_WINDOW_MS)
      await tx.setMeta!(tallyKey, 'yes')
    }
  })
}

/** Binary conflict rules retain the older variant only in history. During recovery retain
 * a visible, deterministic copy as well, before publishing anything that can replace it. */
export async function preserveRestoredEdits(
  client: EngineClient,
  fs: FileSystem,
  state: StateStore,
  found: ScanResult,
  filter?: ScanFilter,
  retiredAuthority = false,
  deferred?: (path: string) => boolean
): Promise<void> {
  const staged = await stagedPaths(state)
  for (const op of found.ops) {
    if (op.op !== 'modify') continue
    const entry = await state.byFileId(op.file_id)
    if (!entry) continue
    if (staged.has(entry.wirePath) || deferred?.(entry.wirePath)) continue
    // Notes already merge or receive the server's stable conflict copy; retain that rule.
    if (entry.wirePath.toLowerCase().endsWith('.md')) continue
    const head = (
      await client.versions(entry.fileId, { limit: 1 }).catch((error) => {
        // A file created after the server backup has no remote variant to preserve.
        if (error instanceof AbeleError && error.code === 'not_found') return []
        throw error
      })
    )[0]
    if (
      !head ||
      head.sha === null ||
      (!retiredAuthority && head.version_id === entry.versionId) ||
      head.sha === op.sha
    )
      continue
    const copyRemote = op.mtime > head.mtime
    const copy = copyRemote ? { sha: head.sha, size: head.size, mtime: head.mtime } : op
    const slash = entry.path.lastIndexOf('/')
    const folder = entry.path.slice(0, slash + 1)
    const file = entry.path.slice(slash + 1)
    const dot = file.lastIndexOf('.')
    const stem = dot > 0 ? file.slice(0, dot) : file
    const ext = dot > 0 ? file.slice(dot) : ''
    for (let n = 0; ; n++) {
      const wire = fitGeneratedName(
        folder.normalize('NFC'),
        stem.normalize('NFC'),
        ext.normalize('NFC'),
        ` (Conflicted copy ${copyRemote ? 'remote' : 'restored'} ${copy.sha.slice(0, 16)}${n ? ` ${n}` : ''})`
      )
      // Fit the wire spelling, then retain the actual disk parent. A full parent
      // may force the fitter's root fallback; do not reattach that parent then.
      const slash = wire.lastIndexOf('/')
      const path = slash < 0 ? wire : folder + wire.slice(slash + 1)
      const wirePath = path.normalize('NFC')
      if ((client.includes && !client.includes(wirePath)) || filter?.excluded(wirePath, copy.size))
        throw new Error(
          'restored conflict copy falls outside the sync selection; original bytes preserved'
        )
      if (await fs.stat(path)) {
        if ((await freshFingerprintFile(fs, path, sha256)).sha === copy.sha) break
        continue
      }
      if (fs.beginAtomicWrite && (copyRemote ? client.openVersion : fs.openRead)) {
        const source = copyRemote
          ? await client.openVersion!(entry.fileId, head.version_id, copy)
          : await fs.openRead!(entry.path)
        const stage = await fs.beginAtomicWrite(path, copy.mtime, null).catch(async (error) => {
          await source.close()
          throw error
        })
        try {
          await downloadToStage(source, stage, copy, new TransferBudget())
        } catch (error) {
          await stage.discard()
          throw error
        }
      } else {
        if (copy.size > MAX_TEXT_BYTES)
          throw new Error('restored conflict needs streaming copy support')
        const bytes = copyRemote
          ? await client.versionBytes(entry.fileId, head.version_id)
          : await fs.read(entry.path)
        if (bytes.length !== copy.size || (await sha256(bytes)) !== copy.sha)
          throw new Error('restored edit changed during recovery')
        if (!fs.conditionalFile)
          throw new Error('restored conflict needs conditional publication support')
        if (
          !(await fs.conditionalFile({
            path,
            expected: null,
            effect: { kind: 'write', bytes, mtime: copy.mtime },
          }))
        )
          continue
      }
      break
    }
  }
}

/** Compare every divergent binary held by the generation manifest, including unchanged
 * old-profile bytes. Retired ledger equality does not make those bytes equal to this server. */
export async function preserveGenerationConflicts(
  client: EngineClient,
  fs: FileSystem,
  state: StateStore,
  found: ScanResult,
  held: readonly ChangeItem[],
  filter: ScanFilter
): Promise<void> {
  const entries: StateEntry[] = []
  const ops: ScanResult['ops'] = []
  for (const change of held) {
    const sha = found.hashes.get(change.path)
    const info = found.infos.get(change.path)
    if (
      !sha ||
      !info ||
      change.sha === null ||
      change.size === null ||
      change.mtime === null ||
      sha === change.sha
    )
      continue
    entries.push({
      path: found.diskPaths.get(change.path) ?? change.path,
      wirePath: change.path,
      fileId: change.file_id,
      versionId: change.version_id,
      sha: change.sha,
      size: change.size,
      mtime: change.mtime,
    })
    ops.push({
      op: 'modify',
      file_id: change.file_id,
      base_version_id: change.version_id,
      sha,
      size: info.size,
      mtime: info.mtime,
    })
  }
  await preserveRestoredEdits(
    client,
    fs,
    await comparisonState(state, entries),
    { ...found, ops },
    filter,
    true
  )
}

/** Retired entries may explain disk bytes but never regain publication authority. */
async function comparisonState(
  state: StateStore,
  retired: readonly StateEntry[],
  opts: ScanScheduling = {}
): Promise<StateStore> {
  const work = new ScanWork(opts)
  const entries = new Map<string, StateEntry>()
  for (const entry of retired) {
    const checkpoint = work.step()
    if (checkpoint) await checkpoint
    entries.set(entry.wirePath, entry)
  }
  for await (const entry of state.all()) {
    const checkpoint = work.step()
    if (checkpoint) await checkpoint
    entries.set(entry.wirePath, entry)
  }
  const byPath = new Map<string, StateEntry>(),
    byId = new Map<string, StateEntry>()
  for (const entry of entries.values()) {
    const checkpoint = work.step()
    if (checkpoint) await checkpoint
    byPath.set(entry.path, entry)
    byId.set(entry.fileId, entry)
  }
  // Retired entries are comparison evidence only. Writes always use the current ledger.
  return {
    async *all() {
      for (const entry of entries.values()) yield { ...entry }
    },
    async get(path) {
      return byPath.get(path) ?? null
    },
    async byFileId(id) {
      return byId.get(id) ?? null
    },
    put: (entry) => state.put(entry),
    delete: (path) => state.delete(path),
    getCursor: () => state.getCursor(),
    setCursor: (cursor) => state.setCursor(cursor),
    getJournal: () => state.getJournal(),
    setJournal: (journal) => state.setJournal(journal),
    transactionScoped: state.transactionScoped,
    transaction: (work) => transact(state, work),
    getMeta: (key) => state.getMeta?.(key) ?? null,
    setMeta: (key, value) => state.setMeta?.(key, value),
  }
}

export async function reconciliationScan(
  fs: FileSystem,
  state: StateStore,
  filter: ScanFilter,
  head: number,
  liveJournalKey?: string,
  retiredEntries?: readonly StateEntry[],
  startup = true,
  client?: EngineClient,
  signal?: AbortSignal,
  observedCursor?: number,
  retries?: FileRetries,
  yieldTask?: () => Promise<void>
): Promise<{ found: ScanResult; reconciliation: ReconciliationState | null; basis: StateStore }> {
  const scheduling = { signal, yieldTask }
  const work = new ScanWork(scheduling)
  checkCancellation(signal)
  const comparisonCursor = observedCursor ?? (await state.getCursor())
  const basis = retiredEntries ? await comparisonState(state, retiredEntries, scheduling) : state
  let reconciliation = await readReconciliation(state)
  const missingBefore = new Set<string>(
    JSON.parse((await state.getMeta?.('content-missing')) ?? '[]')
  )
  const missing: string[] = []
  const absent: string[] = []
  const staged = await stagedPaths(state, work)
  const entries = new Map<string, StateEntry>()
  const files = new Map<string, FileInfo>()
  const disk = new Map<string, FileInfo>()
  for await (const info of fs.list()) {
    const checkpoint = work.step()
    if (checkpoint) await checkpoint
    disk.set(info.path, info)
  }
  const older: Array<{ entry: StateEntry; info: FileInfo }> = []
  let reason: string | null = null
  for await (const entry of basis.all()) {
    const checkpoint = work.step()
    if (checkpoint) await checkpoint
    checkCancellation(signal)
    if (isEngineOwn(entry.wirePath)) continue
    const entryExcluded = filter.excluded(entry.wirePath, entry.size)
    if (entryExcluded) continue
    entries.set(entry.wirePath, entry)
    const info = disk.get(entry.path)
    if (info && info.size !== entry.size && filter.excluded(entry.wirePath, info.size)) continue
    if (!info) {
      absent.push(entry.wirePath)
      if (!staged.has(entry.wirePath)) missing.push(entry.wirePath)
    } else {
      files.set(entry.wirePath, info)
      if (!staged.has(entry.wirePath)) {
        if (info.mtime < entry.mtime) older.push({ entry, info })
        if (missingBefore.has(entry.wirePath))
          reason = 'previously missing tracked files reappeared'
      }
    }
  }
  const changedOlder: typeof older = []
  if (older.length > 1) {
    for (const { entry, info } of older) {
      const checkpoint = work.step()
      if (checkpoint) await checkpoint
      checkCancellation(signal)
      if (retries && !retries.ready(entry.wirePath, 'scan')) continue
      try {
        if ((await freshFingerprintFile(fs, info.path, sha256, signal)).sha !== entry.sha)
          changedOlder.push({ entry, info })
      } catch (error) {
        checkCancellation(signal)
        if (!retries || !isFileFailure(error)) throw error
        await retries.failed(entry.wirePath, 'scan', error)
        continue
      }
      if (changedOlder.length > 1) {
        reason = 'multiple tracked files have changed content with older timestamps'
        break
      }
    }
  }
  // One backdated edit alone is normal (including an ordinary binary race).
  // But if a causally newer remote version has an even older wall clock, normal
  // binary resolution would hide it in history. Preserve both before publication;
  // version identity, rather than that wall clock, establishes the divergence.
  if (
    client &&
    !reason &&
    !retiredEntries &&
    (older.length === 1 || changedOlder.length === 1) &&
    head > comparisonCursor
  ) {
    const { entry, info } = (changedOlder[0] ?? older[0])!
    if (
      !entry.wirePath.toLowerCase().endsWith('.md') &&
      (!retries || retries.ready(entry.wirePath, 'scan'))
    ) {
      const latest = (
        await client.versions(entry.fileId, { limit: 1 }).catch((error) => {
          if (error instanceof AbeleError && error.code === 'not_found') return []
          throw error
        })
      )[0]
      if (
        latest &&
        latest.version_id !== entry.versionId &&
        latest.sha !== null &&
        info.mtime > latest.mtime
      ) {
        try {
          const { sha } = await freshFingerprintFile(fs, info.path, sha256, signal)
          if (sha !== entry.sha && sha !== latest.sha)
            reason =
              'backdated local binary diverges from a newer remote version with an older clock'
        } catch (error) {
          checkCancellation(signal)
          if (!retries || !isFileFailure(error)) throw error
          await retries.failed(entry.wirePath, 'scan', error)
        }
      }
    }
  }
  if (retiredEntries && older.length > 0)
    reason = 'tracked files have older timestamps than the ledger'
  checkCancellation(signal)
  await state.setMeta?.('content-missing', JSON.stringify(missing))
  const journal = await state.getJournal()
  const destructive = journal?.ops.some((op) => op.op === 'delete' || op.op === 'move') ?? false
  const liveJournal =
    journal !== null &&
    (journal.idempotencyKey === liveJournalKey || (await authoredJournal(state, journal, fs)))
  let unexplained = missing
  if (missing.length > 0 && startup && head > comparisonCursor) {
    const withFolder = await wentWithFolder(state, comparisonCursor)
    unexplained = await work.collect(missing, (path) => !withFolder(path))
  }
  let unexplainedAbsence = unexplained.length > 0
  if (
    client &&
    unexplained.length > 0 &&
    unexplained.length <= 16 &&
    startup &&
    head > comparisonCursor
  ) {
    unexplainedAbsence = false
    for (const path of unexplained) {
      const entry = entries.get(path)!
      const latest = (
        await client.versions(entry.fileId, { limit: 1 }).catch((error) => {
          if (error instanceof AbeleError && error.code === 'not_found') return []
          throw error
        })
      )[0]
      if (!latest || latest.version_id === entry.versionId) {
        unexplainedAbsence = true
        break
      }
    }
  }
  const localDirectorySeqs = client?.locallyPublishedDirectorySeqs?.()
  const onlyLocalDirectoryAdvances =
    localDirectorySeqs !== undefined &&
    head > comparisonCursor &&
    head - comparisonCursor <= localDirectorySeqs.size &&
    Array.from(
      { length: head - comparisonCursor },
      (_, index) => comparisonCursor + index + 1
    ).every((seq) => localDirectorySeqs.has(seq))
  if (
    !retiredEntries &&
    !liveJournal &&
    head > comparisonCursor &&
    !onlyLocalDirectoryAdvances &&
    ((startup && unexplainedAbsence) || destructive)
  )
    reason = 'server advanced while local destructive intent remained; possible restored profile'
  if (
    reason &&
    (!reconciliation ||
      reconciliation.phase === 'complete' ||
      (head > comparisonCursor && (await state.getMeta?.('delete-decision'))))
  ) {
    await requestReconciliation(state, reason)
    reconciliation = await readReconciliation(state)
  }
  let active = reconciliation !== null && reconciliation.phase !== 'complete'
  const directoryDocument = await state.getMeta?.('v2-directories')
  const pendingDirectory = directoryDocument
    ? (JSON.parse(directoryDocument) as { pending?: { key?: string; op?: { op?: string } } })
        .pending
    : undefined
  if (
    pendingDirectory &&
    ['delete_directory', 'move_directory'].includes(pendingDirectory.op?.op ?? '') &&
    (active || head > comparisonCursor) &&
    !(await authoredDirectory(state, pendingDirectory.key, comparisonCursor))
  ) {
    if (!active)
      await requestReconciliation(state, 'possible restored destructive directory journal')
    throw new Error(
      'restored directory publication requires manual review; directory journal preserved'
    )
  }
  await fenceRestoredJournal(state, head, fs, liveJournalKey, client)
  reconciliation = await readReconciliation(state)
  // Onto what was just read again, which knows nothing of this scan's evidence.
  if (retiredEntries && reason && reconciliation?.phase === 'requested')
    reconciliation.reason += `; local restore evidence: ${reason}`
  active = reconciliation !== null && reconciliation.phase !== 'complete'
  let found: ScanResult
  if (reconciliation?.phase === 'requested') {
    found = await scan(fs, basis, filter, {
      retries,
      yieldTask,
      revalidate: 'all',
      pairMoves: false,
      signal,
      persistHints: true,
    })
  } else {
    const proofRequired = active || (await state.getJournal()) !== null
    // The ordinary preflight already stats tracked entries. Reuse it for rolling
    // hashes and pull protection; fresh files and rename pairing belong to the final scan.
    found = {
      ops: [],
      hashes: new Map(),
      diskPaths: new Map(),
      infos: new Map(),
      verified: new Set(),
      dirty: await work.set(absent),
      skipped: [],
      collisions: [],
    }
    const sweepCandidates = fs.trustedIndexIdentities ? new Map<string, FileInfo>() : files
    if (fs.trustedIndexIdentities)
      for (const [path, info] of files) {
        const checkpoint = work.step()
        if (checkpoint) await checkpoint
        const entry = entries.get(path)!
        if (
          info.ctime === undefined ||
          entry.ctime === undefined ||
          info.ctime !== entry.ctime ||
          info.size !== entry.size ||
          info.mtime !== entry.mtime
        )
          sweepCandidates.set(path, info)
      }
    const selected = await revalidationPaths(sweepCandidates, state, {
      // Any retained journal replay proves its relevant paths separately. This
      // scheduling decision grants no journal authentication or replay authority.
      // Ordinary sweeping resumes once the journal is gone.
      revalidate: journal !== null || (await state.getJournal()) !== null ? 0 : 16,
      ...scheduling,
    })
    const epoch = await scanHintEpoch(state)
    for (const [path, info] of files) {
      const checkpoint = work.step()
      if (checkpoint) await checkpoint
      checkCancellation(signal)
      if (retries && !retries.ready(path, 'scan')) {
        found.dirty.add(path)
        found.skipped.push({ path: info.path, reason: 'waiting for file retry' })
        continue
      }
      const entry = entries.get(path)!
      const changed = info.size !== entry.size || info.mtime !== entry.mtime
      if (changed) found.dirty.add(path)
      if (!selected.has(path) && !changed) continue
      try {
        // Selected paths are the bounded same-stat sweep: neither a persisted
        // hint nor the host's indexed hash can prove their current content.
        const fresh = proofRequired || selected.has(path)
        const cached = fresh ? null : await readScanHint(state, info, epoch)
        const fingerprint =
          cached !== null
            ? { sha: cached, size: info.size }
            : proofRequired
              ? await freshFingerprintFile(fs, info.path, sha256, signal)
              : selected.has(path)
                ? await sweepFingerprintFile(fs, info.path, info.size, sha256, signal)
                : await fingerprintFile(fs, info.path, sha256, signal)
        if (fingerprint.size !== info.size)
          throw new Error('file changed during content revalidation')
        if (cached === null) {
          const after = await fs.stat(info.path)
          // Drain the verified hint for an already-issued read. Cancellation
          // stops the next path; it must not force this same content read on restart.
          if (after?.size === info.size && after.mtime === info.mtime && after.ctime === info.ctime)
            await writeScanHint(state, info, epoch, fingerprint.sha)
        }
        found.hashes.set(path, fingerprint.sha)
        found.diskPaths.set(path, info.path)
        found.infos.set(path, info)
        found.verified?.add(path)
        if (fingerprint.sha !== entry.sha) {
          found.dirty.add(path)
          found.ops.push({
            op: 'modify',
            file_id: entry.fileId,
            base_version_id: entry.versionId,
            sha: fingerprint.sha,
            size: info.size,
            mtime: info.mtime,
          })
        }
      } catch (error) {
        checkCancellation(signal)
        if (isFileFailure(error)) await retries?.failed(path, 'scan', error)
        found.skipped.push({
          path: info.path,
          reason: error instanceof Error ? error.message : String(error),
        })
      }
    }
  }
  // Two kinds of name are passed over by every scan until somebody changes them, and neither
  // leaves content unchecked: one the wire refuses, and a second spelling of a name already
  // taken, which is reported as a collision. Whatever they were renamed from is held.
  const twins = active
    ? await work.set(await work.map(found.collisions, (one) => one.path))
    : new Set<string>()
  const unread = active
    ? await work.collect(
        found.skipped,
        (one) => refusedName(one.path) === null && !twins.has(one.path)
      )
    : []
  if (unread.length > 0)
    throw new Error(
      `content reconciliation incomplete: ${unread.length} paths could not be inspected`
    )
  return { found, reconciliation, basis }
}
