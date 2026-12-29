import { sourceRecreation } from './sourceRecreation.js'
import type { FileSystem } from './fs.js'
import { caseKey } from '@abele/sync-protocol'
import type { StateEntry, StateStore } from './state.js'
import { transact } from './stateTransaction.js'
import { ScanWork, scanScheduling } from './scanWork.js'
import { pathOccupant } from './pathOccupant.js'
import { generationOf } from './pullHistory.js'
import { PendingPullWrites } from './pullWrite.js'
import { readStaged } from './defer.js'

/** Names an uncertain commit can still publish when its result is replayed. */
export async function journalRecoveryRestrictions(state: StateStore) {
  const journal = await state.getJournal()
  const ids = new Set<string>()
  const paths = new Set<string>()
  if (journal && journal.commitAttempted !== false) {
    const work = new ScanWork(scanScheduling(state))
    for (const op of journal.ops) {
      await work.step()
      if (op.op === 'create') {
        paths.add(caseKey(op.path))
        continue
      }
      ids.add(op.file_id)
      const base = await state.byFileId(op.file_id)
      if (base) paths.add(caseKey(base.path))
      if (op.op === 'move') paths.add(caseKey(op.to_path))
    }
    for (const { source } of journal.conflictSources ?? []) {
      await work.step()
      paths.add(caseKey(source.path))
    }
  }
  return (fileId: string | undefined, names: Iterable<string>): boolean => {
    if (fileId !== undefined && ids.has(fileId)) return true
    for (const name of names) if (paths.has(caseKey(name))) return true
    return false
  }
}

export interface ReconciliationRecord {
  schema: 1 | 2
  connection: string
  generation: string | null
  revision: string
  fileId: string
  paths: readonly string[]
  baselineIdentity?: string
  interruptedMove?: true
  uninstalledCreate?: true
  movedObject?: { target: string; identity: string }
  preservedCopies?: readonly string[]
  baseline: StateEntry | null
  incoming: { versionId: string; sha: string; size: number } | null
  artifacts: readonly { kind: 'stage' | 'receipt' | 'capture'; id: string }[]
}

const prefix = 'reconciliation:v1:'
const recordKey = (id: string) => prefix + 'file:' + encodeURIComponent(id)
const pathKey = (path: string) => prefix + 'path:' + encodeURIComponent(caseKey(path))

export async function reconciliationById(
  state: StateStore,
  id: string
): Promise<ReconciliationRecord | null> {
  const raw = await state.getMeta?.(recordKey(id))
  return decodeRecord(raw, id)
}

function decodeRecord(raw: string | null | undefined, id: string): ReconciliationRecord | null {
  if (raw == null) return null
  const record = JSON.parse(raw) as ReconciliationRecord
  if (
    (record.schema !== 1 && record.schema !== 2) ||
    record.fileId !== id ||
    !Array.isArray(record.paths) ||
    (record.schema === 2 && !validPassiveRecord(record))
  )
    throw new Error('reconciliation state unreadable')
  return record
}

function validPassiveRecord(record: ReconciliationRecord): boolean {
  return (
    typeof record.connection === 'string' &&
    (record.generation === null || typeof record.generation === 'string') &&
    typeof record.revision === 'string' &&
    record.paths.length > 0 &&
    record.paths.every((path) => typeof path === 'string' && path.length > 0) &&
    record.baseline === null &&
    record.incoming === null &&
    record.baselineIdentity === undefined &&
    record.interruptedMove === undefined &&
    record.uninstalledCreate === undefined &&
    record.movedObject === undefined &&
    record.preservedCopies === undefined &&
    Array.isArray(record.artifacts) &&
    record.artifacts.every(
      (artifact) =>
        artifact != null &&
        (artifact.kind === 'stage' || artifact.kind === 'receipt') &&
        typeof artifact.id === 'string' &&
        artifact.id.length > 0
    )
  )
}

export async function foreignReconciliationOccupant(
  fs: FileSystem,
  tx: StateStore,
  id: string,
  path: string
): Promise<boolean> {
  const occupant = await pathOccupant(fs, tx, path, id)
  return occupant !== null && occupant.fileId !== id
}

/** A foreign ledger row can justify leaving aliases alone. */
export async function passiveHandoff(
  fs: FileSystem,
  tx: StateStore,
  record: ReconciliationRecord,
  target: string | null,
  version: string | null,
  generation: string | null
): Promise<ReconciliationRecord | 'held' | null> {
  if (record.schema === 1 && !record.interruptedMove) return null
  const id = record.fileId
  const entry = await tx.byFileId(id)
  if (record.schema === 1 && entry && (entry.versionId !== version || entry.wirePath !== target))
    return null
  if (target !== null && (await foreignReconciliationOccupant(fs, tx, id, target))) return 'held'
  if (
    entry &&
    entry.path !== target &&
    (await foreignReconciliationOccupant(fs, tx, id, entry.path))
  )
    return 'held'
  if (record.schema === 1) {
    let foreign = false
    for (const path of record.paths) {
      if (record.preservedCopies?.includes(path)) continue
      if (await foreignReconciliationOccupant(fs, tx, id, path)) {
        foreign = true
        break
      }
    }
    if (!foreign) return null
  }
  if (
    record.generation !== generation ||
    (await generationOf(tx)) !== generation ||
    (await currentHeadOwners(tx)).get(id) !== record.revision ||
    (await tx.getMeta?.(`removal-source:${id}`)) != null ||
    record.artifacts.some(({ kind }) => kind === 'capture')
  )
    return 'held'
  const paths = target === null ? record.paths : [...record.paths, target]
  if ((await journalRecoveryRestrictions(tx))(id, paths)) return 'held'
  for (const path of paths)
    if ((await reconciliationByPath(tx, path)).some((other) => other.fileId !== id)) return 'held'
  return scanOnlyRecord(record, generation)
}

function scanOnlyRecord(
  record: ReconciliationRecord,
  generation: string | null
): ReconciliationRecord {
  return {
    schema: 2,
    connection: record.connection,
    generation,
    revision: record.revision,
    fileId: record.fileId,
    paths: record.paths,
    artifacts: record.artifacts,
    baseline: null,
    incoming: null,
  }
}

async function indexedIds(state: StateStore, path: string): Promise<string[]> {
  const raw = await state.getMeta?.(pathKey(path))
  return decodeIndex(raw)
}

function decodeIndex(raw: string | null | undefined): string[] {
  if (raw == null) return []
  const ids: unknown = JSON.parse(raw)
  if (!Array.isArray(ids) || !ids.every((id) => typeof id === 'string'))
    throw new Error('reconciliation index unreadable')
  return ids
}

export async function reconciliationByPath(
  state: StateStore,
  path: string
): Promise<ReconciliationRecord[]> {
  const rows = await Promise.all(
    (await indexedIds(state, path)).map(async (id) => {
      const row = await reconciliationById(state, id)
      if (!row?.paths.some((name) => pathKey(name) === pathKey(path)))
        throw new Error('reconciliation index unreadable')
      return row
    })
  )
  return rows
}

/** Use the transaction that registers or settles the protected operation. */
export async function writeReconciliation(
  tx: StateStore,
  id: string,
  record: ReconciliationRecord | null
): Promise<void> {
  if (!tx.getMeta || !tx.setMeta) throw new Error('reconciliation storage unavailable')
  if (
    record &&
    (record.fileId !== id ||
      !record.paths.length ||
      (record.schema === 2 && !validPassiveRecord(record)))
  )
    throw new Error('invalid reconciliation record')
  const previous = await reconciliationById(tx, id)
  const next = new Set((record?.paths ?? []).map(pathKey))
  const paths = new Map(
    [...(previous?.paths ?? []), ...(record?.paths ?? [])].map((path) => [pathKey(path), path])
  )
  for (const [key, path] of paths) {
    const ids = new Set(await indexedIds(tx, path))
    const had = ids.has(id)
    if (had === next.has(key)) continue
    if (next.has(key)) ids.add(id)
    else ids.delete(id)
    await tx.setMeta(key, ids.size ? JSON.stringify([...ids]) : null)
  }
  await tx.setMeta(recordKey(id), record ? JSON.stringify(record) : null)
}

interface Observation {
  sha: string
  size: number
  /** Logical ownership established by the host. A stable filesystem ID is optional. */
  fileId?: string
}

export interface ReconciliationEvidence {
  effect?: 'private' | 'public' | 'cleanup'
  record?: ReconciliationRecord
  /** Callers verify the publication's revision and ordering before supplying it. */
  settlement?: {
    kind: 'local' | 'peer'
    fileId: string
    generation: string | null
  }
  source?: Observation
  target?: Observation
  captured?: boolean
  departed?: boolean
  deferred?: boolean
  blocked?:
    | 'state unreadable'
    | 'file changing'
    | 'peer unavailable'
    | 'path occupied'
    | 'preservation failed'
    | 'head unavailable'
}

function contentOf(observation: Observation, record?: ReconciliationRecord) {
  if (!record || observation.fileId !== record.fileId) return 'local'
  const matches = (content: { sha: string; size: number } | null) =>
    content?.sha === observation.sha && content.size === observation.size
  if (matches(record.baseline)) return 'original'
  if (matches(record.incoming)) return 'received'
  return 'local'
}

/** Classify observations without granting authority to replay a saved version. */
export function classifyReconciliation(evidence: ReconciliationEvidence) {
  const { effect, record, settlement, source, target, captured, departed, deferred, blocked } =
    evidence
  if (!effect && !blocked) return { state: 'ordinary' } as const
  if (effect === 'cleanup') return { state: 'cleanup only' } as const
  if (departed) return { state: 'departed or excluded' } as const
  if (
    settlement &&
    record &&
    settlement.fileId === record.fileId &&
    settlement.generation === record.generation
  )
    return settlement.kind === 'peer'
      ? ({ state: 'peer settled' } as const)
      : ({ state: 'already settled' } as const)
  if (deferred) return { state: 'deferred by user' } as const
  if (blocked) return { state: 'blocked', reason: blocked } as const
  if (captured) return { state: 'captured victim' } as const
  if (effect === 'private') return { state: 'private only' } as const
  if (source && target)
    return {
      state: 'both names occupied',
      source: contentOf(source, record),
      target: contentOf(target, record),
    } as const
  if (source && contentOf(source, record) === 'original')
    return { state: 'original present' } as const
  const present = source ?? target
  if (!present) return { state: 'absent by sync' } as const
  if (contentOf(present, record) === 'local') return { state: 'local content present' } as const
  return { state: 'received bytes present' } as const
}

export type ReconciliationKey = { fileId: string } | { path: string }
export type ReconciliationLookup =
  | { status: 'none' | 'unavailable' }
  | { status: 'unresolved'; records: readonly ReconciliationRecord[] }

/** Unknown or unavailable ledgers require the ordinary per-key checks. */
export async function hasUnresolvedReconciliation(
  ledgers: readonly (StateStore | null)[]
): Promise<boolean> {
  for (const ledger of ledgers) {
    try {
      if (!ledger?.metadataKeys || (await ledger.metadataKeys(prefix)).length) return true
    } catch {
      return true
    }
  }
  return false
}

/** Read durable committed ledgers, including stopped connections. An unavailable
 * ledger cannot be treated as an empty one. The host supplies overlapping ledgers
 * in the caller's physical path space, under its shared effect turn for mutations.
 * This lookup neither starts an engine nor reads the filesystem.
 */
export async function lookupReconciliation(
  ledgers: readonly (StateStore | null)[],
  key: ReconciliationKey
): Promise<ReconciliationLookup> {
  const records: ReconciliationRecord[] = []
  for (const ledger of ledgers) {
    if (!ledger?.getMeta) return { status: 'unavailable' }
    try {
      if ('path' in key) records.push(...(await reconciliationByPath(ledger, key.path)))
      else {
        const record = await reconciliationById(ledger, key.fileId)
        if (record) records.push(record)
      }
    } catch {
      return { status: 'unavailable' }
    }
  }
  return records.length ? { status: 'unresolved', records } : { status: 'none' }
}

/**
 * Read the requested indexes and then their records in two bounded cohorts.
 * Call under the shared effect turn when using the result to authorize a write.
 */
export async function lookupReconciliationPage(
  ledgers: readonly (StateStore | null)[],
  keys: readonly ReconciliationKey[]
): Promise<ReconciliationLookup[]> {
  if (keys.length === 0) return []
  if (ledgers.some((ledger) => !ledger?.getMetaMany))
    return Promise.all(keys.map((key) => lookupReconciliation(ledgers, key)))

  const matches: ReconciliationRecord[][] = keys.map(() => [])
  try {
    for (const ledger of ledgers) {
      const read = async (names: readonly string[]) => {
        const unique = [...new Set(names)]
        if (unique.length === 0) return new Map<string, string | null>()
        const batch = await ledger!.getMetaMany!(unique)
        if (unique.some((name) => !batch.has(name)))
          throw new Error('incomplete reconciliation metadata page')
        return batch
      }
      const paths = await read(keys.flatMap((key) => ('path' in key ? [pathKey(key.path)] : [])))
      const ids = keys.map((key) =>
        'path' in key ? decodeIndex(paths.get(pathKey(key.path))) : [key.fileId]
      )
      const records = await read(ids.flat().map(recordKey))
      for (const [index, key] of keys.entries()) {
        for (const id of ids[index]!) {
          const record = decodeRecord(records.get(recordKey(id)), id)
          if ('path' in key && !record?.paths.some((name) => pathKey(name) === pathKey(key.path)))
            throw new Error('reconciliation index unreadable')
          if (record) matches[index]!.push(record)
        }
      }
    }
  } catch {
    return keys.map(() => ({ status: 'unavailable' }))
  }
  return matches.map((records) =>
    records.length ? { status: 'unresolved', records } : { status: 'none' }
  )
}

/** A late cleanup must release only the exact attempt it acknowledged. */
export async function releaseReconciliation(
  tx: StateStore,
  id: string,
  revision: string
): Promise<void> {
  if ((await reconciliationById(tx, id))?.revision === revision)
    await writeReconciliation(tx, id, null)
}

/** Identities handed off from obsolete placement authority to a current manifest. */
export const CURRENT_HEAD_OWNERS = 'reconciliation-current-head'

export async function currentHeadOwners(state: StateStore): Promise<Map<string, string>> {
  return new Map(JSON.parse((await state.getMeta?.(CURRENT_HEAD_OWNERS)) ?? '[]'))
}

async function releaseOwnerlessRestriction(state: StateStore, record: ReconciliationRecord) {
  const { fileId, revision } = record
  const owned = async (tx: StateStore) =>
    (await tx.getMeta?.(`pull-write:${fileId}`)) != null ||
    (await currentHeadOwners(tx)).get(fileId) === revision
  if (!state.setMeta || record.artifacts.length || (await owned(state))) return false
  return transact(state, async (tx) => {
    const current = await reconciliationById(tx, fileId)
    if (current?.revision !== revision || current.artifacts.length || (await owned(tx)))
      return false
    await releaseReconciliation(tx, fileId, revision)
    return true
  })
}

/** Names reserved by unfinished local effects, read without inspecting file bodies. */
export async function recoveryScanPaths(
  state: StateStore,
  noPullIntents = false,
  heldSources?: { fs: FileSystem; paths: Set<string> },
  settleOwnerless = false
): Promise<Set<string>> {
  const paths = new Set<string>()
  const keys = await state.metadataKeys?.(prefix + 'file:')
  const owners = keys ? undefined : await currentHeadOwners(state)
  const ids =
    keys?.map((key) => decodeURIComponent(key.slice((prefix + 'file:').length))) ?? owners!.keys()
  const work = new ScanWork(scanScheduling(state))
  for (const id of ids) {
    await work.step()
    const record = await reconciliationById(state, id)
    if (!record || (owners && owners.get(id) !== record.revision)) continue
    if (settleOwnerless && (await releaseOwnerlessRestriction(state, record))) continue
    for (const path of record.paths) paths.add(caseKey(path))
    if (record.schema === 2) {
      const entry = await state.byFileId(id)
      if (entry) paths.add(caseKey(entry.wirePath))
    }
  }
  for (const key of noPullIntents ? [] : ((await state.metadataKeys?.('pull-write:')) ?? [])) {
    await work.step()
    const raw = await state.getMeta?.(key)
    const names = legacyMoveNames(raw)
    if (!names) continue
    const base = await state.byFileId(key.slice('pull-write:'.length))
    let independent: string | undefined
    if (heldSources && base && raw && !paths.has(caseKey(base.wirePath))) {
      const intent = names.length ? JSON.parse(raw) : null
      if (
        intent?.from === base.path &&
        typeof intent.target === 'string' &&
        typeof intent.stageId === 'string' &&
        intent.heldOrder !== undefined &&
        intent.sha === base.sha &&
        caseKey(intent.target) !== caseKey(base.path) &&
        (await sourceRecreation(state, base))?.target === intent.target &&
        (await heldSources.fs.stat(intent.target)) === null
      ) {
        independent = caseKey(base.wirePath)
        heldSources.paths.add(base.wirePath)
      }
    }
    if (base && independent === undefined) paths.add(caseKey(base.wirePath))
    for (const path of names) if (caseKey(path) !== independent) paths.add(caseKey(path))
  }
  return paths
}

function legacyMoveNames(raw: string | null | undefined): string[] | null {
  if (raw == null) return null
  try {
    const intent = JSON.parse(raw)
    if (intent?.from === null) return null
    return [intent?.from, intent?.target, intent?.wirePath].filter(
      (path): path is string => typeof path === 'string'
    )
  } catch {
    // The intent key still reserves its ledger baseline.
    return []
  }
}

/** A legacy store without enumeration can still protect a missing baseline by ID. */
export async function legacyPullDeleteHeld(state: StateStore, id: string): Promise<boolean> {
  return legacyMoveNames(await state.getMeta?.(`pull-write:${id}`)) !== null
}

export async function saveCurrentHeadOwners(tx: StateStore, owners: Map<string, string>) {
  await tx.setMeta?.(CURRENT_HEAD_OWNERS, owners.size ? JSON.stringify([...owners]) : null)
}

export async function transferGenerationRestrictions(
  tx: StateStore,
  ids: Iterable<string>,
  generation: string,
  fs?: Pick<FileSystem, 'privateArtifactMissing'>
) {
  const owners = await currentHeadOwners(tx)
  const hadOwners = owners.size > 0
  const previous = await generationOf(tx)
  const staged = new Set((await readStaged(tx)).map(({ file_id }) => file_id))
  const journalBlocks = await journalRecoveryRestrictions(tx)
  const pending = new PendingPullWrites(tx)
  const keys = await tx.metadataKeys?.(prefix + 'file:')
  if (keys)
    ids = [...keys.map((key) => decodeURIComponent(key.slice((prefix + 'file:').length))), ...ids]
  for (const id of new Set([...ids, ...owners.keys()])) {
    const record = await reconciliationById(tx, id)
    if (record?.generation === previous && owners.get(id) === record.revision) {
      if (
        (record.schema === 2 || record.interruptedMove) &&
        !staged.has(id) &&
        !journalBlocks(id, record.paths) &&
        (await tx.getMeta?.(`removal-source:${id}`)) == null &&
        (await tx.getMeta?.(`pull-evict:${id}`)) == null &&
        !record.artifacts.some(({ kind }) => kind === 'capture') &&
        (await pending.retireRestoreHandoff(record, fs))
      ) {
        // Let the restored manifest account for the surviving public names.
        await writeReconciliation(tx, id, null)
        owners.delete(id)
        continue
      }
      if (record.schema === 2) await writeReconciliation(tx, id, { ...record, generation })
    }
    if (record) owners.set(id, record.revision)
  }
  if (hadOwners || owners.size) await saveCurrentHeadOwners(tx, owners)
}

type RecoveryName =
  | { kind: 'unobserved' | 'unreadable' | 'absent' }
  | {
      kind: 'present'
      ownership: 'baseline' | 'installation' | 'equal head' | 'independent' | 'unverified'
    }

/** Classify a stable observed object before deciding which bytes may be moved. */
export function recoveryObjectOwnership(facts: {
  installed: boolean
  independent: boolean
  matchesHead: boolean
  matchesBaseline: boolean
}): Extract<RecoveryName, { kind: 'present' }>['ownership'] {
  if (facts.installed) return 'installation'
  if (facts.independent) return 'independent'
  if (facts.matchesHead) return 'equal head'
  return facts.matchesBaseline ? 'baseline' : 'independent'
}

export interface RecoveryFacts {
  evidence:
    'pending' | 'committed' | 'corrupt' | 'conflicting' | 'stale peer' | 'changed generation'
  scope: 'included' | 'deferred' | 'excluded' | 'refused' | 'host managed'
  head: 'unknown' | 'changing' | 'live' | 'absent' | 'sequenced removal'
  source: RecoveryName
  target: RecoveryName
  victim?: RecoveryName
  names?: 'alias' | 'separate' | 'unresolved'
  absenceExplained?: boolean
  exactAttempt?: boolean
  sourceAccountedFor?: boolean
}

/** Decide from observations already verified by the caller under the recovery turn. */
export function planRecovery(facts: RecoveryFacts) {
  const { evidence, scope, head, source, target, victim, names } = facts
  if (evidence !== 'pending' && evidence !== 'committed') return 'retry'
  if (scope !== 'included') return 'respect scope'
  if (head === 'unknown' || head === 'changing' || names === 'unresolved') return 'retry'

  const observed = victim ? [source, target, victim] : [source, target]
  if (
    observed.some(
      (name) =>
        name.kind === 'unobserved' ||
        name.kind === 'unreadable' ||
        (name.kind === 'present' && name.ownership === 'unverified')
    )
  )
    return 'retry'
  if (observed.some((name) => name.kind === 'present' && name.ownership === 'independent'))
    return 'preserve'
  if (names === 'separate' && source.kind === 'present' && target.kind === 'present')
    return 'preserve'

  if (evidence === 'committed') return 'cleanup'
  if (head === 'absent') return 'retire private work'
  if (head === 'sequenced removal')
    return observed.some((name) => name.kind === 'present' && name.ownership === 'baseline')
      ? 'retain and remove'
      : 'review'

  if (
    target.kind === 'present' &&
    target.ownership === 'installation' &&
    facts.exactAttempt &&
    facts.sourceAccountedFor
  )
    return 'adopt'
  if (source.kind === 'absent' && target.kind === 'absent')
    return facts.absenceExplained ? 'restore head' : 'review'
  return facts.exactAttempt ? 'resume' : 'prepare current head'
}
