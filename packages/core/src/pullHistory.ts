import type { ChangeItem } from '@abele/sync-protocol'
import type { StateEntry, StateStore } from './state.js'
import { GENERATION_KEY } from './restoreGeneration.js'
import { EngineError } from './errors.js'

export const pullHistoryKey = (id: string) => `pull-applied:${encodeURIComponent(id)}`
interface Applied {
  generation: string | null
  seq: number
  version: string
  absent: boolean
}

export const generationOf = async (state: StateStore): Promise<string | null> =>
  (await state.getMeta?.(GENERATION_KEY)) ?? null

/** Baseline evidence, not another cursor or work queue. A pinned cursor can replay
 * old pages after a later version landed. Opaque version ids alone cannot order them. */
export async function olderPull(
  state: StateStore,
  change: Pick<ChangeItem, 'file_id' | 'seq'> & Partial<Pick<ChangeItem, 'version_id'>>,
  entry: StateEntry | null,
  includeEqualLive = false
): Promise<boolean> {
  const raw = await state.getMeta?.(pullHistoryKey(change.file_id))
  if (raw == null) return false
  const applied = JSON.parse(raw) as Applied
  if (
    !applied ||
    !(applied.generation === null || typeof applied.generation === 'string') ||
    !Number.isSafeInteger(applied.seq) ||
    applied.seq < 0 ||
    typeof applied.version !== 'string' ||
    typeof applied.absent !== 'boolean'
  )
    throw new EngineError('io', 'invalid pull application evidence')
  // The generation is asked for last: most events are of what is on record already, and a first
  // upload gets every one of its own files back this way.
  return (
    (change.seq < applied.seq ||
      (includeEqualLive && !applied.absent && change.seq === applied.seq) ||
      (applied.absent && change.seq === applied.seq && change.version_id === applied.version)) &&
    (applied.absent ? entry === null : entry?.versionId === applied.version) &&
    applied.generation === (await generationOf(state))
  )
}

/**
 * A finished walk of the manifest took or held every file the server had at `head`. A file not
 * here after it, and named by an older event of the feed, was deleted since that event.
 */
const WALKED_KEY = 'pull-walked-head'
export async function walkedHead(state: StateStore): Promise<number | null> {
  const saved = JSON.parse((await state.getMeta?.(WALKED_KEY)) ?? 'null') as {
    generation: string | null
    head: number
  } | null
  if (saved === null || saved.generation !== ((await state.getMeta?.(GENERATION_KEY)) ?? null))
    return null
  if (!Number.isSafeInteger(saved.head) || saved.head < 0)
    throw new EngineError('io', 'invalid manifest walk evidence')
  return saved.head
}
export async function recordWalk(state: StateStore, head: number | null): Promise<void> {
  const generation = (await state.getMeta?.(GENERATION_KEY)) ?? null
  await state.setMeta?.(WALKED_KEY, head === null ? null : JSON.stringify({ generation, head }))
}

/** The ledger already names this version: no older event of the file may undo it. */
export async function recordKnown(
  state: StateStore,
  item: Pick<ChangeItem, 'file_id' | 'version_id' | 'seq'>,
  /** The server generation, from a caller that read it once for a whole batch. */
  generation?: string | null
): Promise<void> {
  if ((await state.byFileId(item.file_id))?.versionId !== item.version_id) return
  const raw = await state.getMeta?.(pullHistoryKey(item.file_id))
  if (raw != null) {
    const applied = JSON.parse(raw) as Applied
    if (
      applied.version === item.version_id &&
      applied.seq >= item.seq &&
      !applied.absent &&
      applied.generation === (generation === undefined ? await generationOf(state) : generation)
    )
      return
  }
  await recordPull(state, item, false, generation)
}

/** Publish only in the same transaction as its ledger outcome. */
export async function recordPull(
  state: StateStore,
  change: Pick<ChangeItem, 'file_id' | 'version_id' | 'seq'>,
  absent = false,
  /** As in `recordKnown`. */
  generation?: string | null
): Promise<void> {
  await state.setMeta?.(
    pullHistoryKey(change.file_id),
    JSON.stringify({
      generation: generation === undefined ? await generationOf(state) : generation,
      seq: change.seq,
      version: change.version_id,
      absent,
    } satisfies Applied)
  )
}
