import { caseKey } from '@abele/sync-protocol'
import type { FileSystem } from './fs.js'
import type { Journal, StateStore } from './state.js'
import { resolveLocalFile } from './localPaths.js'

/** Head advancement alone is normal after an authored request lost its answer. */
export async function authoredJournal(
  state: StateStore,
  journal: Journal,
  fs: FileSystem
): Promise<boolean> {
  const origin = journal.origin
  const age = Date.now() - Date.parse(journal.startedAt)
  if (
    !origin ||
    !Number.isFinite(age) ||
    age < 0 ||
    age >= 24 * 60 * 60 * 1000 ||
    origin.cursor !== (await state.getCursor()) ||
    origin.generation !== ((await state.getMeta?.('server-restore-generation')) ?? null)
  )
    return false
  for (const op of journal.ops) {
    if (op.op !== 'delete' && op.op !== 'move') continue
    const entry = await state.byFileId(op.file_id)
    if (!entry) continue // Already recorded part of this same immutable journal.
    const source = await fs.stat(entry.path)
    if (op.op === 'delete') {
      if (source !== null) return false
    } else {
      const target = await resolveLocalFile(fs, state, op.to_path)
      if (
        (await fs.stat(target)) === null ||
        (source !== null && caseKey(entry.wirePath) !== caseKey(op.to_path))
      )
        return false
    }
  }
  return true
}

const DIRECTORY_ORIGIN_KEY = 'v2-directory-origin'
interface DirectoryOrigin {
  key: string
  cursor: number
  generation: string | null
}

/** File beside a folder operation, before it is sent, which ledger sends it. */
export async function markDirectoryOrigin(state: StateStore, key: string): Promise<void> {
  const generation = (await state.getMeta?.('server-restore-generation')) ?? null
  const origin: DirectoryOrigin = { key, cursor: await state.getCursor(), generation }
  await state.setMeta?.(DIRECTORY_ORIGIN_KEY, JSON.stringify(origin))
}

/**
 * Whether the pending folder operation is this ledger's own, so that a server which has moved on
 * means a lost answer and not a restored profile. The cursor may have moved on as well. No age
 * limit, as a file journal has: the operation names the version it is of, and deletes only an
 * empty folder, so sent late it is either still right or refused.
 */
export async function authoredDirectory(
  state: StateStore,
  key: string | undefined,
  cursor: number
): Promise<boolean> {
  const raw = key === undefined ? null : await state.getMeta?.(DIRECTORY_ORIGIN_KEY)
  if (!raw) return false
  const origin = JSON.parse(raw) as DirectoryOrigin
  return (
    origin.key === key &&
    cursor >= origin.cursor &&
    origin.generation === ((await state.getMeta?.('server-restore-generation')) ?? null)
  )
}
