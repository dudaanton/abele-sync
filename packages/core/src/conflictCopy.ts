import {
  AbeleError,
  fitGeneratedName,
  normalisePath,
  type CommitOpResult,
} from '@abele/sync-protocol'
import type { EngineClient } from './engineClient.js'
import { isFileFailure, type FileRetries } from './fileRetry.js'
import type { FileSystem } from './fs.js'
import { freshFingerprintFile } from './fs.js'
import { sha256 } from './hash.js'
import type { ScanFilter } from './scanner.js'
import type { StateEntry, StateStore } from './state.js'
import { transact } from './stateTransaction.js'
import { downloadToStage, MAX_TEXT_BYTES, TransferBudget } from './streaming.js'

/** A copy this device cannot make: outside what it syncs, or on a host that cannot write it. */
export class ConflictCopyError extends Error {}

/** What a visible copy holds, and which file's bytes it is made of. */
export interface CopySource {
  /** The on-disk path of the file the copy lies beside, and is named after. */
  path: string
  /** What stands before the digest in the copy's name, with a space after it; may be empty. */
  label: string
  content: { sha: string; size: number; mtime: number }
  /** The version to fetch the bytes from; the file at `path` holds them when this is absent. */
  remote?: { fileId: string; versionId: string }
}

/**
 * The names a visible copy may take, first to last. They come from the bytes, so making the
 * same copy again after a crash finds the one already made.
 */
function* copyNames(
  client: EngineClient,
  filter: ScanFilter | undefined,
  { path, label, content }: CopySource
): Generator<string> {
  const slash = path.lastIndexOf('/')
  const folder = path.slice(0, slash + 1)
  const file = path.slice(slash + 1)
  const dot = file.lastIndexOf('.')
  const stem = dot > 0 ? file.slice(0, dot) : file
  const ext = dot > 0 ? file.slice(dot) : ''
  for (let n = 0; ; n++) {
    const wire = fitGeneratedName(
      folder.normalize('NFC'),
      stem.normalize('NFC'),
      ext.normalize('NFC'),
      ` (Conflicted copy ${label}${content.sha.slice(0, 16)}${n ? ` ${n}` : ''})`
    )
    // Fit the wire spelling, then retain the actual disk parent. A full parent
    // may force the fitter's root fallback; do not reattach that parent then.
    const slash = wire.lastIndexOf('/')
    const name = slash < 0 ? wire : folder + wire.slice(slash + 1)
    const wirePath = name.normalize('NFC')
    if ((client.includes && !client.includes(wirePath)) || filter?.excluded(wirePath, content.size))
      throw new ConflictCopyError(
        'restored conflict copy falls outside the sync selection; original bytes preserved'
      )
    yield name
  }
}

/** Put a visible copy beside a file, unless one with the same bytes is there. Answers its path. */
export async function keepCopy(
  client: EngineClient,
  fs: FileSystem,
  filter: ScanFilter | undefined,
  source: CopySource
): Promise<string> {
  const { content, remote } = source
  for (const path of copyNames(client, filter, source)) {
    if (await fs.stat(path)) {
      if ((await freshFingerprintFile(fs, path, sha256)).sha === content.sha) return path
      continue
    }
    if (fs.beginAtomicWrite && (remote ? client.openVersion : fs.openRead)) {
      const from = remote
        ? await client.openVersion!(remote.fileId, remote.versionId, content)
        : await fs.openRead!(source.path)
      const stage = await fs.beginAtomicWrite(path, content.mtime, null).catch(async (error) => {
        await from.close()
        throw error
      })
      try {
        await downloadToStage(from, stage, content, new TransferBudget())
      } catch (error) {
        await stage.discard()
        throw error
      }
    } else {
      if (content.size > MAX_TEXT_BYTES)
        throw new ConflictCopyError('restored conflict needs streaming copy support')
      const bytes = remote
        ? await client.versionBytes(remote.fileId, remote.versionId)
        : await fs.read(source.path)
      if (bytes.length !== content.size || (await sha256(bytes)) !== content.sha)
        throw new ConflictCopyError('restored edit changed during recovery')
      if (!fs.conditionalFile)
        throw new ConflictCopyError('restored conflict needs conditional publication support')
      if (
        !(await fs.conditionalFile({
          path,
          expected: null,
          effect: { kind: 'write', bytes, mtime: content.mtime },
        }))
      )
        continue
    }
    return path
  }
  throw new ConflictCopyError('no name is left for a conflict copy')
}

/**
 * Give a file the name of a visible copy of itself, leaving its own path free. False when the
 * file is not what was asked about any more; it then stays where it is.
 */
export async function moveToCopy(
  client: EngineClient,
  fs: FileSystem,
  filter: ScanFilter | undefined,
  source: CopySource,
  /** Told the name about to be taken, before the file moves to it. */
  before?: (copy: string) => Promise<void>
): Promise<string | null> {
  if (!fs.conditionalFile) return null
  for (const path of copyNames(client, filter, source)) {
    if (await fs.stat(path)) continue
    await before?.(path)
    const moved = await fs.conditionalFile({
      path: source.path,
      expected: source.content,
      effect: { kind: 'move', to: path },
    })
    return moved ? path : null
  }
  return null
}

/**
 * The move of a synced file to its copy that is under way: which entry goes once it is made. One
 * record per file, as one whose folder cannot be read may wait for long beside the others.
 */
const COPY_MOVE_KEY = 'conflict-copy-move'
const copyMoveKey = (fileId: string) => `${COPY_MOVE_KEY}:${fileId}`
interface CopyMove {
  fileId: string
  path: string
  copy: string
}

/** File the move of a synced file to its copy, before it is made; see `settleCopyMove`. */
export async function noteCopyMove(
  state: StateStore,
  { fileId, path }: StateEntry,
  copy: string
): Promise<void> {
  await state.setMeta?.(
    copyMoveKey(fileId),
    JSON.stringify({ fileId, path, copy } satisfies CopyMove)
  )
}

/**
 * Let go of the entry of a file that became its own copy, once the disk shows that it did. A
 * file still at its path keeps its entry, and with it its history. Answers the copy's path when
 * the file is there. Run again after a stop, it finishes what was filed before the stop.
 */
export function settleCopyMove(
  fs: FileSystem,
  state: StateStore,
  fileId: string
): Promise<string | null> {
  return settle(fs, state, copyMoveKey(fileId))
}

async function settle(fs: FileSystem, state: StateStore, key: string): Promise<string | null> {
  const raw = await state.getMeta?.(key)
  if (raw == null) return null
  const { fileId, path, copy } = JSON.parse(raw) as CopyMove
  const ours = (await state.byFileId(fileId))?.path === path
  const left = ours && (await fs.stat(path)) === null
  const moved = left && (await fs.stat(copy)) !== null
  // At neither name, the disk may still be putting it back: that is looked at again.
  if (left && !moved) return null
  await transact(state, async (tx) => {
    if (moved) await tx.delete(path)
    await tx.setMeta?.(key, null)
  })
  return moved ? copy : null
}

/**
 * Finish every move to a copy that a stop cut off. One the disk cannot answer for now keeps its
 * record, and both its names are left alone until it can: a scan would send the file as deleted
 * and its copy as a new one. It is looked at again by every sync, whatever its retry says.
 */
export async function recoverCopyMoves(
  fs: FileSystem,
  state: StateStore,
  retries: FileRetries,
  log: (line: string) => void
): Promise<void> {
  const keys = (await state.metadataKeys?.(COPY_MOVE_KEY)) ?? []
  if (!state.metadataKeys)
    for await (const entry of state.all()) keys.push(copyMoveKey(entry.fileId))
  for (const key of keys) {
    const raw = await state.getMeta?.(key)
    if (raw == null) continue
    const { path, copy } = JSON.parse(raw) as CopyMove
    const names = [normalisePath(path), normalisePath(copy)]
    try {
      const copied = await settle(fs, state, key)
      if (copied !== null) log(`push: finished moving a file to its copy ${copied}`)
      for (const name of names) await retries.succeeded(name, 'recovery')
    } catch (error) {
      if (!isFileFailure(error)) throw error
      for (const name of names) await retries.failed(name, 'recovery', error, true, state, key)
    }
  }
}

/**
 * The server kept these very bytes as a conflict copy once, and that copy has been changed or
 * deleted since: it will neither copy them twice nor say where they went, and answers the same
 * edit the same way for ever. A server that does not name this says `not_found`, and only its
 * message tells it from a file that is not there.
 */
export function outcomeUnavailable(answer: unknown): boolean {
  if (typeof answer !== 'object' || answer === null) return false
  const { code, message } = answer as Partial<Extract<CommitOpResult, { status: 'rejected' }>>
  return (
    code === 'conflict_outcome_unavailable' ||
    (code === 'not_found' && /^(?:existing|recorded) conflict outcome unavailable$/.test(message!))
  )
}

/** The current version of a file, or null for one that is gone or cannot be read from here. */
export async function currentHead(client: EngineClient, fileId: string) {
  const [head] = await client.versions(fileId, { limit: 1 }).catch((error) => {
    if (error instanceof AbeleError && error.code === 'not_found') return []
    throw error
  })
  return head === undefined || head.sha === null ? null : { ...head, sha: head.sha }
}
