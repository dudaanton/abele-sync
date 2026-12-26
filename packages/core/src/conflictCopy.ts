import { peerOwnershipAllowed, type PeerPublicationAccess } from './peerPublications.js'
import {
  journalRecoveryRestrictions,
  reconciliationById,
  reconciliationByPath,
} from './pullReconciliation.js'
import {
  AbeleError,
  fitGeneratedName,
  normalisePath,
  type CommitOpResult,
} from '@abele/sync-protocol'
import type { EngineClient } from './engineClient.js'
import { isFileFailure, type FileRetries } from './fileRetry.js'
import type { FileSystem, FileVersion } from './fs.js'
import { EAGER_READ_CAP, freshFingerprintFile } from './fs.js'
import { sha256 } from './hash.js'
import type { ScanFilter } from './scanner.js'
import type { StateEntry, StateStore } from './state.js'
import { transact } from './stateTransaction.js'
import { downloadToStage, receiveToStage, MAX_TEXT_BYTES, TransferBudget } from './streaming.js'

/** A copy this device cannot make: outside what it syncs, or on a host that cannot write it. */
export class ConflictCopyError extends Error {}

/** What a visible copy holds, and which file's bytes it is made of. */
export interface CopySource {
  /** The on-disk path of the file the copy lies beside, and is named after. */
  path: string
  /** What stands before the digest in the copy's name, with a space after it; may be empty. */
  label: string
  /** An earlier preservation step may already have saved these same bytes. */
  existingLabel?: string
  content: FileVersion
  /** The version to fetch the bytes from; the file at `path` holds them when this is absent. */
  remote?: { fileId: string; versionId: string }
}

/**
 * The names a visible copy may take, first to last. They come from the bytes, so making the
 * same copy again after a crash finds the one already made.
 */
function* copyNames(
  client: Pick<EngineClient, 'includes'>,
  filter: ScanFilter | undefined,
  { path, label, content }: CopySource,
  start = 0
): Generator<string> {
  const slash = path.lastIndexOf('/')
  const folder = path.slice(0, slash + 1)
  const file = path.slice(slash + 1)
  const dot = file.lastIndexOf('.')
  const stem = dot > 0 ? file.slice(0, dot) : file
  const ext = dot > 0 ? file.slice(dot) : ''
  for (let n = start; ; n++) {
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
  client: Pick<EngineClient, 'includes' | 'openVersion'> &
    Partial<Pick<EngineClient, 'versionBytes'>>,
  fs: FileSystem,
  filter: ScanFilter | undefined,
  source: CopySource,
  turn: {
    peers?: PeerPublicationAccess
    state: StateStore
    authorize: (path: string) => Promise<boolean>
    signal?: AbortSignal
  }
): Promise<string> {
  const { content, remote } = source
  const withTurn = turn.peers?.withEffectTurn?.bind(turn.peers)
  const publish = (path: string, install: () => Promise<boolean>) =>
    withTurn
      ? withTurn(async () => {
          if (!(await turn.authorize(path))) throw new ConflictCopyError('copy authority changed')
          return install()
        }, turn.signal)
      : install()
  const labels =
    source.existingLabel === undefined ? [source.label] : [source.label, source.existingLabel]
  for await (const file of fs.list()) {
    if (file.size !== content.size) continue
    for (const label of labels) {
      const suffix = ` (Conflicted copy ${label}${content.sha.slice(0, 16)}`
      const position = file.path.lastIndexOf(suffix)
      if (position < 0) continue
      const number = /^(?: ([1-9]\d*))?\)/.exec(file.path.slice(position + suffix.length))
      if (!number) continue
      const index = Number(number[1] ?? 0)
      if (!Number.isSafeInteger(index)) continue
      const candidate = copyNames(client, filter, { ...source, label }, index).next().value
      if (candidate !== file.path || !(await fs.stat(candidate))) continue
      const found = await freshFingerprintFile(fs, candidate, sha256)
      if (found.sha === content.sha && found.size === content.size) return candidate
    }
  }
  for (const path of copyNames(client, filter, source)) {
    if (await fs.stat(path)) {
      if ((await freshFingerprintFile(fs, path, sha256)).sha === content.sha) return path
      continue
    }
    if (
      fs.beginAtomicWrite &&
      turn.state.setMeta &&
      turn.state.metadataKeys &&
      (remote ? client.openVersion : fs.openRead)
    ) {
      const from = remote
        ? await client.openVersion!(remote.fileId, remote.versionId, content)
        : await fs.openRead!(
            source.path,
            undefined,
            (await fs.boundedReadAvailable?.(source.path)) === false ? EAGER_READ_CAP : undefined
          )
      const mark = async (id: string) => {
        await turn.state.setMeta!('pull-private:' + id, '1')
      }
      const stage = await fs
        .beginAtomicWrite(path, content.mtime, null, mark)
        .catch(async (error) => {
          await from.close()
          throw error
        })
      try {
        if (withTurn) {
          await receiveToStage(from, stage, content, new TransferBudget(), turn.signal)
          if (
            !(await publish(path, async () => {
              if (await fs.stat(path)) return false
              await stage.commit()
              return true
            }))
          )
            continue
        } else await downloadToStage(from, stage, content, new TransferBudget(), turn.signal)
      } finally {
        await stage.discard()
        await turn.state.setMeta('pull-private:' + stage.id, null)
      }
    } else {
      if (content.size > MAX_TEXT_BYTES)
        throw new ConflictCopyError('restored conflict needs streaming copy support')
      const bytes = remote
        ? await client.versionBytes?.(remote.fileId, remote.versionId)
        : await fs.read(source.path)
      if (!bytes || bytes.length !== content.size || (await sha256(bytes)) !== content.sha)
        throw new ConflictCopyError('restored edit changed during recovery')
      if (!fs.conditionalFile)
        throw new ConflictCopyError('restored conflict needs conditional publication support')
      if (
        !(await publish(path, () =>
          fs.conditionalFile!({
            path,
            expected: null,
            effect: { kind: 'write', bytes, mtime: content.mtime },
          })
        ))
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
  client: Pick<EngineClient, 'includes'>,
  fs: FileSystem,
  filter: ScanFilter | undefined,
  source: CopySource,
  /** Told the name about to be taken, before the file moves to it. */
  before?: (copy: string) => Promise<void>,
  authorize?: (copy: string) => Promise<boolean>
): Promise<string | null> {
  if (!fs.conditionalFile) return null
  for (const path of copyNames(client, filter, source)) {
    if (await fs.stat(path)) continue
    await before?.(path)
    if (authorize && !(await authorize(path))) return null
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
 *
 * From before the record is written until it is gone, both its names are held
 * (`FileRetries.holdCopy`): no pull, scan or push touches either, as a scan would send the file
 * as deleted and its copy as a new one. The record goes when the disk shows how the move ended,
 * or when somebody has clearly taken the file away since (`isAway`, `giveUpCopyMoves`): a disk
 * that does not answer, or shows the file at neither name for a moment, may still be putting it
 * back.
 */
export const COPY_MOVE_PREFIX = 'conflict-copy-move:'
const copyMoveKey = (fileId: string) => COPY_MOVE_PREFIX + fileId
interface CopyMove {
  fileId: string
  path: string
  copy: string
  /** When it was filed, and in which run of the engine (`FileRetries.run`). */
  at?: number
  run?: string
  /** The last sync began with the file clearly at neither name. */
  away?: true
}
/** How long a disk is given to put a file back, when the engine was not started again. */
const AWAY_MS = 600_000
const namesOf = ({ path, copy }: CopyMove) => [normalisePath(path), normalisePath(copy)]

async function copyRecoveryAllowed(state: StateStore, move: CopyMove): Promise<boolean> {
  const names = namesOf(move)
  if ((await journalRecoveryRestrictions(state))(move.fileId, names)) return false
  if (await reconciliationById(state, move.fileId)) return false
  for (const name of names) if ((await reconciliationByPath(state, name)).length) return false
  return true
}

/** File the move of a synced file to its copy, before it is made; see `settleCopyMove`. */
export async function noteCopyMove(
  state: StateStore,
  { fileId, path }: StateEntry,
  copy: string,
  retries?: FileRetries
): Promise<void> {
  const move: CopyMove = { fileId, path, copy, at: retries?.now(), run: retries?.run }
  retries?.holdCopy(fileId, namesOf(move))
  await state.setMeta?.(copyMoveKey(fileId), JSON.stringify(move))
}

class AtNeitherName extends Error {}

/**
 * `waiting` until the disk shows how the move ended, `missing` while it shows the file at neither
 * name, which settles nothing either; `none` when no move is on record.
 */
export type CopyMoveEnd = 'none' | 'waiting' | 'missing' | 'stayed' | { copy: string }

/**
 * Let go of the entry of a file that became its own copy, once the disk shows that it did. A
 * file still at its path keeps its entry, and with it its history. Run again after a stop, it
 * finishes what was filed before the stop.
 */
export async function settleCopyMove(
  fs: FileSystem,
  state: StateStore,
  fileId: string,
  retries?: FileRetries,
  peers?: PeerPublicationAccess,
  recovering = false
): Promise<CopyMoveEnd> {
  const key = copyMoveKey(fileId)
  const raw = await state.getMeta?.(key)
  if (raw == null) return 'none'
  const move = JSON.parse(raw) as CopyMove
  const { path, copy } = move
  const names = namesOf(move)
  retries?.holdCopy(fileId, names)
  const owned = async (tx: StateStore) =>
    (!recovering || (await copyRecoveryAllowed(tx, move))) &&
    (await peerOwnershipAllowed(peers, tx, [{ path }, { path: copy }, { fileId }]))
  if (!(await owned(state))) return 'waiting'
  let stayed = false
  try {
    stayed = (await fs.stat(path)) !== null
    if (!stayed && (await fs.stat(copy)) === null)
      throw new AtNeitherName(`neither the file nor its copy ${copy} is there`)
  } catch (error) {
    if (!(error instanceof AtNeitherName) && !isFileFailure(error)) throw error
    // The person is told. The hold does not depend on it: a store may be unable to file it.
    if (state.metadataKeys)
      for (const name of names) await retries?.failed(name, 'recovery', error, true, state, key)
    return error instanceof AtNeitherName ? 'missing' : 'waiting'
  }
  const settled = await transact(state, async (tx) => {
    if ((await tx.getMeta?.(key)) !== raw) return false
    if (!(await owned(tx))) return false
    if (!stayed && (await tx.byFileId(fileId))?.path === path) await tx.delete(path)
    await tx.setMeta?.(key, null)
    for (const name of names) await retries?.succeeded(name, 'recovery', tx, key)
    return true
  })
  if (!settled) return 'waiting'
  retries?.releaseCopy(fileId)
  return stayed ? 'stayed' : { copy }
}

/**
 * Whether the disk lists the folder of a name, and the name is not in it. A folder that is gone
 * itself says so only when the nearest one still there holds something: an empty one may be where
 * a volume belongs that is away now. A host that lists no folder cannot say.
 */
async function isAway(fs: FileSystem, path: string): Promise<boolean> {
  if (!fs.listChildren) return false
  const parts = path.normalize('NFC').split('/')
  let folder = ''
  try {
    for (let depth = 1; ; depth++) {
      const children = await fs.listChildren(folder)
      const next = parts.slice(0, depth).join('/')
      const found = children.find((child) => child.path.normalize('NFC') === next)
      const last = depth === parts.length
      if (found && last) return false
      if (found?.kind === 'directory') folder = found.path
      else return children.length > 0 || (last && folder !== '')
    }
  } catch {
    return false
  }
}

/**
 * Note whether a sync began with the file clearly at neither name. True when the one before did
 * too, and the engine was started again or `AWAY_MS` passed since the move was filed.
 */
async function awayAgain(
  fs: FileSystem,
  state: StateStore,
  fileId: string,
  retries: FileRetries,
  missing: boolean
): Promise<boolean> {
  const key = copyMoveKey(fileId)
  const raw = await state.getMeta?.(key)
  if (raw == null) return false
  const { away: before, ...move } = JSON.parse(raw) as CopyMove
  // A journal can fence settlement while the filesystem still provides
  // evidence that both names are gone. Giving up rechecks that fence.
  let absent = missing
  if (!absent) {
    try {
      absent = (await fs.stat(move.path)) === null && (await fs.stat(move.copy)) === null
    } catch (error) {
      if (!isFileFailure(error)) throw error
    }
  }
  const away = absent && (await isAway(fs, move.path)) && (await isAway(fs, move.copy))
  if (away !== (before === true))
    await state.setMeta?.(key, JSON.stringify(away ? { ...move, away } : move))
  const late = move.run !== retries.run || retries.now() - (move.at ?? 0) >= AWAY_MS
  return away && before === true && late
}

/**
 * Finish every move to a copy that a stop cut off. One the disk cannot answer for yet is looked
 * at again by every sync, whatever its retry says. Answers the files somebody has taken away from
 * both names since, which are held until `giveUpCopyMoves`. `again` is for a second look within
 * one sync, which tells nothing about them.
 */
export async function recoverCopyMoves(
  fs: FileSystem,
  state: StateStore,
  retries: FileRetries,
  log: (line: string) => void,
  again = false,
  peers?: PeerPublicationAccess
): Promise<string[]> {
  const ids = ((await state.metadataKeys?.(COPY_MOVE_PREFIX)) ?? []).map((key) =>
    key.slice(COPY_MOVE_PREFIX.length)
  )
  // A record is of a file with an entry, so a store that lists no keys finds it by that.
  if (!state.metadataKeys) for await (const entry of state.all()) ids.push(entry.fileId)
  // The records alone say what is held from here on.
  retries.releaseCopies()
  const gone: string[] = []
  for (const fileId of ids) {
    const end = await settleCopyMove(fs, state, fileId, retries, peers, true)
    if (typeof end === 'object') log(`push: finished moving a file to its copy ${end.copy}`)
    else if (
      !again &&
      (end === 'waiting' || end === 'missing') &&
      (await awayAgain(fs, state, fileId, retries, end === 'missing'))
    )
      gone.push(fileId)
  }
  return gone
}

/**
 * Let go of files `recoverCopyMoves` found gone from both names. Nothing is deleted anywhere: the
 * entry goes with the record, as if the file had never been here, and the vault is walked again
 * for the version it holds.
 */
export async function giveUpCopyMoves(
  state: StateStore,
  fileIds: readonly string[],
  retries: FileRetries,
  log: (line: string) => void,
  /** Start the walk over, within the transaction that lets the entries go. */
  rewind: (tx: StateStore) => Promise<void>
): Promise<void> {
  const given: CopyMove[] = []
  await transact(state, async (tx) => {
    for (const fileId of fileIds) {
      const key = copyMoveKey(fileId)
      const raw = await tx.getMeta?.(key)
      if (raw == null) continue
      const move = JSON.parse(raw) as CopyMove
      if (!(await copyRecoveryAllowed(tx, move))) continue
      if (given.push(move) === 1) await rewind(tx)
      if ((await tx.byFileId(fileId))?.path === move.path) await tx.delete(move.path)
      await tx.setMeta?.(key, null)
      for (const name of namesOf(move)) await retries.succeeded(name, 'recovery', tx, key)
    }
  })
  for (const { fileId, path, copy } of given) {
    retries.releaseCopy(fileId)
    log(
      `sync: ${path}: neither it nor its copy ${copy} is here any more; taking the vault's version`
    )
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
