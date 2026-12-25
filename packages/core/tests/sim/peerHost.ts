import { sha256, type FileSystem, type StateEntry, type StateStore } from '../../src/index.js'
import type {
  PeerPublication,
  PeerPublicationKey,
  PeerPublicationRecord,
} from '../../src/peerPublications.js'
import { reconciliationById } from '../../src/pullReconciliation.js'

type PeerDisk = Pick<FileSystem, 'stat' | 'read'> & {
  fileIdentity?(path: string): Promise<string | null>
}

export type StoredPublication = PeerPublicationRecord & {
  object: string | null
  stamp?: Awaited<ReturnType<PeerDisk['stat']>>
}
export const publicationKey = (fileId: string) => 'host-publication:' + fileId
const publishedId = (row: PeerPublicationRecord) =>
  row.status === 'published' ? row.entry.fileId : row.fileId
const publishedPath = (row: PeerPublicationRecord) =>
  row.status === 'published' ? row.entry.path : row.path

export async function savedPublications(state: StateStore): Promise<StoredPublication[]> {
  const rows: StoredPublication[] = []
  for (const key of (await state.metadataKeys?.('host-publication:')) ?? []) {
    const raw = await state.getMeta?.(key)
    if (raw) rows.push(JSON.parse(raw) as StoredPublication)
  }
  return rows.sort((a, b) => b.seq - a.seq)
}

async function publicationPending(
  state: StateStore,
  key: PeerPublicationKey,
  effectsOnly = false
): Promise<boolean> {
  const affects = (id: string, ...paths: (string | null)[]) =>
    'fileId' in key ? key.fileId === id : paths.includes(key.path)
  for (const name of (await state.metadataKeys?.('pull-write:')) ?? []) {
    const raw = await state.getMeta?.(name)
    if (!raw) continue
    const intent = JSON.parse(raw) as {
      fileId: string
      from: string | null
      target: string
      moveCompleted?: true
      restriction?: string
    }
    // A private download makes no claim under a coordinated turn. A move
    // already performed makes the host index incomplete until recovery settles.
    if (effectsOnly && !(intent.from && intent.moveCompleted)) continue
    if (!affects(intent.fileId, intent.from, intent.target)) continue
    // The structured lookup reports this exact claim separately.
    if (
      effectsOnly &&
      intent.restriction &&
      (await reconciliationById(state, intent.fileId))?.revision === intent.restriction
    )
      continue
    return true
  }
  if (effectsOnly) return false
  for (const name of (await state.metadataKeys?.('removal-decision:')) ?? []) {
    const raw = await state.getMeta?.(name)
    if (!raw) continue
    const removal = JSON.parse(raw) as { base: StateEntry; committed: boolean }
    if (!removal.committed && affects(removal.base.fileId, removal.base.path)) return true
  }
  for (const op of (await state.getJournal())?.ops ?? []) {
    if (op.op === 'create') {
      if ('path' in key && key.path === op.path) return true
    } else {
      const row = await state.byFileId(op.file_id)
      if (affects(op.file_id, row?.path ?? null, op.op === 'move' ? op.to_path : null)) return true
    }
  }
  for (const name of (await state.metadataKeys?.('push-receipt:')) ?? []) {
    const raw = await state.getMeta?.(name)
    if (!raw) continue
    const receipt = JSON.parse(raw) as {
      path: string
      base?: StateEntry | null
      result: { file_id?: string; path?: string }
    }
    const id = receipt.result.file_id ?? receipt.base?.fileId ?? ''
    if (affects(id, receipt.path, receipt.base?.path ?? null, receipt.result.path ?? null))
      return true
  }
  return false
}

export async function savePublication(
  fs: PeerDisk,
  tx: StateStore,
  publication: PeerPublicationRecord
) {
  let object: string | null = null
  let stamp: Awaited<ReturnType<PeerDisk['stat']>> = null
  if (publication.status === 'published') {
    const { path, sha, size, mtime } = publication.entry
    const original = await fs.fileIdentity?.(path)
    const stat = await fs.stat(path)
    if (
      stat?.size === size &&
      stat.mtime === mtime &&
      (await sha256(await fs.read(path))) === sha
    ) {
      if (fs.fileIdentity) {
        if (original && (await fs.fileIdentity(path)) === original) object = original
      } else if (JSON.stringify(await fs.stat(path)) === JSON.stringify(stat)) {
        stamp = stat
      }
    }
  }
  await tx.setMeta!(
    publicationKey(publishedId(publication)),
    JSON.stringify({ ...publication, object, ...(stamp && { stamp }) })
  )
}

export async function lookupPublication(
  fs: PeerDisk,
  peer: StateStore,
  key: PeerPublicationKey,
  coordinated = false
): Promise<PeerPublication> {
  if (await publicationPending(peer, key, coordinated)) return { status: 'unavailable' }
  const rows = await savedPublications(peer)
  for (const row of rows) {
    const path = publishedPath(row)
    if ('path' in key ? path !== key.path : publishedId(row) !== key.fileId) continue
    const observed = await fs.stat(path)
    const revision = JSON.stringify([row.seq, row.object, observed])
    if (row.status === 'removed') {
      if ('fileId' in key || observed === null) return { ...row, revision }
    } else if (observed === null && 'fileId' in key && (row.object !== null || row.stamp)) {
      return { ...row, observed, revision }
    } else if (observed) {
      if (!fs.fileIdentity && row.stamp) {
        if (
          JSON.stringify(observed) === JSON.stringify(row.stamp) &&
          (await sha256(await fs.read(path))) === row.entry.sha &&
          JSON.stringify(await fs.stat(path)) === JSON.stringify(observed)
        )
          return { ...row, observed, revision }
        continue
      }
      if (row.object === null) {
        if (coordinated) continue
        return { status: 'unavailable' }
      }
      if (
        row.object === (await fs.fileIdentity?.(path)) &&
        !rows.some(
          (newer) =>
            newer.status === 'published' &&
            newer.seq > row.seq &&
            newer.object === row.object &&
            publishedPath(newer) === path
        )
      )
        return { ...row, observed, revision }
    }
  }
  return { status: 'none' }
}
