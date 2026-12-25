import { peerOwnershipAllowed, type PeerPublicationAccess } from './peerPublications.js'
import type { FileSystem } from './fs.js'
import { freshFingerprintFile } from './fs.js'
import type { StateStore } from './state.js'
import { pathOccupant } from './pathOccupant.js'
import { checkCancellation } from './cancellation.js'

export interface ConflictSource {
  path: string
  sha: string
  size: number
  mtime: number
  identity: string
}

interface ConflictResidue extends ConflictSource {
  copyPath: string
  copyFileId: string
}

const key = (path: string) => `conflict-residue:${encodeURIComponent(path)}`

/** Snapshot the exact file object before its content operation is journalled. */
export async function captureConflictSource(
  fs: FileSystem,
  path: string,
  sha: string,
  size: number,
  hash: (bytes: Uint8Array) => Promise<string>,
  signal?: AbortSignal,
  verifiedByScan = false
): Promise<ConflictSource | null> {
  checkCancellation(signal)
  if (!fs.fileIdentity) return null
  const info = await fs.stat(path)
  const identity = await fs.fileIdentity(path)
  if (info === null || identity === null || info.size !== size) return null
  // Fresh push ops already carry a verified scan SHA. Avoid reading every outgoing
  // file twice; the conflict receipt verifies bytes again before recording proof.
  if (!verifiedByScan) {
    const found = await freshFingerprintFile(fs, path, hash, signal)
    if (found.sha !== sha || found.size !== size) return null
  }
  if ((await fs.stat(path))?.mtime !== info.mtime || (await fs.fileIdentity(path)) !== identity)
    return null
  return { path, sha, size, mtime: info.mtime, identity }
}

/** A server conflict verdict names the copy that received the journalled source's bytes. */
export async function markConflictResidue(
  fs: FileSystem,
  state: StateStore,
  source: ConflictSource,
  copyPath: string,
  copyFileId: string,
  hash: (bytes: Uint8Array) => Promise<string>,
  signal?: AbortSignal
): Promise<void> {
  if (!state.setMeta) return
  const current = await captureConflictSource(
    fs,
    source.path,
    source.sha,
    source.size,
    hash,
    signal
  )
  if (current === null || current.identity !== source.identity || current.mtime !== source.mtime)
    return
  checkCancellation(signal)
  await state.setMeta(key(source.path), JSON.stringify({ ...source, copyPath, copyFileId }))
}

/** Remove only the same source object after its verdict's copy is owned and verified. */
export async function retireConflictResidue(
  fs: FileSystem,
  state: StateStore,
  path: string,
  fileId: string,
  hash: (bytes: Uint8Array) => Promise<string>,
  peers?: PeerPublicationAccess
): Promise<boolean> {
  if (!fs.conditionalFile || !fs.fileIdentity || !state.getMeta || !state.setMeta) return false
  const raw = await state.getMeta(key(path))
  if (!raw) return false
  let saved: ConflictResidue
  try {
    saved = JSON.parse(raw) as ConflictResidue
  } catch {
    return false
  }
  if (saved.path !== path || !saved.identity || !saved.copyFileId || !saved.copyPath) return false
  // The Node adapter moves the victim into private retention before authorize.
  // Recheck durable ownership and copy coverage there; the adapter verifies
  // the captured victim against `expected` before committing its removal.
  const covered = async () => {
    if (!(await peerOwnershipAllowed(peers, state, [{ path }], { row: null }))) return false
    if ((await state.getMeta!(key(path))) !== raw) return false
    if ((await pathOccupant(fs, state, path, fileId)) !== null) return false
    const copy = await state.byFileId(saved.copyFileId)
    if (
      copy === null ||
      copy.path !== saved.copyPath ||
      copy.sha !== saved.sha ||
      copy.size !== saved.size
    )
      return false
    if (!(await peerOwnershipAllowed(peers, state, [{ path: copy.path }], { row: copy })))
      return false
    const copyInfo = await fs.stat(copy.path)
    if (copyInfo === null || copyInfo.size !== copy.size) return false
    const fingerprint = await freshFingerprintFile(fs, copy.path, hash)
    return (
      fingerprint.sha === saved.sha &&
      fingerprint.size === saved.size &&
      (await fs.stat(copy.path))?.mtime === copyInfo.mtime
    )
  }
  if (!(await covered())) return false
  const info = await fs.stat(path)
  if (
    info === null ||
    info.size !== saved.size ||
    info.mtime !== saved.mtime ||
    (await fs.fileIdentity!(path)) !== saved.identity
  )
    return false
  const source = await freshFingerprintFile(fs, path, hash)
  if (source.sha !== saved.sha || source.size !== saved.size) return false
  const removed = await fs.conditionalFile({
    path,
    expected: {
      sha: saved.sha,
      size: saved.size,
      mtime: saved.mtime,
      identity: saved.identity,
    },
    authorize: covered,
    effect: { kind: 'remove' },
  })
  if (removed) await state.setMeta(key(path), null)
  return removed
}
