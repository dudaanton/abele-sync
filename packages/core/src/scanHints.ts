import { fingerprintFile, type FileInfo, type FileSystem } from './fs.js'
import { sha256 } from './hash.js'
import type { StateStore } from './state.js'

export const scanHintKey = (path: string) => `scan-hint:${encodeURIComponent(path)}`
export async function scanHintEpoch(state: StateStore): Promise<string> {
  return JSON.stringify([
    (await state.getMeta?.('server-restore-generation')) ?? null,
    (await state.getMeta?.('scan-hint-epoch')) ?? null,
  ])
}
export async function readScanHint(
  state: StateStore,
  info: FileInfo,
  epoch: string
): Promise<string | null> {
  const raw = await state.getMeta?.(scanHintKey(info.path))
  if (!raw) return null
  try {
    const hint = JSON.parse(raw) as {
      epoch: string
      size: number
      mtime: number
      ctime?: number
      sha: string
    }
    return hint.epoch === epoch &&
      hint.size === info.size &&
      hint.mtime === info.mtime &&
      hint.ctime === info.ctime &&
      /^[a-f0-9]{64}$/.test(hint.sha)
      ? hint.sha
      : null
  } catch {
    return null
  }
}
export async function writeScanHint(state: StateStore, info: FileInfo, epoch: string, sha: string) {
  await state.setMeta?.(
    scanHintKey(info.path),
    JSON.stringify({ epoch, size: info.size, mtime: info.mtime, ctime: info.ctime, sha })
  )
}

export interface HintedOptions {
  /** The epoch hints are read and kept under; null uses none. */
  epoch: string | null
  /** Leave the state as it is: a hint is used, but none is kept. */
  readOnly?: boolean
  /** Read the file whatever the hint says, and put the hint right. */
  fresh?: boolean
  /** How the bytes are read, `fingerprintFile` by default. */
  fingerprint?: typeof fingerprintFile
  hash?: (bytes: Uint8Array) => Promise<string>
  signal?: AbortSignal
}

/** The file was written to while it was read; the next scan looks again. */
export class ChangedDuringScan extends Error {}

/**
 * The digest of a file outside the state's entries: from the hint kept for it while its size,
 * mtime, change time and the epoch are the same, and otherwise from its bytes, which leaves a
 * hint. So while nothing changes no scan reads the file again, after a restart either. Throws
 * when the file could not be read or was changed meanwhile.
 */
export async function hintedSha(
  fs: FileSystem,
  state: StateStore,
  listed: FileInfo,
  opts: HintedOptions
): Promise<{ sha: string; hinted: boolean }> {
  // As the scan dates a file: a host may report a time before 1970, which the wire has not.
  const dated = (info: FileInfo): FileInfo => (info.mtime < 0 ? { ...info, mtime: 0 } : info)
  const info = dated(listed)
  const hint =
    opts.epoch === null || opts.fresh ? null : await readScanHint(state, info, opts.epoch)
  if (hint !== null) return { sha: hint, hinted: true }
  const read = opts.fingerprint ?? fingerprintFile
  const { sha, size } = await read(fs, info.path, opts.hash ?? sha256, opts.signal)
  const now = await fs.stat(info.path)
  const after = now && dated(now)
  if (size !== info.size || after?.size !== info.size || after.mtime !== info.mtime)
    throw new ChangedDuringScan('file changed during scan')
  if (opts.epoch !== null && !opts.readOnly && after.ctime === info.ctime)
    await writeScanHint(state, info, opts.epoch, sha)
  return { sha, hinted: false }
}
