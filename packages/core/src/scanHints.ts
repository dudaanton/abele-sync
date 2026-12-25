import { freshFingerprintFile, type FileInfo, type FileSystem } from './fs.js'
import { sha256 } from './hash.js'
import type { StateStore } from './state.js'

export const pullRecheckPrefix = 'pull-recheck:'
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

/** The file was written to while it was read; the next scan looks again. */
export class ChangedDuringScan extends Error {}

/**
 * The digests one scan decides by, of files outside the state's entries.
 *
 * A digest kept from an earlier scan answers while the file's size, mtime, change time and the
 * epoch are the same, so while nothing changes no scan reads the file, after a restart either.
 * But the same stamps do not prove the same bytes. So a kept digest may hold an operation back,
 * and may nominate one, but never sends one that removes or moves something on the server: when
 * such an operation is otherwise ready, every kept digest behind it is read again (`fresh`),
 * and it is decided once more.
 */
export class ScanDigests {
  /** What was read in this scan, a failure included. */
  private readonly read = new Map<string, Promise<string>>()
  /** Paths answered for by a kept digest and not read since. */
  private readonly unread = new Set<string>()
  private epoch: Promise<string> | undefined

  constructor(
    private readonly fs: FileSystem,
    private readonly state: StateStore,
    private readonly opts: {
      /** Use kept digests, and keep new ones. */
      hints: boolean
      /** Leave the state as it is: a kept digest is used, but none is kept. */
      readOnly?: boolean
      hash?: (bytes: Uint8Array) => Promise<string>
      signal?: AbortSignal
    }
  ) {}

  /** Whether any answer, or the one for this path, was a kept digest. */
  kept(path?: string): boolean {
    return path === undefined ? this.unread.size > 0 : this.unread.has(path)
  }
  /** Note a digest the caller took itself, from the file's bytes just now or not. */
  note(path: string, sha: string, fresh: boolean): void {
    if (fresh) this.read.set(path, Promise.resolve(sha))
    else this.unread.add(path)
  }
  /** Throws when the file could not be read or was changed meanwhile, all through the scan. */
  async of(listed: FileInfo, fresh = false): Promise<string> {
    const { path } = listed
    const known = this.read.get(path)
    if (known) return known
    const info = dated(listed)
    if (!fresh && this.opts.hints) {
      const hint = await readScanHint(this.state, info, await this.hintEpoch())
      if (hint !== null) {
        this.unread.add(path)
        return hint
      }
    }
    const now = this.take(info)
    this.read.set(path, now)
    this.unread.delete(path)
    return now
  }
  private hintEpoch(): Promise<string> {
    return (this.epoch ??= scanHintEpoch(this.state))
  }
  private async take(info: FileInfo): Promise<string> {
    const { hash = sha256, hints, readOnly, signal } = this.opts
    // Never the host's index, which may be as old as a kept digest.
    const { sha, size } = await freshFingerprintFile(this.fs, info.path, hash, signal)
    const now = await this.fs.stat(info.path)
    const after = now && dated(now)
    if (size !== info.size || after?.size !== info.size || after.mtime !== info.mtime)
      throw new ChangedDuringScan('file changed during scan')
    if (hints && !readOnly && after.ctime === info.ctime)
      await writeScanHint(this.state, info, await this.hintEpoch(), sha)
    return sha
  }
}

/** As the scan dates a file: a host may report a time before 1970, which the wire has not. */
const dated = (info: FileInfo): FileInfo => (info.mtime < 0 ? { ...info, mtime: 0 } : info)
