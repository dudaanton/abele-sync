import type { CommitOp } from '@abele/sync-protocol'
import { shaIndex } from './apply.js'
import type { FileSystem } from './fs.js'
import type { ScanResult } from './scanner.js'
import type { StateStore } from './state.js'
import type { ChunkSource } from './streaming.js'
import { LocalPaths, resolveLocalFile } from './localPaths.js'
import { scanHintKey } from './scanHints.js'
import { ScanWork, scanScheduling } from './scanWork.js'

/**
 * Where an upload finds the bytes it wants on this disk: where the scan found each sha, or, for
 * a journal replayed with no scan, where its ops and the state say each one should be.
 */

/** The bytes an upload wants, from this disk: null when this device cannot find them. */
export interface Sources {
  invalidate?(sha: string): Promise<void>
  open?(sha: string): Promise<ChunkSource | null>
  bytes(sha: string): Promise<Uint8Array | null>
}

/** Where the scan found each sha. The scan hashed those very bytes, so it is the best index. */
export function sourcesFromScan(fs: FileSystem, scan: ScanResult, state?: StateStore): Sources {
  const paths = new Map<string, string>()
  const bySha = new Map<string, string[]>()
  const work = new ScanWork(scanScheduling(state ?? fs))
  const source = sourcesAt(fs, paths)
  let indexing: Promise<void> | undefined
  const ready = () =>
    (indexing ??= (async () => {
      for (const [wirePath, sha] of scan.hashes) {
        const checkpoint = work.step()
        if (checkpoint) await checkpoint
        const path = scan.diskPaths.get(wirePath) ?? wirePath
        if (!paths.has(sha)) paths.set(sha, path)
        const bucket = bySha.get(sha)
        if (bucket) bucket.push(path)
        else bySha.set(sha, [path])
      }
    })())
  return {
    ...(source.open
      ? {
          open: async (sha: string) => {
            await ready()
            return source.open!(sha)
          },
        }
      : {}),
    bytes: async (sha) => {
      await ready()
      return source.bytes(sha)
    },
    invalidate: async (sha) => {
      await ready()
      for (const path of bySha.get(sha) ?? []) {
        const checkpoint = work.step()
        if (checkpoint) await checkpoint
        await state?.setMeta?.(scanHintKey(path), null)
      }
    },
  }
}

/**
 * Where a journal's ops say each sha should be: a create names its own path, and anything
 * else names a file the state knows — at the path a move in the same batch gave it, if one
 * did. A sha no op accounts for is looked for among the files already synced.
 */
export async function sourcesFromOps(
  fs: FileSystem,
  state: StateStore,
  ops: CommitOp[]
): Promise<Sources> {
  const work = new ScanWork(scanScheduling(state))
  const moved = new Map<string, string>()
  for (const op of ops) {
    const checkpoint = work.step()
    if (checkpoint) await checkpoint
    if (op.op === 'move') moved.set(op.file_id, op.to_path)
  }

  const paths = new Map<string, string>()
  for (const op of ops) {
    const checkpoint = work.step()
    if (checkpoint) await checkpoint
    if (!('sha' in op) || paths.has(op.sha)) continue
    if (op.op === 'create') {
      paths.set(op.sha, op.path)
      continue
    }
    const at = moved.get(op.file_id) ?? (await state.byFileId(op.file_id))?.path
    if (at !== undefined) paths.set(op.sha, at)
  }
  for (const [sha, entry] of await shaIndex(state)) {
    await work.step()
    if (!paths.has(sha)) paths.set(sha, entry.path)
  }
  const inventory = await LocalPaths.read(fs, state)
  for (const [sha, local] of paths) {
    await work.step()
    paths.set(sha, await resolveLocalFile(fs, state, local.normalize('NFC'), local, inventory))
  }
  return sourcesAt(fs, paths)
}

/**
 * The bytes at the path a sha was found under. They are not hashed again on the way out:
 * the server refuses anything that does not hash to the name it was sent under, and
 * `upload` treats that refusal as a file that has changed since the scan.
 */
const sourcesAt = (fs: FileSystem, paths: Map<string, string>): Sources => ({
  ...(fs.openRead === undefined
    ? {}
    : {
        open: async (sha: string) => {
          const path = paths.get(sha)
          if (path === undefined) return null
          if ((await fs.stat(path)) === null) return null
          return fs.openRead!(path)
        },
      }),
  bytes: async (sha) => {
    const path = paths.get(sha)
    if (path === undefined) return null
    if ((await fs.stat(path)) === null) return null
    return fs.read(path)
  },
})
