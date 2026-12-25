import { expect, it } from 'vitest'
import type { ChangeItem } from '@abele/sync-protocol'
import { currentHeadOwners } from '../../src/pullReconciliation.js'
import {
  applyStaged,
  recoverPullIntents,
  pull,
  MemoryFileSystem,
  MemoryStateStore,
  ExpectedWrites,
  sha256,
  type EngineClient,
  type FileSystem,
  type AtomicStage,
} from '../../src/index.js'

const spellings = [
  { source: 'Name.bin', target: 'name.bin' },
  { source: 'name.bin', target: 'Name.bin' },
]
it.each(
  spellings.flatMap((paths) => ['path key', 'identity'].map((proof) => ({ ...paths, proof })))
)(
  'settles a case-only rename from $source to $target using $proof after a crash',
  async ({ source, target, proof }) => {
    const fs: FileSystem = new MemoryFileSystem({ caseInsensitive: true })
    if (proof === 'identity') fs.pathKey = undefined
    const read = fs.read.bind(fs)
    await fs.writeAtomic(source, new Uint8Array([1]), 1000)
    fs.fingerprint = async (path) => ({
      ...(await fs.stat(path))!,
      sha: await sha256(await read(path)),
      generation: 'host',
    })
    const state = new MemoryStateStore()
    await state.put({
      path: source,
      wirePath: source,
      fileId: 'f',
      versionId: 'old',
      sha: await sha256(new Uint8Array([1])),
      size: 1,
      mtime: 1000,
    })
    const bytes = new Uint8Array([2, 3])
    const identity = { size: bytes.length, sha: await sha256(bytes) }
    let stage!: AtomicStage,
      offset = 0
    const received: number[] = []
    fs.beginAtomicWrite = async (path, mtime) => {
      offset = 0
      received.length = 0
      return (stage = {
        id: 'opaque-host-stage',
        get offset() {
          return offset
        },
        async append(at, chunk) {
          expect(at).toBe(offset)
          received.push(...chunk)
          offset += chunk.length
        },
        async seal(expected) {
          expect(await sha256(new Uint8Array(received))).toBe(expected.sha)
          expect(offset).toBe(expected.size)
        },
        async commit() {
          await fs.writeAtomic(path, new Uint8Array(received), mtime)
        },
        async discard() {},
      })
    }
    fs.reopenStage = async (id) => {
      expect(id).toBe(stage.id)
      return stage
    }
    let crash = true
    const client = {
      async getBlob() {
        throw new Error('whole response forbidden')
      },
      async openVersion() {
        if (crash) throw new Error('crash')
        return {
          size: bytes.length,
          async read(at: number, length: number) {
            return bytes.slice(at, at + length)
          },
          async assertUnchanged() {},
          async close() {},
        }
      },
    } as unknown as EngineClient
    const change: ChangeItem = {
      seq: 1,
      file_id: 'f',
      version_id: 'new',
      path: target,
      prev_path: source,
      op: 'move',
      ...identity,
      mtime: 2000,
      kind: 'attachment',
      actor: { kind: 'system', id: 'test', name: 'test' },
      at: '',
    }
    await expect(
      applyStaged(client, fs, state, [change], {
        filter: { excluded: () => false },
        dirty: new Set(),
        expected: new ExpectedWrites(),
        prefetchBytes: 0,
      })
    ).rejects.toThrow('crash')
    crash = false
    await recoverPullIntents(fs, state, ['f'], client)
    expect(await fs.read(source)).toEqual(new Uint8Array([1]))
    Object.assign(client, {
      state: async () => ({ head_seq: change.seq }),
      manifest: async () => ({ items: [change], next: null, head_seq: change.seq }),
      changes: async () => ({ items: [], next_since: change.seq, head_seq: change.seq }),
    })
    await state.setCursor(change.seq)
    await pull(client, fs, state, {
      filter: { excluded: () => false },
      dirty: new Set(),
      expected: new ExpectedWrites(),
      prefetchBytes: 0,
    })
    expect(await fs.read(target)).toEqual(bytes)
    expect((await state.byFileId('f'))?.path).toBe(target)
    expect(await state.getMeta('pull-write:f')).toBeNull()
    expect(await currentHeadOwners(state)).toEqual(new Map())
  }
)
