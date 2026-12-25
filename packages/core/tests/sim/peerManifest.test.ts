import { peerEffectQueue } from '../../src/peerEffectQueue.js'
import { expect, it } from 'vitest'
import { PeerBaselines, type PeerPublications } from '../../src/peerPublications.js'

import {
  ExpectedWrites,
  MemoryFileSystem,
  MemoryStateStore,
  pull,
  sha256,
  type EngineClient,
} from '../../src/index.js'

const bytes = new Uint8Array([1])
const row = async () => ({
  path: 'x.bin',
  wirePath: 'x.bin',
  fileId: 'f',
  versionId: 'v1',
  sha: await sha256(bytes),
  size: 1,
  mtime: 1,
})

it.each(['unavailable', 'published'] as const)(
  'keeps an equal-byte replacement during manifest recheck (%s)',
  async (status) => {
    const fs = new MemoryFileSystem()
    const state = new MemoryStateStore()
    await fs.writeAtomic('x.bin', bytes, 1)
    const old = await row()
    await state.put(old)
    const client = {
      manifest: async () => ({ items: [], head_seq: 2, next: null }),
      changes: async () => ({ items: [], next_since: 2, head_seq: 2 }),
    } as unknown as EngineClient
    const report = await pull(client, fs, state, {
      expected: new ExpectedWrites(),
      dirty: new Set(),
      filter: { excluded: () => false },
      recheck: new Set(['f']),
      peerPublications: {
        withEffectTurn: peerEffectQueue(),
        async lookup(key) {
          if (status === 'unavailable') return { status }
          if ('fileId' in key && key.fileId !== 'replacement') return { status: 'none' }
          return {
            status,
            entry: {
              ...old,
              fileId: 'replacement',
              versionId: 'peer',
              sha: await sha256(new Uint8Array([2])),
              mtime: 2,
            },
            observed: (await fs.stat('x.bin'))!,
            seq: 1,
            generation: null,
            revision: 'peer',
          }
        },
      },
    })
    expect(await fs.stat('x.bin')).not.toBeNull()
    expect(report.held).toEqual([expect.objectContaining({ file_id: 'f' })])
  }
)

it('uses an older tombstone to separate a replacement that now owns its path', async () => {
  const fs = new MemoryFileSystem()
  const state = new MemoryStateStore()
  const old = await row()
  const replacement = { ...old, fileId: 'replacement', versionId: 'new' }
  await fs.writeAtomic(old.path, bytes, 1)
  await state.put(old)
  await state.setCursor(6)
  const peers: PeerPublications = {
    withEffectTurn: peerEffectQueue(),
    async lookup(key) {
      if ('fileId' in key && key.fileId === old.fileId)
        return {
          status: 'removed',
          fileId: old.fileId,
          versionId: 'deleted',
          seq: 4,
          path: old.path,
          wirePath: old.wirePath,
          generation: null,
          revision: 'd',
        }
      return {
        status: 'published',
        entry: replacement,
        observed: (await fs.stat(old.path))!,
        seq: 5,
        generation: null,
        revision: 'r',
      }
    },
  }
  await new PeerBaselines(peers, fs, state, { excluded: () => false }).reconcile({ path: old.path })
  expect(await state.byFileId(old.fileId)).toBeNull()
  expect(await state.byFileId(replacement.fileId)).toEqual(replacement)
})

it.each([1, 2])(
  'retires a tombstone without touching a local recreation with byte %s',
  async (byte) => {
    const fs = new MemoryFileSystem()
    const state = new MemoryStateStore()
    const old = await row()
    const recreated = new Uint8Array([byte])
    await fs.writeAtomic(old.path, recreated, 1)
    await state.put(old)
    const port: PeerPublications = {
      withEffectTurn: peerEffectQueue(),
      async lookup(key) {
        if ('path' in key) return { status: 'none' }
        return {
          status: 'removed',
          fileId: old.fileId,
          versionId: 'deleted',
          seq: 2,
          path: old.path,
          wirePath: old.wirePath,
          generation: null,
          revision: 'd',
        }
      },
    }
    await new PeerBaselines(port, fs, state, { excluded: () => false }).reconcile({
      fileId: old.fileId,
    })
    expect(await state.byFileId(old.fileId)).toBeNull()
    expect(await fs.read(old.path)).toEqual(recreated)
  }
)

it('leaves no synthetic history when rechecking a missing manifest member without peers', async () => {
  const fs = new MemoryFileSystem()
  const state = new MemoryStateStore()
  await fs.writeAtomic('x.bin', bytes, 1)
  const base = await row()
  await state.put(base)
  const client = {
    manifest: async () => ({ items: [], head_seq: 2, next: null }),
    changes: async () => ({ items: [], next_since: 2, head_seq: 2 }),
  } as unknown as EngineClient
  await pull(client, fs, state, {
    expected: new ExpectedWrites(),
    dirty: new Set(),
    filter: { excluded: () => false },
    recheck: new Set(['f']),
  })
  expect(await state.byFileId('f')).toBeNull()
  const rows = []
  for await (const entry of state.all()) rows.push(entry)
  expect(rows).toEqual([])
  expect(await state.getCursor()).toBe(2)
  expect(await state.getJournal()).toBeNull()
  const metadata = Object.fromEntries(
    await Promise.all(state.metadataKeys('').map(async (key) => [key, await state.getMeta(key)]))
  )
  // The legacy recheck left the buffered base and the committed removal
  // decision. The decision ID is generated by the removal capture.
  const [decisionKey] = state.metadataKeys('removal-decision:')
  const id = decisionKey!.slice('removal-decision:'.length)
  expect(metadata).toEqual({
    'pull-base:x.bin': JSON.stringify({ base }),
    [decisionKey!]: JSON.stringify({ id, base, committed: true }),
  })
})
