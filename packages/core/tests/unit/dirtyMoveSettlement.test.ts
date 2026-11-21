import { expect, it } from 'vitest'
import type { ChangeItem } from '@abele/sync-protocol'
import {
  ExpectedWrites,
  MemoryFileSystem,
  MemoryStateStore,
  pull,
  sha256,
} from '../../src/index.js'
import { PullPlacer } from '../../src/pullPlace.js'
import type { EngineClient } from '../../src/engineClient.js'

it('places a remote move beside an edited source and preserves the unsent edit', async () => {
  const fs = new MemoryFileSystem()
  const state = new MemoryStateStore()
  const old = new TextEncoder().encode('old bytes')
  const edited = new TextEncoder().encode('new user bytes')
  const sha = await sha256(old)
  const base = {
    path: 'f7.md',
    wirePath: 'f7.md',
    fileId: 'file',
    versionId: 'v1',
    sha,
    size: old.length,
    mtime: 1,
  }
  await state.put(base)
  await fs.writeAtomic(base.path, edited, 2)
  const change: ChangeItem = {
    seq: 2,
    file_id: base.fileId,
    version_id: 'v2',
    path: 'm19.md',
    prev_path: base.path,
    op: 'move',
    sha,
    size: old.length,
    mtime: 1,
    kind: 'note',
    actor: { kind: 'key', id: 'other', name: 'other' },
    at: '',
  }
  const client = { getBlob: async () => old } as unknown as EngineClient
  const placer = new PullPlacer(
    client,
    fs,
    state,
    {
      dirty: new Set([base.wirePath]),
      expected: new ExpectedWrites(),
      filter: { excluded: () => false },
    },
    sha256
  )
  expect(await placer.place(change, sha, base, new Map(), new Map([[sha, base]]))).toBe(true)
  expect(await fs.read(base.path)).toEqual(edited)
  expect(await fs.read(change.path)).toEqual(old)
  expect((await state.byFileId(base.fileId))?.path).toBe(change.path)
})

it('settles a tracked dirty move through public pull without losing the edit', async () => {
  const fs = new MemoryFileSystem()
  const state = new MemoryStateStore()
  const old = new TextEncoder().encode('old bytes')
  const edited = new TextEncoder().encode('new user bytes')
  const sha = await sha256(old)
  const base = {
    path: 'f7.md',
    wirePath: 'f7.md',
    fileId: 'file',
    versionId: 'v1',
    sha,
    size: old.length,
    mtime: 1,
  }
  await state.put(base)
  await state.setCursor(1)
  await fs.writeAtomic(base.path, edited, 2)
  const change: ChangeItem = {
    seq: 2,
    file_id: base.fileId,
    version_id: 'v2',
    path: 'm19.md',
    prev_path: base.path,
    op: 'move',
    sha,
    size: old.length,
    mtime: 1,
    kind: 'note',
    actor: { kind: 'key', id: 'other', name: 'other' },
    at: '',
  }
  const client = {
    changes: async () => ({ items: [change], head_seq: 2, next_since: 2 }),
    manifest: async () => ({ items: [], head_seq: 2, next: null, generation: 'g' }),
    getBlob: async () => old,
  } as unknown as EngineClient
  await pull(client, fs, state, {
    dirty: new Set([base.wirePath]),
    noted: new Set(),
    filter: { excluded: () => false },
    expected: new ExpectedWrites(),
  })
  expect(await state.getCursor()).toBe(2)
  expect(await fs.read(base.path)).toEqual(edited)
  expect(await fs.read(change.path)).toEqual(old)
  expect((await state.byFileId(base.fileId))?.path).toBe(change.path)
})
