import { expect, it } from 'vitest'
import { peerOwnershipAllowed, type PeerPublications } from '../../src/peerPublications.js'

import {
  ExpectedWrites,
  MemoryFileSystem,
  MemoryStateStore,
  captureRemoval,
  recoverRemovals,
  pull,
  type EngineClient,
  sha256,
} from '../../src/index.js'
import { PushDisk } from '../../src/pushDisk.js'

it('holds a push verdict move when its old name now belongs to a peer replacement', async () => {
  const fs = new MemoryFileSystem()
  const state = new MemoryStateStore()
  const data = new Uint8Array([1])
  const base = {
    path: 'old.bin',
    wirePath: 'old.bin',
    fileId: 'old',
    versionId: 'base',
    sha: await sha256(data),
    size: 1,
    mtime: 1,
  }
  await fs.writeAtomic(base.path, data, 1)
  await state.put(base)
  await state.setCursor(5)
  const disk = new PushDisk(
    fs,
    state,
    {
      expected: new ExpectedWrites(),
      peerPublications: {
        async lookup(key) {
          if (!('path' in key) || key.path !== base.path) return { status: 'none' }
          return {
            status: 'published',
            entry: { ...base, fileId: 'replacement', versionId: 'new' },
            observed: (await fs.stat(base.path))!,
            seq: 4,
            generation: null,
            revision: 'new',
          }
        },
      },
    },
    sha256,
    new Map()
  )
  expect(await disk.place(base, 'target.bin')).toBe(false)
  expect(await fs.read(base.path)).toEqual(data)
  expect(await fs.stat('target.bin')).toBeNull()
  expect(await state.byFileId('old')).toEqual(base)
})

it('does not restore another connection’s unacknowledged removal capture', async () => {
  const fs = new MemoryFileSystem()
  const owner = new MemoryStateStore()
  const other = new MemoryStateStore()
  const bytes = new Uint8Array([9])
  const base = {
    path: 'victim.bin',
    wirePath: 'victim.bin',
    fileId: 'old',
    versionId: 'v1',
    sha: await sha256(bytes),
    size: 1,
    mtime: 1,
  }
  await fs.writeAtomic(base.path, bytes, 1)
  await owner.put(base)
  expect(await captureRemoval(fs, owner, base, async () => true)).toBe(true)
  expect(await fs.stat(base.path)).toBeNull()

  const policy = {
    peerPublications: { lookup: async () => ({ status: 'none' }) as const },
    now: () => 1,
  }
  await recoverRemovals(fs, other, policy)
  expect(await fs.stat(base.path)).toBeNull()
  await recoverRemovals(fs, owner, policy)
  expect(await fs.read(base.path)).toEqual(bytes)
})

it('waits for the displaced identity when a replacement has no departure evidence', async () => {
  const fs = new MemoryFileSystem()
  const state = new MemoryStateStore()
  const bytes = new Uint8Array([9])
  const incoming = new Uint8Array([2])
  const base = {
    path: 'victim.bin',
    wirePath: 'victim.bin',
    fileId: 'old',
    versionId: 'v1',
    sha: await sha256(bytes),
    size: 1,
    mtime: 1,
  }
  await fs.writeAtomic(base.path, bytes, 1)
  await state.put(base)
  await state.setCursor(1)
  const change = {
    seq: 2,
    file_id: 'replacement',
    version_id: 'v2',
    op: 'create',
    path: base.path,
    prev_path: null,
    sha: await sha256(incoming),
    size: 1,
    mtime: 2,
    kind: 'attachment',
    actor: { kind: 'system', id: 'test', name: 'test' },
    at: '',
  }
  const client = {
    changes: async (since: number) => ({
      items: since < 2 ? [change] : [],
      next_since: 2,
      head_seq: 2,
    }),
    getBlob: async () => incoming,
  } as unknown as EngineClient
  const report = await pull(client, fs, state, {
    expected: new ExpectedWrites(),
    dirty: new Set(),
    filter: { excluded: () => false },
    peerPublications: { lookup: async () => ({ status: 'none' }) },
  })
  expect(report.held).toEqual([expect.objectContaining({ file_id: 'replacement' })])
  expect(await state.byFileId('old')).toEqual(base)
  expect(await fs.read(base.path)).toEqual(bytes)
})

it('rechecks ownership after selecting the removal object and before capturing it', async () => {
  const fs = new MemoryFileSystem()
  const state = new MemoryStateStore()
  const bytes = new Uint8Array([9])
  const base = {
    path: 'victim.bin',
    wirePath: 'victim.bin',
    fileId: 'old',
    versionId: 'v1',
    sha: await sha256(bytes),
    size: 1,
    mtime: 1,
  }
  await fs.writeAtomic(base.path, bytes, 1)
  await state.put(base)
  let replaced = false
  const identity = fs.fileIdentity.bind(fs)
  fs.fileIdentity = async (path) => {
    if (path === base.path && !replaced) {
      replaced = true
      await fs.writeAtomic(path, bytes, 1)
    }
    return identity(path)
  }
  const peers: PeerPublications = {
    async lookup() {
      const observed = replaced && (await fs.stat(base.path))
      if (!observed) return { status: 'none' }
      return {
        status: 'published',
        entry: { ...base, fileId: 'other', versionId: 'v2' },
        observed,
        revision: 'v2',
        seq: 2,
        generation: null,
      }
    },
  }
  const owns = () => peerOwnershipAllowed(peers, state, [{ path: base.path }], { row: base })
  expect(
    await captureRemoval(
      fs,
      state,
      base,
      owns,
      undefined,
      undefined,
      base,
      undefined,
      undefined,
      peers
    )
  ).toBe(false)
  expect(await fs.read(base.path)).toEqual(bytes)
})
