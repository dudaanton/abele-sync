import { expect, it } from 'vitest'
import type { ChangeItem } from '@abele/sync-protocol'
import {
  ExpectedWrites,
  MemoryStateStore,
  pull,
  recoverPendingPullWrites,
  sha256,
  type EngineClient,
} from '../../src/index.js'
import type { PeerPublications } from '../../src/peerPublications.js'
import { MemoryStreamingFS } from './streamingMemoryFs.js'
import { SimScheduler } from './scheduler.js'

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

it('defers recovery when the source ownership is unavailable', async () => {
  const fs = new MemoryStreamingFS(new SimScheduler(1))
  const state = new MemoryStateStore()
  const base = await row()
  await fs.writeAtomic(base.path, bytes, 1)
  await state.put(base)
  const stage = await fs.beginAtomicWrite('y.bin', 1, base)
  await stage.append(0, bytes)
  await stage.seal(base)
  const raw = JSON.stringify({
    fileId: 'f',
    seq: 2,
    versionId: 'v2',
    wirePath: 'y.bin',
    target: 'y.bin',
    from: 'x.bin',
    base,
    sha: base.sha,
    size: 1,
    mtime: 1,
    stageId: stage.id,
  })
  await state.setMeta('pull-write:f', raw)
  const peerPublications: PeerPublications = {
    lookup: async (key) => ({
      status: 'path' in key && key.path === 'x.bin' ? 'unavailable' : 'none',
    }),
  }
  const opts = { peerPublications }
  const report = await recoverPendingPullWrites(
    fs,
    state,
    ['f'],
    {
      getBlob: async () => bytes,
      openVersion: async () => {
        throw new Error('sealed stage')
      },
    },
    opts
  )
  expect(report.held).toEqual([expect.objectContaining({ file_id: 'f' })])
  expect(await fs.read('x.bin')).toEqual(bytes)
  expect(await fs.stat('y.bin')).toBeNull()
  expect(await state.getMeta('pull-write:f')).toBe(raw)
  expect(fs.stages.has(stage.id)).toBe(true)
})

it('retains a moved source and its intent when the host cannot prove the relocation', async () => {
  const fs = new MemoryStreamingFS(new SimScheduler(1))
  const state = new MemoryStateStore()
  const base = await row()
  await state.put(base)
  await state.setCursor(1)
  const raw = JSON.stringify({
    fileId: base.fileId,
    seq: 2,
    versionId: 'v2',
    wirePath: 'temporary.bin',
    target: 'temporary.bin',
    from: base.path,
    base,
    sha: base.sha,
    size: base.size,
    mtime: base.mtime,
  })
  await state.setMeta('pull-write:f', raw)
  await fs.writeAtomic('temporary.bin', bytes, 1)
  const peerPublications: PeerPublications = { lookup: async () => ({ status: 'none' }) }
  const final: ChangeItem = {
    file_id: base.fileId,
    seq: 3,
    version_id: 'v3',
    path: 'destination.bin',
    prev_path: 'temporary.bin',
    op: 'move',
    sha: base.sha,
    size: base.size,
    mtime: base.mtime,
    actor: { kind: 'system', id: 'test', name: 'test' },
    kind: 'attachment',
    at: '',
  }
  const client = {
    changes: async () => ({ items: [final], next_since: 3, head_seq: 3 }),
    getBlob: async () => {
      throw new Error('an ambiguous move needs ownership evidence')
    },
  } as unknown as EngineClient
  await expect(
    recoverPendingPullWrites(fs, state, ['f'], client, { peerPublications })
  ).rejects.toThrow('recovery-required')
  const result = await pull(client, fs, state, {
    peerPublications,
    filter: { excluded: () => false },
    expected: new ExpectedWrites(),
    dirty: new Set(),
  })
  expect(result.held).toEqual([final])
  expect(await state.getMeta('pull-write:f')).toBe(raw)
  expect(await state.byFileId('f')).toEqual(base)
  expect(await fs.read('temporary.bin')).toEqual(bytes)
  expect(await fs.stat('destination.bin')).toBeNull()
})

it.each([1, 2])('keeps a recreated source with byte %s after a completed move', async (byte) => {
  const fs = new MemoryStreamingFS(new SimScheduler(1))
  const state = new MemoryStateStore()
  const base = await row()
  await fs.writeAtomic(base.path, bytes, 1)
  await state.put(base)
  const sourceIdentity = await fs.fileIdentity(base.path)
  await state.setMeta(
    'pull-write:f',
    JSON.stringify({
      fileId: base.fileId,
      seq: 2,
      versionId: 'v2',
      wirePath: 'y.bin',
      target: 'y.bin',
      from: base.path,
      base,
      sha: base.sha,
      size: 1,
      mtime: 1,
      sourceIdentity,
    })
  )
  await fs.move(base.path, 'y.bin')
  const recreated = new Uint8Array([byte])
  await fs.writeAtomic(base.path, recreated, 1)
  await recoverPendingPullWrites(
    fs,
    state,
    ['f'],
    { getBlob: async () => bytes },
    {
      peerPublications: { lookup: async () => ({ status: 'none' }) },
    }
  )
  expect(await fs.read(base.path)).toEqual(recreated)
  expect(await fs.read('y.bin')).toEqual(bytes)
  expect(await state.byFileId('f')).toMatchObject({ path: 'y.bin', versionId: 'v2' })
})

it('retires both unwritten buffered creates despite competing intents', async () => {
  const fs = new MemoryStreamingFS(new SimScheduler(1))
  const states = [new MemoryStateStore(), new MemoryStateStore()]
  const key = 'pull-write:f'
  const sha = await sha256(bytes)
  await Promise.all(
    states.map((state, index) =>
      state.setMeta(
        key,
        JSON.stringify({
          fileId: 'f',
          seq: 2,
          versionId: 'v2',
          wirePath: 'y.bin',
          target: 'y.bin',
          from: null,
          base: null,
          sha,
          size: 1,
          mtime: 1,
          receiptId: `receipt-${index}`,
        })
      )
    )
  )
  await Promise.all(
    states.map(async (state, index) => {
      const report = await recoverPendingPullWrites(fs, state, ['f'], undefined, {
        peerPublications: {
          lookup: async () => ({
            status: (await states[1 - index]!.getMeta(key)) ? 'unavailable' : 'none',
          }),
        },
      })
      expect(report.held).toEqual([])
      expect(await state.getMeta(key)).toBeNull()
    })
  )
  expect(await fs.stat('y.bin')).toBeNull()
})

it('adopts a peer placement over an unpublished buffered download', async () => {
  const fs = new MemoryStreamingFS(new SimScheduler(1))
  const state = new MemoryStateStore()
  const base = await row()
  const entry = { ...base, versionId: 'v2' }
  await state.put(base)
  await fs.writeAtomic(base.path, bytes, 1)
  await state.setMeta(
    'pull-write:f',
    JSON.stringify({
      fileId: 'f',
      seq: 2,
      versionId: 'v2',
      wirePath: base.path,
      target: base.path,
      from: null,
      base,
      sha: base.sha,
      size: 1,
      mtime: 1,
      receiptId: 'unwritten',
    })
  )
  const observed = (await fs.stat(base.path))!
  const { PeerBaselines } = await import('../../src/peerPublications.js')
  const peers = new PeerBaselines(
    {
      lookup: async () => ({
        status: 'published',
        entry,
        observed,
        seq: 2,
        generation: null,
        revision: 'peer',
      }),
    },
    fs,
    state,
    { excluded: () => false }
  )
  await peers.reconcile({ fileId: 'f' })
  expect(await state.byFileId('f')).toEqual(entry)
  expect(await state.getMeta('pull-write:f')).toBeNull()
})
