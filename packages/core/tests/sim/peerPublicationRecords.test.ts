import { peerEffectQueue } from '../../src/peerEffectQueue.js'
import { expect, it } from 'vitest'
import type { ChangeItem } from '@abele/sync-protocol'
import {
  ExpectedWrites,
  MemoryFileSystem,
  MemoryStateStore,
  pull,
  recoverPendingPullWrites,
  sha256,
  type EngineClient,
  type StateStore,
} from '../../src/index.js'
import {
  PeerBaselines,
  peerOwnershipAllowed,
  type PeerPublications,
  type PeerPublicationRecord,
} from '../../src/peerPublications.js'
import { recordPull } from '../../src/pullHistory.js'
import { lookupPublication, savePublication } from './peerHost.js'
import { DurableStateStore } from './durableState.js'
import { MemoryStreamingFS } from './streamingMemoryFs.js'
import { VerdictRecorder } from '../../src/pushRecord.js'
import type { PushReport } from '../../src/pusher.js'
import type { PushDisk } from '../../src/pushDisk.js'
import type { Verdicts } from '../../src/pushVerdicts.js'
import { SimScheduler } from './scheduler.js'

it('keeps a wider connection placement when the same move removes the narrow placement', async () => {
  const fs = new MemoryFileSystem()
  const state = new MemoryStateStore()
  const peer = new MemoryStateStore()
  const bytes = new Uint8Array([1])
  const old = {
    fileId: 'f',
    path: 'old.bin',
    wirePath: 'old.bin',
    versionId: 'v1',
    sha: await sha256(bytes),
    size: bytes.length,
    mtime: 1,
  }
  await state.put(old)
  await recordPull(state, { file_id: 'f', version_id: 'v1', seq: 1 })
  await savePublication(fs, peer, {
    status: 'removed',
    fileId: 'f',
    path: old.path,
    wirePath: old.wirePath,
    versionId: 'departure:v1',
    seq: 2,
    generation: null,
  })
  const moved = { ...old, path: 'new.bin', wirePath: 'new.bin', versionId: 'v2' }
  await fs.writeAtomic(moved.path, bytes, 1)
  await state.delete(old.path)
  await state.put(moved)
  await recordPull(state, { file_id: 'f', version_id: moved.versionId, seq: 2 })
  await state.setCursor(2)
  const port = {
    lookup: (key: Parameters<typeof lookupPublication>[2]) => lookupPublication(fs, peer, key),
  }
  await new PeerBaselines(port, fs, state, { excluded: () => false }).reconcile({ fileId: 'f' })
  expect(await state.byFileId('f')).toEqual(moved)
  expect(await peerOwnershipAllowed(port, state, [{ fileId: 'f' }])).toBe(true)
})

it('allows a later placement to pass an absent older peer publication', async () => {
  const fs = new MemoryFileSystem()
  const state = new MemoryStateStore()
  const peer = new MemoryStateStore()
  const bytes = new Uint8Array([1])
  const old = {
    fileId: 'f',
    path: 'old.bin',
    wirePath: 'old.bin',
    versionId: 'v1',
    sha: await sha256(bytes),
    size: bytes.length,
    mtime: 1,
  }
  await fs.writeAtomic(old.path, bytes, old.mtime)
  await savePublication(fs, peer, {
    status: 'published',
    entry: old,
    seq: 1,
    generation: null,
  })
  const current = { ...old, path: 'new.bin', wirePath: 'new.bin', versionId: 'v2' }
  await fs.move(old.path, current.path)
  await state.put(current)
  await recordPull(state, { file_id: old.fileId, version_id: current.versionId, seq: 2 })
  const port = {
    lookup: (key: Parameters<PeerPublications['lookup']>[0]) => lookupPublication(fs, peer, key),
  }
  const key = { fileId: old.fileId }
  expect(await port.lookup(key)).toMatchObject({ status: 'published', observed: null })
  const peers = new PeerBaselines(port, fs, state, { excluded: () => false })
  await peers.reconcile(key)
  expect(peers.blocks({ file_id: old.fileId, path: current.path, prev_path: old.path })).toBe(false)
  expect(await peerOwnershipAllowed(port, state, [key], { row: current })).toBe(true)
})

it.each(['install', 'remove'])('restarts a rolled-back %s publication', async (cut) => {
  const scheduler = new SimScheduler(1)
  let fs = new MemoryStreamingFS(scheduler)
  let state = new DurableStateStore(scheduler)
  const bytes = new Uint8Array([1])
  const file = {
    file_id: 'f',
    version_id: 'v1',
    path: 'a.bin',
    sha: await sha256(bytes),
    size: 1,
    mtime: 1,
    seq: 1,
    kind: 'attachment' as const,
  }
  const gone: ChangeItem = {
    ...file,
    seq: 2,
    version_id: 'v2',
    op: 'delete',
    prev_path: null,
    sha: null,
    size: null,
    mtime: null,
    actor: { kind: 'system', id: 'test', name: 'test' },
    at: '',
  }
  let deleting = false
  let abortRecord = false
  const client = {
    manifest: async () => ({ items: [file], head_seq: 1, next: null }),
    changes: async (since: number) => ({
      items: deleting && since < 2 ? [gone] : [],
      next_since: deleting ? 2 : 1,
      head_seq: deleting ? 2 : 1,
    }),
    getBlob: async () => bytes,
  } as unknown as EngineClient
  const makePort = (): PeerPublications => ({
    withEffectTurn: peerEffectQueue(),
    lookup: async () => ({ status: 'none' }),
    record: async (tx: StateStore, publication: PeerPublicationRecord) => {
      await tx.setMeta!('host-publication:f', JSON.stringify(publication))
      if (abortRecord) throw new Error('publication transaction interrupted')
    },
  })
  const sync = () =>
    pull(client, fs, state, {
      filter: { excluded: () => false },
      expected: new ExpectedWrites(),
      dirty: new Set(),
      peerPublications: makePort(),
      onApplied: () => {
        throw new Error('simulated lost notification')
      },
    })
  const restart = () => {
    scheduler.crash()
    fs = fs.reopen()
    state = state.reopen()
  }
  const record = async () => JSON.parse((await state.getMeta('host-publication:f')) ?? 'null')
  if (cut === 'install') {
    abortRecord = true
    await expect(sync()).rejects.toThrow('publication transaction interrupted')
    restart()
    expect(await record()).toBeNull()
    expect(await state.byFileId('f')).toBeNull()
    expect(await state.getMeta('pull-write:f')).not.toBeNull()
    abortRecord = false
    await recoverPendingPullWrites(fs, state, ['f'], client, { peerPublications: makePort() })
  } else await sync()
  restart()
  expect(await record()).toMatchObject({
    status: 'published',
    entry: { fileId: 'f', versionId: 'v1', path: 'a.bin', sha: file.sha },
    seq: 1,
  })
  deleting = true
  if (cut === 'remove') {
    abortRecord = true
    await expect(sync()).rejects.toThrow('publication transaction interrupted')
    restart()
    expect(await record()).toMatchObject({ status: 'published', seq: 1 })
    expect(await state.byFileId('f')).not.toBeNull()
    abortRecord = false
  }
  await sync()
  restart()
  expect(await record()).toMatchObject({
    status: 'removed',
    fileId: 'f',
    versionId: 'v2',
    path: 'a.bin',
    seq: 2,
  })
  expect(await state.byFileId('f')).toBeNull()
})

it.each(['both deleted', 'push replacement'])(
  'publishes the departed identity even when %s',
  async (scenario) => {
    const fs = new MemoryFileSystem()
    const state = new MemoryStateStore()
    const data = new Uint8Array([1])
    const base = {
      path: 'a.bin',
      wirePath: 'a.bin',
      fileId: 'old',
      versionId: 'v1',
      sha: await sha256(data),
      size: 1,
      mtime: 1,
    }
    await state.put(base)
    await state.setCursor(1)
    const change: ChangeItem = {
      file_id: 'old',
      path: 'a.bin',
      seq: 2,
      version_id: 'v2',
      op: 'delete',
      prev_path: null,
      sha: null,
      size: null,
      mtime: null,
      kind: 'attachment',
      actor: { kind: 'system', id: 'test', name: 'test' },
      at: '',
    }
    const peers: PeerPublications = {
      withEffectTurn: peerEffectQueue(),
      lookup: async () => ({ status: 'none' }),
      async record(tx, publication) {
        await tx.setMeta!('host-publication:old', JSON.stringify(publication))
      },
    }
    if (scenario === 'both deleted') {
      const client = {
        changes: async () => ({ items: [change], next_since: 2, head_seq: 2 }),
      } as unknown as EngineClient
      const paths = new Set([base.path])
      await pull(client, fs, state, {
        expected: new ExpectedWrites(),
        dirty: paths,
        noted: paths,
        filter: { excluded: () => false },
        peerPublications: peers,
      })
    } else {
      await fs.writeAtomic(base.path, data, 1)
      await state.transaction(async (tx) => {
        const recorder = new VerdictRecorder(
          fs,
          tx,
          { expected: new ExpectedWrites(), peerPublications: peers },
          { applied: 0 } as PushReport,
          sha256,
          new Map(),
          {} as PushDisk
        )
        await recorder.take(
          { op: 'delete', file_id: 'old', base_version_id: 'v1' },
          {
            status: 'applied',
            file_id: 'old',
            version_id: 'v2',
            seq: 2,
            path: 'a.bin',
            sha: null,
            size: 0,
            mtime: 2,
          },
          0,
          { bad: new Map() } as unknown as Verdicts
        )
      })
      expect(await fs.read(base.path)).toEqual(data)
    }
    expect(await state.byFileId('old')).toBeNull()
    expect(JSON.parse((await state.getMeta('host-publication:old')) ?? 'null')).toMatchObject({
      status: 'removed',
      fileId: 'old',
      path: 'a.bin',
      seq: 2,
      versionId: 'v2',
    })
  }
)
