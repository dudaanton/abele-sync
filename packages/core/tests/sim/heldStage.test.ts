import { expect, it } from 'vitest'
import {
  applyStaged,
  EngineError,
  ExpectedWrites,
  peerEffectQueue,
  recoverPendingPullWrites,
  recoverPullIntents,
  scan,
  sha256,
  SyncEngine,
  V2EngineClient,
  selectiveDefaults,
  type EngineClient,
} from '../../src/index.js'
import type { ChangeItem } from '@abele/sync-protocol'
import { DurableStateStore } from './durableState.js'
import { MemoryStreamingFS } from './streamingMemoryFs.js'
import { EpochError, SimScheduler } from './scheduler.js'
import { simServer } from './server.js'
import { V2SyncClient } from '@abele/sync-server/tests/helpers/v2SyncClient.js'

it('sends a local deletion through a held in-place stage and cleans up the stage', async () => {
  const scheduler = new SimScheduler(1)
  const server = await simServer(new SimScheduler(1), { memoryDatabase: true })
  const fs = new MemoryStreamingFS(scheduler)
  const state = new DurableStateStore(scheduler)
  const client = new V2EngineClient(server.token, { fetch: server.fetch })
  const engine = new SyncEngine({
    client,
    fs,
    state,
    selective: selectiveDefaults(),
    deleteGuard: false,
  })
  const remote = new V2SyncClient(server.token, server.fetch)
  try {
    const bytes = Buffer.from('tracked bytes')
    const upload = await remote.upload(bytes)
    await remote.commit([{ op: 'create', path: 'a.bin', ...upload, mtime: 1 }])
    await engine.sync()
    const base = (await state.get('a.bin'))!
    const stage = await fs.beginAtomicWrite('a.bin', base.mtime, base)
    await stage.append(0, bytes)
    await stage.seal(base)
    const key = `pull-write:${base.fileId}`
    await state.setMeta(
      key,
      JSON.stringify({
        fileId: base.fileId,
        versionId: 'unpublished-update',
        wirePath: base.wirePath,
        target: base.path,
        from: null,
        base,
        sha: base.sha,
        size: base.size,
        mtime: base.mtime,
        stageId: stage.id,
        heldOrder: 1,
      })
    )
    await fs.remove('a.bin')
    await engine.sync()
    expect((await remote.manifest()).items).toEqual([])
    expect(await fs.stat('a.bin')).toBeNull()
    await engine.sync()
    expect(await state.getMeta(key)).toBeNull()
    expect(fs.stages.size).toBe(0)
  } finally {
    await engine.stop()
    await server.close()
  }
})

it.each([
  ['streaming', 'none'],
  ['streaming', 'source'],
  ['streaming', 'target'],
  ['buffered', 'none'],
  ['buffered', 'source'],
  ['buffered', 'target'],
] as const)('settles a refused %s move (editor save: %s)', async (mode, save) => {
  const scheduler = new SimScheduler(1)
  const fs = new MemoryStreamingFS(scheduler)
  const state = new DurableStateStore(scheduler)
  const base = new Uint8Array([1])
  const bytes = new Uint8Array([2])
  const saved = new Uint8Array([3])
  await fs.writeAtomic('from.bin', base, 1)
  await state.put({
    path: 'from.bin',
    wirePath: 'from.bin',
    fileId: 'f',
    versionId: 'v1',
    sha: await sha256(base),
    size: 1,
    mtime: 1,
  })
  const refuse = async () => {
    expect(await fs.stat('from.bin')).toBeNull()
    if (save === 'source') await fs.writeAtomic('from.bin', saved, 3)
    if (save === 'target') await fs.writeAtomic('to.bin', saved, 3)
  }
  const begin = fs.beginAtomicWrite.bind(fs)
  fs.beginAtomicWrite = async (...args) => {
    const stage = await begin(...args)
    stage.commit = async () => {
      await refuse()
      throw new EngineError('conflict', 'installation refused')
    }
    return stage
  }
  if (mode === 'buffered') {
    const effect = fs.conditionalFile.bind(fs)
    fs.conditionalFile = async (operation) => {
      if (operation.path === 'to.bin' && operation.effect.kind === 'write') {
        await refuse()
        return false
      }
      return effect(operation)
    }
  }
  const client = {
    openVersion: async () => ({
      size: 1,
      read: async () => bytes,
      assertUnchanged: async () => {},
      close: async () => {},
    }),
  } as unknown as EngineClient
  const report = await applyStaged(
    client,
    fs,
    state,
    [
      {
        seq: 2,
        file_id: 'f',
        version_id: 'v2',
        path: 'to.bin',
        prev_path: 'from.bin',
        op: 'move',
        kind: 'attachment',
        sha: await sha256(bytes),
        size: 1,
        mtime: 2,
        actor: { kind: 'system', id: 's', name: 's' },
        at: '',
      },
    ],
    {
      dirty: new Set(),
      expected: new ExpectedWrites(),
      filter: { excluded: () => false },
      prefetchBytes: mode === 'streaming' ? 0 : 1,
      peerPublications: {
        lookup: async () => ({ status: 'none' }),
        withEffectTurn: peerEffectQueue(),
      },
    }
  )
  expect(report.held).toHaveLength(1)
  if (save === 'source') {
    expect(await fs.read('from.bin')).toEqual(saved)
    expect(await fs.read('to.bin')).toEqual(base)
    expect(await state.getMeta('pull-source-recreated:f')).not.toBeNull()
  } else if (save === 'target') {
    expect(await fs.stat('from.bin')).toBeNull()
    expect(await fs.read('to.bin')).toEqual(saved)
    expect(await state.getMeta('pull-write:f')).not.toBeNull()
    const result = await scan(fs, state, { excluded: () => false })
    expect(result.ops.filter((op) => op.op === 'delete')).toEqual([])
    await fs.writeAtomic('from.bin', base, 1)
    await recoverPendingPullWrites(fs, state, ['f'])
    expect(await fs.read('from.bin')).toEqual(base)
    expect(await fs.read('to.bin')).toEqual(saved)
  } else {
    expect(await fs.stat('from.bin')).toBeNull()
    expect(await fs.read('to.bin')).toEqual(base)
    expect(await state.getMeta('pull-write:f')).not.toBeNull()
    await recoverPullIntents(fs, state, ['f'])
    expect((await scan(fs, state, { excluded: () => false })).ops).toEqual([])
    expect(await fs.read('to.bin')).toEqual(base)
    await recoverPullIntents(fs, state, [])
  }
  expect(await state.getMeta('pull-write:f')).toBeNull()
  expect(fs.stages.size).toBe(0)
})

it('retains verified refused bytes and exact intent through every crash and resolves without a download', async () => {
  const bytes = new TextEncoder().encode('incoming'),
    sha = await sha256(bytes)
  const change: ChangeItem = {
    seq: 1,
    file_id: 'f',
    version_id: 'v',
    path: 'a.bin',
    prev_path: null,
    op: 'create',
    kind: 'attachment',
    sha,
    size: bytes.length,
    mtime: 1,
    actor: { kind: 'system', id: 's', name: 's' },
    at: '',
  }
  async function execute(cut?: string) {
    const scheduler = new SimScheduler(182)
    let fs = new MemoryStreamingFS(scheduler),
      state = new DurableStateStore(scheduler)
    let refuse = true,
      opens = 0
    const instrument = () => {
      const begin = fs.beginAtomicWrite.bind(fs),
        reopen = fs.reopenStage.bind(fs)
      const wrap = (stage: Awaited<ReturnType<typeof begin>>) => {
        const commit = stage.commit.bind(stage)
        stage.commit = async (signal) => {
          await scheduler.point('refusal')
          if (refuse) throw new EngineError('conflict', 'local save')
          await commit(signal)
        }
        return stage
      }
      fs.beginAtomicWrite = async (...args) => wrap(await begin(...args))
      fs.reopenStage = async (id) => wrap(await reopen(id))
    }
    instrument()
    const client = {
      openVersion: async () => {
        opens++
        return {
          size: bytes.length,
          read: async (at: number, length: number) => bytes.slice(at, at + length),
          assertUnchanged: async () => {},
          close: async () => {},
        }
      },
    } as unknown as EngineClient
    const run = () =>
      applyStaged(client, fs, state, [change], {
        dirty: new Set(),
        expected: new ExpectedWrites(),
        filter: { excluded: () => false },
        prefetchBytes: 0,
      })
    const start = scheduler.points.length
    scheduler.cut = cut
    try {
      const report = await run()
      expect(report.held).toHaveLength(1)
      expect(fs.stages.size).toBe(1)
      expect([...fs.stages.values()][0]).toMatchObject({ sealed: true, bytes })
      expect(JSON.parse((await state.getMeta('pull-write:f'))!)).toMatchObject({
        versionId: 'v',
        sha,
        target: 'a.bin',
        base: null,
      })
      const before = opens
      await run()
      expect(opens).toBe(before)
      refuse = false
      await run()
      expect(opens).toBe(before)
    } catch (error) {
      if (!(error instanceof EpochError) || !cut) throw error
    }
    const points = scheduler.points.slice(start)
    if (cut) {
      expect(scheduler.epoch, cut).toBe(1)
      scheduler.cut = undefined
      fs = fs.reopen()
      state = state.reopen()
      instrument()
    }
    refuse = false
    // Missing allocation after an intent-only crash is repaired by normal recovery.
    const { recoverPendingPullWrites } = await import('../../src/pullRecovery.js')
    await recoverPendingPullWrites(fs, state, ['f'], client)
    await run()
    expect(fs.snapshot().get('a.bin')).toEqual(bytes)
    expect(await state.byFileId('f')).toMatchObject({ versionId: 'v', sha })
    expect(await state.getMeta('pull-write:f')).toBeNull()
    expect(fs.stages.size).toBe(0)
    return points
  }
  for (const cut of await execute()) await execute(cut)
}, 20000)

it.each([true, false])(
  'keeps a save visible and retains only durably owned bytes (metadata=%s)',
  async (metadata) => {
    const scheduler = new SimScheduler(182),
      fs = new MemoryStreamingFS(scheduler),
      state = new DurableStateStore(scheduler)
    if (!metadata) {
      Object.defineProperty(state, 'getMeta', { value: undefined })
      Object.defineProperty(state, 'setMeta', { value: undefined })
    }
    const bytes = new TextEncoder().encode('incoming'),
      local = new TextEncoder().encode('my edits'),
      sha = await sha256(bytes)
    const begin = fs.beginAtomicWrite.bind(fs)
    fs.beginAtomicWrite = async (...args) => {
      const stage = await begin(...args),
        seal = stage.seal.bind(stage)
      stage.seal = async (identity) => {
        await seal(identity)
        await fs.writeAtomic('a.bin', local, 1)
      }
      return stage
    }
    const client = {
      openVersion: async () => ({
        size: bytes.length,
        read: async (at: number, length: number) => bytes.slice(at, at + length),
        assertUnchanged: async () => {},
        close: async () => {},
      }),
    } as unknown as EngineClient
    const change: ChangeItem = {
      seq: 1,
      file_id: 'f',
      version_id: 'v',
      path: 'a.bin',
      prev_path: null,
      op: 'create',
      kind: 'attachment',
      sha,
      size: bytes.length,
      mtime: 1,
      actor: { kind: 'system', id: 's', name: 's' },
      at: '',
    }
    expect(
      (
        await applyStaged(client, fs, state, [change], {
          dirty: new Set(),
          expected: new ExpectedWrites(),
          filter: { excluded: () => false },
          prefetchBytes: 0,
        })
      ).held
    ).toHaveLength(1)
    const { recoverPendingPullWrites, scan } = await import('../../src/index.js')
    await recoverPendingPullWrites(fs, state, ['f'], client)
    expect(fs.snapshot().get('a.bin')).toEqual(local)
    if (metadata) expect([...fs.stages.values()][0]).toMatchObject({ bytes, sealed: true })
    else expect(fs.stages.size).toBe(0)
    expect((await scan(fs, state, { excluded: () => false })).ops).toMatchObject([
      { op: 'create', path: 'a.bin', sha: await sha256(local) },
    ])
  }
)
