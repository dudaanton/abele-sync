import { MemoryStreamingFS } from './streamingMemoryFs.js'
import { lookupPublication, savePublication } from './peerHost.js'
import { peerEffectQueue } from '../../src/peerEffectQueue.js'
import { expect, it } from 'vitest'
import { V2SyncClient } from '@abele/sync-server/tests/helpers/v2SyncClient.js'
import {
  type EngineClient,
  ExpectedWrites,
  MemoryFileSystem,
  push,
  scan,
  sha256,
  MemoryStateStore,
  SyncEngine,
  V2EngineClient,
  selectiveDefaults,
} from '../../src/index.js'
import { SimScheduler } from './scheduler.js'
import { simServer } from './server.js'

it('sends an unrelated same-stamp edit while peer evidence stays unavailable', async () => {
  const server = await simServer(new SimScheduler(2), { memoryDatabase: true })
  const remote = new V2SyncClient(server.token, server.fetch)
  const fs = new MemoryFileSystem()
  const state = new MemoryStateStore()
  let unavailable = false
  const engine = new SyncEngine({
    client: new V2EngineClient(server.token, { fetch: server.fetch }),
    fs,
    state,
    selective: selectiveDefaults(),
    deleteGuard: false,
    peerPublications: {
      withEffectTurn: peerEffectQueue(),
      lookup: async (key) => ({
        status: unavailable && 'path' in key && key.path === 'a.bin' ? 'unavailable' : 'none',
      }),
    },
  })
  try {
    await remote.create('a.bin', 'aaa')
    const original = await remote.create('b.bin', 'bbb')
    if (original.status !== 'applied') throw new Error('test create failed')
    await engine.sync()
    const before = (await fs.stat('b.bin'))!
    await fs.writeAtomic('b.bin', new TextEncoder().encode('ccc'), before.mtime)
    unavailable = true
    await engine.sync()
    expect(await remote.content(original.file_id)).toEqual(Buffer.from('ccc'))
  } finally {
    await engine.stop()
    await server.close()
  }
})

it('checks the file again before journaling a peer scan delete', async () => {
  const fs = new MemoryFileSystem()
  const state = new MemoryStateStore()
  const bytes = new Uint8Array([1])
  const row = {
    path: 'file.bin',
    wirePath: 'file.bin',
    fileId: 'file',
    versionId: 'version',
    sha: await sha256(bytes),
    size: bytes.length,
    mtime: 1,
  }
  await state.put(row)
  const filter = { excluded: () => false }
  const found = await scan(fs, state, filter)
  expect(found.ops).toEqual([{ op: 'delete', file_id: row.fileId, base_version_id: row.versionId }])
  const withEffectTurn = peerEffectQueue()
  await withEffectTurn(() => fs.writeAtomic(row.path, bytes, row.mtime))
  const report = await push(
    {
      getBlob: async () => {
        throw new Error('unexpected download')
      },
      commitRaw: async () => {
        throw new Error('unexpected delete')
      },
    } as unknown as EngineClient,
    fs,
    state,
    found,
    {
      expected: new ExpectedWrites(),
      filter,
      peerPublications: { withEffectTurn, lookup: async () => ({ status: 'none' }) },
    }
  )
  expect(report.kept).toContain(row.wirePath)
  expect(await state.getJournal()).toBeNull()
  expect(await state.byFileId(row.fileId)).toEqual(row)
  expect(await fs.read(row.path)).toEqual(bytes)
})

it('refreshes the final inventory when a peer moves a file and fills its old path', async () => {
  const server = await simServer(new SimScheduler(3), { memoryDatabase: true })
  const remote = new V2SyncClient(server.token, server.fetch)
  const fs = new MemoryFileSystem()
  const states = [new MemoryStateStore(), new MemoryStateStore()]
  const clients = states.map(() => new V2EngineClient(server.token, { fetch: server.fetch }))
  const withEffectTurn = peerEffectQueue()
  const engines = states.map(
    (state, index) =>
      new SyncEngine({
        client: clients[index]!,
        fs,
        state,
        selective: selectiveDefaults(),
        deleteGuard: false,
        peerPublications: {
          withEffectTurn,
          lookup: (key) => lookupPublication(fs, states[1 - index]!, key, true),
          record: (tx, row) => savePublication(fs, tx, row),
        },
      })
  )
  const [publisher, consumer] = engines
  try {
    const original = await remote.create('a.bin', 'original')
    if (original.status !== 'applied') throw new Error('test create failed')
    await publisher!.sync()
    await consumer!.sync()

    const client = clients[1]!
    const scanLocal = client.scanLocal.bind(client)
    client.scanLocal = async (...args) => {
      client.scanLocal = scanLocal
      const moved = await remote.commit([
        {
          op: 'move',
          file_id: original.file_id,
          base_version_id: original.version_id,
          to_path: 'b.bin',
        },
      ])
      expect(moved.results[0]?.status).toBe('applied')
      expect((await remote.create('a.bin', 'replacement')).status).toBe('applied')
      await publisher!.sync()
      await scanLocal(...args)
    }
    const report = await consumer!.sync()
    expect(report.push.kept).toEqual([])
    expect(report.push.committed).toBeNull()
    expect(await states[1]!.byFileId(original.file_id)).toMatchObject({ path: 'b.bin' })
    expect(await fs.read('b.bin')).toEqual(new TextEncoder().encode('original'))
  } finally {
    await Promise.all(engines.map((engine) => engine.stop()))
    await server.close()
  }
})

it('follows a live move even when the first peer excludes its destination', async () => {
  const server = await simServer(new SimScheduler(1), { memoryDatabase: true })
  const remote = new V2SyncClient(server.token, server.fetch)
  const fs = new MemoryStreamingFS(new SimScheduler(1))
  const states = [new MemoryStateStore(), new MemoryStateStore()]
  const settings = [selectiveDefaults(), selectiveDefaults()]
  const withEffectTurn = peerEffectQueue()
  const [first, second] = states.map(
    (state, index) =>
      new SyncEngine({
        client: new V2EngineClient(server.token, { fetch: server.fetch }),
        fs,
        state,
        selective: settings[index]!,
        deleteGuard: false,
        peerPublications: {
          withEffectTurn,
          lookup: (key) => lookupPublication(fs, states[1 - index]!, key, true),
          record: (tx, publication) => savePublication(fs, tx, publication),
        },
      })
  ) as [SyncEngine, SyncEngine]
  try {
    const original = await remote.create('a.bin', 'original')
    if (original.status !== 'applied') throw new Error('test create failed')
    await first.sync()
    await second.sync()
    settings[0]!.excludedFolders.push('Private')
    const [move] = (
      await remote.commit([
        {
          op: 'move',
          file_id: original.file_id,
          base_version_id: original.version_id,
          to_path: 'Private/a.bin',
        },
      ])
    ).results
    if (move?.status !== 'applied') throw new Error('test move failed')
    await first.sync()
    expect(await fs.stat('Private/a.bin')).toBeNull()
    await second.sync()
    expect(new TextDecoder().decode(await fs.read('Private/a.bin'))).toBe('original')
    expect(await states[1]!.byFileId(original.file_id)).toMatchObject({
      versionId: move.version_id,
      path: 'Private/a.bin',
    })
  } finally {
    await first.stop()
    await second.stop()
    await server.close()
  }
})

it.each([
  ['feed', true],
  ['manifest', true],
  ['feed', false],
] as const)(
  'moves into an included path via %s with excluded source present=%s',
  async (route, sourcePresent) => {
    const clock = new SimScheduler(1)
    const server = await simServer(new SimScheduler(1), { memoryDatabase: true })
    const remote = new V2SyncClient(server.token, server.fetch)
    const fs = new MemoryStreamingFS(clock)
    const state = new MemoryStateStore()
    const selective = selectiveDefaults()
    const client = new V2EngineClient(server.token, { fetch: server.fetch })
    const engine = new SyncEngine({ client, fs, state, selective, deleteGuard: false })
    try {
      const original = await remote.create('Private/a.bin', 'original')
      if (original.status !== 'applied') throw new Error('test create failed')
      await engine.sync()
      selective.excludedFolders.push('Private')
      if (!sourcePresent) await fs.remove('Private/a.bin')
      const [moved] = (
        await remote.commit([
          {
            op: 'move',
            file_id: original.file_id,
            base_version_id: original.version_id,
            to_path: 'Public/a.bin',
          },
        ])
      ).results
      if (moved?.status !== 'applied') throw new Error('test move failed')
      if (route === 'manifest') await engine.rescan()
      else await engine.sync()
      const originalBytes = new TextEncoder().encode('original')
      if (sourcePresent) expect(await fs.read('Private/a.bin')).toEqual(originalBytes)
      else expect(await fs.stat('Private/a.bin')).toBeNull()
      expect(await fs.read('Public/a.bin')).toEqual(originalBytes)
      expect(await state.byFileId(original.file_id)).toMatchObject({
        path: 'Public/a.bin',
        versionId: moved.version_id,
      })
      expect(await state.get('Private/a.bin')).toBeNull()
      expect(
        (await remote.manifest()).items.filter((row) => row.kind !== 'directory')
      ).toHaveLength(1)
    } finally {
      await engine.stop()
      await server.close()
    }
  }
)
