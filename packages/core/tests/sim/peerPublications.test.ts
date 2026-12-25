import { expect, it, vi } from 'vitest'
import { V2SyncClient } from '@abele/sync-server/tests/helpers/v2SyncClient.js'
import {
  MemoryFileSystem,
  MemoryStateStore,
  SyncEngine,
  V2EngineClient,
  selectiveDefaults,
  sha256,
  type StateEntry,
} from '../../src/index.js'
import { PeerBaselines, type PeerPublications } from '../../src/peerPublications.js'
import { pullHistoryKey } from '../../src/pullHistory.js'
import { DurableStateStore } from './durableState.js'
import { SimScheduler } from './scheduler.js'
import { simServer } from './server.js'

it.each([
  'replacement',
  'create-replacement',
  'double-replacement',
  'edit-delete',
  'swap',
  'swap-delete',
  'swap-both',
  'paged-swap',
  'equal-content',
  'cycle',
  'random',
  'edit',
  'unavailable',
  'rescan',
  'queued',
])('replays peer placements through %s', async (story) => {
  const server = await simServer(new SimScheduler(1), { memoryDatabase: true })
  const remote = new V2SyncClient(server.token, server.fetch)
  const fs = new MemoryFileSystem()
  const states = [new MemoryStateStore(), new MemoryStateStore()]
  const installed = states.map(() => new Map<string, string>())
  const lines: string[] = []
  const publisher = story === 'swap-both' ? 1 : 0
  const consumer = 1 - publisher
  let unavailableId: string | null = null
  const clients = states.map(() => new V2EngineClient(server.token, { fetch: server.fetch }))
  const makeEngine = (index: number) =>
    new SyncEngine({
      client: clients[index]!,
      fs,
      state: states[index]!,
      selective: selectiveDefaults(),
      deleteGuard: false,
      log: (line) => lines.push(line),
      onApplied: async (change) => {
        if (!change.fileId) return
        const object = await fs.fileIdentity(change.path)
        if (change.kind === 'delete' || object === null) installed[index]!.delete(change.fileId)
        else installed[index]!.set(change.fileId, object)
      },
      peerPublications: {
        lookup: async (key) => {
          if (
            index === consumer &&
            unavailableId !== null &&
            ('path' in key ? key.path === 'a.bin' : key.fileId === unavailableId)
          )
            return { status: 'unavailable' }
          const peer = states[1 - index]!
          const entry = 'path' in key ? await peer.get(key.path) : await peer.byFileId(key.fileId)
          if (!entry) return { status: 'none' }
          const observed = await fs.stat(entry.path)
          const knownEdit = story === 'edit' && entry.path === 'a.bin' && observed?.mtime === 2000
          const object = await fs.fileIdentity(entry.path)
          if (!knownEdit && (object === null || installed[1 - index]!.get(entry.fileId) !== object))
            return { status: 'none' }
          if (
            !observed ||
            (!knownEdit && (observed.size !== entry.size || observed.mtime !== entry.mtime))
          )
            return { status: 'none' }
          const applied = await peer.getMeta(pullHistoryKey(entry.fileId))
          if (!applied) return { status: 'none' }
          const { seq, generation } = JSON.parse(applied) as {
            seq: number
            generation: string | null
          }
          return {
            observed,
            revision: entry.versionId,
            status: 'published',
            entry,
            seq,
            generation,
          }
        },
      },
    })
  const first = makeEngine(publisher)
  let second = makeEngine(consumer)
  const firstCommit = vi.spyOn(clients[publisher]!, 'commitRaw')
  const commit = vi.spyOn(clients[consumer]!, 'commitRaw')
  const download = vi.spyOn(clients[consumer]!, 'openVersion')
  const blob = vi.spyOn(clients[consumer]!, 'getBlob')
  if (story === 'paged-swap') {
    const client = clients[consumer]!
    const changes = client.changes.bind(client)
    vi.spyOn(client, 'changes').mockImplementation((since, _limit, signal) =>
      changes(since, 1, signal)
    )
  }

  const create = async (path: string, value: string) => {
    const result = await remote.create(path, value)
    if (result.status !== 'applied') throw new Error(JSON.stringify(result))
    return result.file_id
  }
  const move = async (id: string, path: string) => {
    const file = (await remote.manifest()).items.find((item) => item.file_id === id)!
    await remote.commit([
      { op: 'move', file_id: id, base_version_id: file.version_id, to_path: path },
    ])
  }
  const drop = async (id: string) => {
    const file = (await remote.manifest()).items.find((item) => item.file_id === id)!
    await remote.commit([{ op: 'delete', file_id: id, base_version_id: file.version_id }])
  }
  try {
    const a = await create('a.bin', 'aaa')
    const b = await create('b.bin', story === 'equal-content' ? 'aaa' : 'bbb')
    const c = story === 'cycle' ? await create('e.bin', 'ccc') : null

    await first.sync()
    await second.sync()
    firstCommit.mockClear()
    commit.mockClear()
    download.mockClear()
    blob.mockClear()
    if (story === 'queued') {
      const client = clients[consumer]!
      const putBlob = client.putBlob.bind(client)
      const putBlobSource = client.putBlobSource.bind(client)
      vi.spyOn(client, 'putBlob').mockImplementation(async (...args) => {
        await putBlob(...args)
        unavailableId = a
      })
      vi.spyOn(client, 'putBlobSource').mockImplementation(async (...args) => {
        await putBlobSource(...args)
        unavailableId = a
      })
      await fs.writeAtomic('a.bin', new TextEncoder().encode('queued edit'), 2000)
      await fs.writeAtomic('b.bin', new TextEncoder().encode('other edit'), 2000)
      await second.sync()
      expect(unavailableId).toBe(a)
      expect(commit).toHaveBeenCalledExactlyOnceWith(
        [expect.objectContaining({ op: 'modify', file_id: b })],
        expect.any(String)
      )
      expect(await remote.content(a)).toEqual(Buffer.from('aaa'))
      expect(await remote.content(b)).toEqual(Buffer.from('other edit'))
      expect(await fs.read('a.bin')).toEqual(new TextEncoder().encode('queued edit'))
      expect(await states[consumer]!.getJournal()).toBeNull()
      return
    }
    if (story === 'edit-delete') {
      const file = (await remote.manifest()).items.find((item) => item.file_id === a)!
      const content = await remote.upload(Buffer.from('remote edit'))
      await remote.commit([
        { op: 'modify', file_id: a, base_version_id: file.version_id, ...content, mtime: 2000 },
      ])
      await first.sync()
      await drop(a)
    } else if (
      story === 'replacement' ||
      story === 'create-replacement' ||
      story === 'double-replacement'
    ) {
      const removed = story === 'create-replacement' ? await create('c.bin', 'ccc') : a
      if (removed === a) await move(a, 'c.bin')
      await first.sync()
      await drop(removed)
      if (story === 'double-replacement') await drop(await create('c.bin', 'temporary'))
      await move(b, 'c.bin')
    } else {
      await move(a, 'c.bin')
      await first.sync()
      await move(b, 'a.bin')
      await first.sync()
      if (c) {
        await move(c, 'b.bin')
        await first.sync()
      }
      await move(a, c ? 'e.bin' : 'b.bin')
      await first.sync()
      await move(a, 'd.bin')
      if (story === 'swap-delete') await drop(b)
      if (story === 'swap-both' || c) await move(b, 'f.bin')
    }
    if (story === 'edit') await fs.writeAtomic('a.bin', new TextEncoder().encode('aaa'), 2000)
    if (story === 'unavailable') {
      unavailableId = b
      await remote.create('unrelated.bin', 'unrelated')
    }
    const before = await remote.manifest()
    expect(firstCommit).not.toHaveBeenCalled()
    await first.stop()
    await second.stop()
    second = makeEngine(consumer)
    if (story === 'unavailable') {
      await second.sync()
      expect(await fs.stat('unrelated.bin')).not.toBeNull()
      expect(commit).not.toHaveBeenCalled()
      unavailableId = null
      download.mockClear()
      blob.mockClear()
    }
    const report = story === 'rescan' ? await second.rescan() : await second.sync()
    if (story === 'edit') {
      expect(commit).toHaveBeenCalledExactlyOnceWith(
        [expect.objectContaining({ op: 'modify', file_id: b })],
        expect.any(String)
      )
      expect(await remote.content(b)).toEqual(Buffer.from('aaa'))
    } else {
      expect(commit).not.toHaveBeenCalled()
      expect(await remote.manifest()).toEqual(before)
    }
    expect(download).not.toHaveBeenCalled()
    expect(blob).not.toHaveBeenCalled()
    for (const file of before.items) {
      if (file.kind === 'directory') continue
      expect(await fs.read(file.path), JSON.stringify({ report, lines })).toEqual(
        new Uint8Array(await remote.content(file.file_id))
      )
    }
    if (story === 'random') {
      const random = new SimScheduler(17)
      for (let step = 0; step < 6; step++) {
        const id = random.random() < 0.5 ? a : b
        const [leading, following] = step % 2 === 0 ? [second, first] : [first, second]
        await move(id, `peer-${step}.bin`)
        await leading.sync()
        await move(id, `head-${step}.bin`)
        const snapshot = await remote.manifest()
        await following.sync()
        expect(await remote.manifest()).toEqual(snapshot)
        for (const file of snapshot.items) {
          if (file.kind === 'directory') continue
          expect(await fs.read(file.path)).toEqual(
            new Uint8Array(await remote.content(file.file_id))
          )
        }
      }
      expect(firstCommit).not.toHaveBeenCalled()
      expect(commit).not.toHaveBeenCalled()
    }
  } finally {
    await Promise.all([first.stop(), second.stop()])
    await server.close()
  }
})

it.each(['state.begin#1', 'state.delete#1', 'state.put#3', 'state.setMeta#1', 'state.commit#1'])(
  'restarts a peer swap at %s',
  async (cut) => {
    const scheduler = new SimScheduler(7)
    let state = new DurableStateStore(scheduler)
    const fs = new MemoryFileSystem()
    const published: StateEntry[] = []
    for (const [fileId, oldPath, newPath] of [
      ['a', 'a.bin', 'b.bin'],
      ['b', 'b.bin', 'a.bin'],
    ] as const) {
      const bytes = new TextEncoder().encode(fileId)
      const base = { fileId, sha: await sha256(bytes), size: bytes.length, mtime: 1 }
      await state.put({ ...base, path: oldPath, wirePath: oldPath, versionId: fileId + '-old' })
      await fs.writeAtomic(newPath, bytes, 1)
      published.push({ ...base, path: newPath, wirePath: newPath, versionId: fileId + '-new' })
    }
    await state.setCursor(2)
    const port: PeerPublications = {
      async lookup(key) {
        const entry = published.find((item) =>
          'fileId' in key ? item.fileId === key.fileId : item.path === key.path
        )
        if (!entry) return { status: 'none' }
        return {
          status: 'published',
          entry,
          observed: (await fs.stat(entry.path))!,
          seq: entry.fileId === 'a' ? 3 : 4,
          generation: null,
          revision: entry.versionId,
        }
      },
    }
    const reconcile = () =>
      new PeerBaselines(port, fs, state, { excluded: () => false }).reconcile({ fileId: 'a' })
    scheduler.cut = cut
    await expect(reconcile()).rejects.toThrow('abandoned epoch')
    state = state.reopen()
    expect(await state.byFileId('a')).toMatchObject({ path: 'a.bin', versionId: 'a-old' })
    expect(await state.byFileId('b')).toMatchObject({ path: 'b.bin', versionId: 'b-old' })
    expect(await state.getMeta(pullHistoryKey('a'))).toBeNull()
    await reconcile()
    scheduler.crash()
    state = state.reopen()
    for (const entry of published) expect(await state.byFileId(entry.fileId)).toEqual(entry)
    expect(await state.getCursor()).toBe(2)
  }
)
