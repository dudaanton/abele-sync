import { expect, it, vi } from 'vitest'
import { V2SyncClient } from '@abele/sync-server/tests/helpers/v2SyncClient.js'
import {
  MemoryFileSystem,
  ExpectedWrites,
  peerEffectQueue,
  pull,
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
import {
  lookupPublication,
  publicationKey,
  savedPublications,
  savePublication,
  type StoredPublication,
} from './peerHost.js'

it.each(['before', 'during', 'after'])(
  'plans a permutation through a vacated name with an edit %s the moves',
  async (timing) => {
    const server = await simServer(new SimScheduler(1), { memoryDatabase: true })
    try {
      const remote = new V2SyncClient(server.token, server.fetch)
      const fs = new MemoryFileSystem()
      const state = new DurableStateStore(new SimScheduler(2))
      const client = new V2EngineClient(server.token, { fetch: server.fetch })
      const create = async (path: string, value: string) => {
        const result = await remote.create(path, value)
        if (result.status !== 'applied') throw new Error('test create failed')
        return result.file_id
      }
      const a = await create('a.bin', 'aaa')
      const b = await create('b.bin', 'bbb')
      const temp = await create('temp.bin', 'temp')
      await client.prepare(fs, state, () => false)
      const opts = {
        expected: new ExpectedWrites(),
        dirty: new Set<string>(),
        filter: { excluded: () => false },
        peerPublications: {
          withEffectTurn: peerEffectQueue(),
          lookup: async () => ({ status: 'none' }) as const,
        },
      }
      await pull(client, fs, state, opts)
      const change = async (id: string, operation: { to_path: string } | { mtime: number }) => {
        const row = (await remote.manifest()).items.find((file) => file.file_id === id)!
        const base = { file_id: id, base_version_id: row.version_id }
        const response = await remote.commit([
          'to_path' in operation
            ? { ...base, op: 'move', ...operation }
            : {
                ...base,
                op: 'modify',
                ...operation,
                ...(await remote.upload(Buffer.from('edit'))),
              },
        ])
        expect(response.results[0]?.status).toBe('applied')
      }
      await change(temp, { to_path: 'elsewhere.bin' })
      if (timing === 'before') await change(a, { mtime: 2000 })
      await change(a, { to_path: 'temp.bin' })
      if (timing === 'during') await change(a, { mtime: 2000 })
      await change(b, { to_path: 'a.bin' })
      await change(a, { to_path: 'b.bin' })
      if (timing === 'after') await change(a, { mtime: 2000 })
      expect((await pull(client, fs, state, opts)).held).toEqual([])
      expect(await fs.stat('temp.bin')).toBeNull()
      expect(await fs.read('b.bin')).toEqual(new Uint8Array(Buffer.from('edit')))
    } finally {
      await server.close()
    }
  }
)

it.each([
  'replacement',
  'create-replacement',
  'double-replacement',
  'edit-delete',
  'swap',
  'swap-delete',
  'swap-both',
  'paged-swap',
  'batch-swap',
  'batch-turn-swap',
  'batch-swap-restart',
  'batch-cycle',
  'batch-unavailable',
  'batch-unproven',
  'batch-replacement',
  'batch-onward',
  'batch-edit',
  'batch-edit-before',
  'batch-edit-during',
  'batch-edit-portless',
  'batch-reuse',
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
  const scheduler = new SimScheduler(3)
  const states = [new DurableStateStore(scheduler), new DurableStateStore(scheduler)]
  const lines: string[] = []
  const publisher = story === 'swap-both' || story === 'batch-cycle' ? 1 : 0
  const consumer = 1 - publisher
  const batch = story.startsWith('batch-')
  const editedSwap = story.startsWith('batch-edit')
  const portless = story === 'batch-edit-portless'
  const withEffectTurn = ['batch-turn-swap', 'queued'].includes(story)
    ? peerEffectQueue()
    : undefined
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
      peerPublications: portless
        ? undefined
        : {
            withEffectTurn,
            record: (tx, publication) => savePublication(fs, tx, publication),
            async lookup(key) {
              if (
                index === consumer &&
                unavailableId !== null &&
                ('path' in key ? key.path === 'a.bin' : key.fileId === unavailableId)
              )
                return { status: story === 'batch-unproven' ? 'none' : 'unavailable' }
              return lookupPublication(fs, states[1 - index]!, key)
            },
          },
    })
  let first = makeEngine(publisher)
  let second = makeEngine(consumer)
  const firstCommit = vi.spyOn(clients[publisher]!, 'commitRaw')
  const firstDownload = vi.spyOn(clients[publisher]!, 'openVersion')
  const firstBlob = vi.spyOn(clients[publisher]!, 'getBlob')
  const commit = vi.spyOn(clients[consumer]!, 'commitRaw')
  const download = vi.spyOn(clients[consumer]!, 'openVersion')
  const blob = vi.spyOn(clients[consumer]!, 'getBlob')
  const fileEffect = vi.spyOn(fs, 'conditionalFile')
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
    const c = ['cycle', 'batch-cycle'].includes(story) ? await create('e.bin', 'ccc') : null

    await first.sync()
    if (!portless) await second.sync()
    firstCommit.mockClear()
    firstDownload.mockClear()
    firstBlob.mockClear()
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
      await first.sync()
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
      const editA = async () => {
        const file = (await remote.manifest()).items.find((item) => item.file_id === a)!
        const result = await remote.commit([
          {
            op: 'modify',
            file_id: a,
            base_version_id: file.version_id,
            ...(await remote.upload(Buffer.from('edited'))),
            mtime: 2000,
          },
        ])
        expect(result.results[0]?.status).toBe('applied')
      }
      if (story === 'batch-edit-before') await editA()
      await move(a, 'c.bin')
      if (story === 'batch-edit-during') await editA()
      if (!batch) await first.sync()
      await move(b, 'a.bin')
      if (!batch) await first.sync()
      if (c) {
        await move(c, 'b.bin')
        if (!batch) await first.sync()
      }
      await move(a, c ? 'e.bin' : 'b.bin')
      if (story === 'batch-edit' || portless) await editA()
      if (story === 'batch-reuse') await create('c.bin', 'unrelated replacement')
      await first.sync()
      if (batch) {
        if (!editedSwap && story !== 'batch-reuse') {
          expect(firstDownload).not.toHaveBeenCalled()
          expect(firstBlob).not.toHaveBeenCalled()
        }
        expect(await fs.read(c ? 'e.bin' : 'b.bin')).toEqual(
          new TextEncoder().encode(editedSwap ? 'edited' : 'aaa')
        )
        if (portless) {
          expect(await fs.read('a.bin')).toEqual(new TextEncoder().encode('bbb'))
          expect(firstCommit).not.toHaveBeenCalled()
          return
        }
        if (story === 'batch-replacement') {
          await drop(b)
          await move(a, 'a.bin')
          await create('b.bin', 'replacement')
          await first.sync()
        }
        if (story === 'batch-onward') {
          await drop(b)
          await move(a, 'a.bin')
        }
      } else await move(a, 'd.bin')
      if (story === 'swap-delete') await drop(b)
      if (story === 'swap-both' || story === 'cycle') await move(b, 'f.bin')
    }
    if (story === 'edit') {
      // The simulated editor attributes its atomic save to the object it replaced.
      const owner = states[publisher]!
      const raw = await owner.getMeta(publicationKey(b))
      const publication = JSON.parse(raw!) as StoredPublication
      expect(await fs.fileIdentity('a.bin')).toBe(publication.object)
      await fs.writeAtomic('a.bin', new TextEncoder().encode('aaa'), 2000)
      await owner.setMeta(
        publicationKey(b),
        JSON.stringify({
          ...publication,
          object: await fs.fileIdentity('a.bin'),
        })
      )
    }
    if (['unavailable', 'batch-unavailable', 'batch-unproven'].includes(story)) {
      unavailableId = b
      await remote.create('unrelated.bin', 'unrelated')
    }
    const before = await remote.manifest()
    expect(firstCommit).not.toHaveBeenCalled()
    if (!batch || story.endsWith('-restart')) {
      await first.stop()
      await second.stop()
      scheduler.crash()
      for (const [index, state] of states.entries()) states[index] = state.reopen()
      first = makeEngine(publisher)
      second = makeEngine(consumer)
    }
    if (story === 'edit-delete')
      expect(await savedPublications(states[publisher]!)).toContainEqual(
        expect.objectContaining({ status: 'removed', fileId: a, path: 'a.bin' })
      )
    if (unavailableId !== null) {
      const waiting = await second.sync()
      expect(await fs.stat('unrelated.bin')).not.toBeNull()
      expect(commit).not.toHaveBeenCalled()
      if (batch) {
        expect(new Set(waiting.pull.held.map((change) => change.file_id))).toEqual(new Set([a, b]))
        expect(await states[consumer]!.byFileId(a)).toMatchObject({ path: 'a.bin' })
        expect(await states[consumer]!.byFileId(b)).toMatchObject({ path: 'b.bin' })
      }
      unavailableId = null
      download.mockClear()
      blob.mockClear()
    }
    fileEffect.mockClear()
    const report = story === 'rescan' ? await second.rescan() : await second.sync()
    if (['batch-swap', 'batch-swap-restart', 'batch-cycle'].includes(story))
      expect(fileEffect).not.toHaveBeenCalled()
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
    if (story === 'batch-onward' || story === 'batch-replacement')
      expect(await states[consumer]!.byFileId(b)).toBeNull()
    for (const file of before.items) {
      if (file.kind === 'directory') continue
      if (batch)
        expect(await states[consumer]!.byFileId(file.file_id)).toMatchObject({ path: file.path })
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
    const publisherClock = new SimScheduler(8)
    let publisherState = new DurableStateStore(publisherClock)
    const published: StateEntry[] = []
    for (const [fileId, oldPath, newPath] of [
      ['a', 'a.bin', 'b.bin'],
      ['b', 'b.bin', 'a.bin'],
    ] as const) {
      const bytes = new TextEncoder().encode(fileId)
      const base = { fileId, sha: await sha256(bytes), size: bytes.length, mtime: 1 }
      await state.put({ ...base, path: oldPath, wirePath: oldPath, versionId: fileId + '-old' })
      await fs.writeAtomic(newPath, bytes, 1)
      const entry = { ...base, path: newPath, wirePath: newPath, versionId: fileId + '-new' }
      published.push(entry)
      await publisherState.transaction(async (tx) => {
        await tx.put(entry)
        await savePublication(fs, tx, {
          status: 'published',
          entry,
          seq: fileId === 'a' ? 3 : 4,
          generation: null,
        })
      })
    }
    await state.setCursor(2)
    const port: PeerPublications = { lookup: (key) => lookupPublication(fs, publisherState, key) }
    const reconcile = () =>
      new PeerBaselines(port, fs, state, { excluded: () => false }).reconcile({ fileId: 'a' })
    scheduler.cut = cut
    await expect(reconcile()).rejects.toThrow('abandoned epoch')
    state = state.reopen()
    publisherClock.crash()
    publisherState = publisherState.reopen()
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
