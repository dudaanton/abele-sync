import { expect, it, vi } from 'vitest'
import { V2SyncClient } from '@abele/sync-server/tests/helpers/v2SyncClient.js'
import {
  MemoryFileSystem,
  SyncEngine,
  V2EngineClient,
  selectiveDefaults,
  sha256,
  type StateEntry,
  type StateStore,
} from '../../src/index.js'
import {
  PeerBaselines,
  type PeerPublication,
  type PeerPublicationKey,
  type PeerPublicationRecord,
  type PeerPublications,
} from '../../src/peerPublications.js'
import { pullHistoryKey } from '../../src/pullHistory.js'
import { DurableStateStore } from './durableState.js'
import { SimScheduler } from './scheduler.js'
import { simServer } from './server.js'

type StoredPublication = PeerPublicationRecord & { object: string | null }
const publicationKey = (fileId: string) => 'host-publication:' + fileId
const publishedId = (row: PeerPublicationRecord) =>
  row.status === 'published' ? row.entry.fileId : row.fileId
const publishedPath = (row: PeerPublicationRecord) =>
  row.status === 'published' ? row.entry.path : row.path

async function savedPublications(state: StateStore): Promise<StoredPublication[]> {
  const rows: StoredPublication[] = []
  for (const key of (await state.metadataKeys?.('host-publication:')) ?? []) {
    const raw = await state.getMeta?.(key)
    if (raw) rows.push(JSON.parse(raw) as StoredPublication)
  }
  return rows.sort((a, b) => b.seq - a.seq)
}

async function publicationPending(state: StateStore, key: PeerPublicationKey): Promise<boolean> {
  const affects = (id: string, ...paths: (string | null)[]) =>
    'fileId' in key ? key.fileId === id : paths.includes(key.path)
  for (const name of (await state.metadataKeys?.('pull-write:')) ?? []) {
    const raw = await state.getMeta?.(name)
    if (!raw) continue
    const intent = JSON.parse(raw) as { fileId: string; from: string | null; target: string }
    if (!affects(intent.fileId, intent.from, intent.target)) continue
    return true
  }
  for (const name of (await state.metadataKeys?.('removal-decision:')) ?? []) {
    const raw = await state.getMeta?.(name)
    if (!raw) continue
    const removal = JSON.parse(raw) as { base: StateEntry; committed: boolean }
    if (!removal.committed && affects(removal.base.fileId, removal.base.path)) return true
  }
  for (const op of (await state.getJournal())?.ops ?? []) {
    if (op.op === 'create') {
      if ('path' in key && key.path === op.path) return true
    } else {
      const row = await state.byFileId(op.file_id)
      if (affects(op.file_id, row?.path ?? null, op.op === 'move' ? op.to_path : null)) return true
    }
  }
  return false
}

async function savePublication(
  fs: MemoryFileSystem,
  tx: StateStore,
  publication: PeerPublicationRecord
) {
  let object: string | null = null
  if (publication.status === 'published') {
    const { path, sha, size, mtime } = publication.entry
    const original = await fs.fileIdentity(path)
    const stat = await fs.stat(path)
    if (
      original !== null &&
      stat?.size === size &&
      stat.mtime === mtime &&
      (await sha256(await fs.read(path))) === sha &&
      (await fs.fileIdentity(path)) === original
    )
      object = original
  }
  await tx.setMeta!(
    publicationKey(publishedId(publication)),
    JSON.stringify({ ...publication, object })
  )
}

async function lookupPublication(
  fs: MemoryFileSystem,
  peer: StateStore,
  key: PeerPublicationKey
): Promise<PeerPublication> {
  if (await publicationPending(peer, key)) return { status: 'unavailable' }
  const rows = await savedPublications(peer)
  for (const row of rows) {
    const path = publishedPath(row)
    if ('path' in key ? path !== key.path : publishedId(row) !== key.fileId) continue
    const observed = await fs.stat(path)
    const revision = JSON.stringify([row.seq, row.object, observed])
    if (row.status === 'removed') {
      if ('fileId' in key || observed === null) return { ...row, revision }
    } else if (observed) {
      if (row.object === null) return { status: 'unavailable' }
      if (
        row.object === (await fs.fileIdentity(path)) &&
        !rows.some(
          (newer) =>
            newer.status === 'published' &&
            newer.seq > row.seq &&
            newer.object === row.object &&
            publishedPath(newer) === path
        )
      )
        return { ...row, observed, revision }
    }
  }
  return { status: 'none' }
}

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
  const scheduler = new SimScheduler(3)
  const states = [new DurableStateStore(scheduler), new DurableStateStore(scheduler)]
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
      peerPublications: {
        record: (tx, publication) => savePublication(fs, tx, publication),
        async lookup(key) {
          if (
            index === consumer &&
            unavailableId !== null &&
            ('path' in key ? key.path === 'a.bin' : key.fileId === unavailableId)
          )
            return { status: 'unavailable' }
          return lookupPublication(fs, states[1 - index]!, key)
        },
      },
    })
  let first = makeEngine(publisher)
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
    if (story === 'unavailable') {
      unavailableId = b
      await remote.create('unrelated.bin', 'unrelated')
    }
    const before = await remote.manifest()
    expect(firstCommit).not.toHaveBeenCalled()
    await first.stop()
    await second.stop()
    scheduler.crash()
    for (const [index, state] of states.entries()) states[index] = state.reopen()
    first = makeEngine(publisher)
    second = makeEngine(consumer)
    if (story === 'edit-delete')
      expect(await savedPublications(states[publisher]!)).toContainEqual(
        expect.objectContaining({ status: 'removed', fileId: a, path: 'a.bin' })
      )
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
