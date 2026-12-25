import { expect, it } from 'vitest'
import type { CommitOp } from '@abele/sync-protocol'
import { V2SyncClient } from '@abele/sync-server/tests/helpers/v2SyncClient.js'
import {
  SyncEngine,
  V2EngineClient,
  selectiveDefaults,
  sha256,
  type EngineClient,
} from '../../src/index.js'
import { DurableStateStore } from './durableState.js'
import {
  lookupPublication,
  publicationKey,
  savePublication,
  type StoredPublication,
} from './peerHost.js'
import { EpochError, SimScheduler } from './scheduler.js'
import { simServer } from './server.js'
import { MemoryStreamingFS } from './streamingMemoryFs.js'

const stateSaves = new Set<PropertyKey>([
  'transaction',
  'setMeta',
  'setJournal',
  'setCursor',
  'put',
  'delete',
])
const diskSaves = new Set<PropertyKey>(['conditionalFile', 'writeAtomic', 'remove', 'move'])

/** Crash after a durable root effect. Transaction-private writes are not
 * durable, but a separate cut exercises the pending transaction's rollback. */
function traceSaves<T extends object>(
  adapter: T,
  scheduler: SimScheduler,
  saves: ReadonlySet<PropertyKey>,
  kind: 'disk' | 'state'
): T {
  const epoch = scheduler.epoch
  return new Proxy(adapter, {
    get(target, key) {
      const value = Reflect.get(target, key)
      if (typeof value !== 'function') return value
      if (!saves.has(key)) return value.bind(target)
      return async (...args: unknown[]) => {
        const result: unknown = await Reflect.apply(value, target, args)
        if (result !== false) await scheduler.point(`saved.${kind}.${String(key)}`, epoch)
        return result
      }
    },
  })
}

async function story(
  server: Awaited<ReturnType<typeof simServer>>,
  seed: number,
  cut?: string
): Promise<string[]> {
  const scheduler = new SimScheduler(seed)
  const remote = new V2SyncClient(server.token, server.fetch)
  let fs = new MemoryStreamingFS(scheduler)
  let states = [new DurableStateStore(scheduler), new DurableStateStore(scheduler)]
  let duringDownload: (() => Promise<void>) | undefined
  const allowed: CommitOp[] = []
  const attempts: CommitOp[] = []
  let downloads = 0
  const makeEngine = (index: number) => {
    const epoch = scheduler.epoch
    const transport = new V2EngineClient(server.token, { fetch: server.fetch })
    const client = new Proxy(transport, {
      get(target, key) {
        // Use the ordinary prefetch path so the replacement can finish
        // while the first engine holds only downloaded private bytes.
        if (key === 'openVersion') return undefined
        if (key === 'versionBytes')
          return async (...args: Parameters<EngineClient['versionBytes']>) => {
            downloads++
            const bytes = await target.versionBytes(...args)
            const replace = index === 1 ? duringDownload : undefined
            if (replace) {
              duringDownload = undefined
              await replace()
            }
            return bytes
          }
        if (key === 'commitRaw')
          return async (...args: Parameters<EngineClient['commitRaw']>) => {
            attempts.push(...args[0])
            const result = await target.commitRaw(...args)
            await scheduler.point('acknowledged.commit', epoch)
            return result
          }
        const value = Reflect.get(target, key)
        return typeof value === 'function' ? value.bind(target) : value
      },
    })
    return new SyncEngine({
      client,
      fs: traceSaves(fs, scheduler, diskSaves, 'disk'),
      state: traceSaves(states[index]!, scheduler, stateSaves, 'state'),
      selective: selectiveDefaults(),
      deleteGuard: false,
      log: process.env.PEER_STORY_TRACE ? (line) => console.info(index, line) : undefined,
      peerPublications: {
        lookup: (key) => lookupPublication(fs, states[1 - index]!, key),
        record: (tx, record) => savePublication(fs, tx, record),
      },
    })
  }
  let engines = [makeEngine(0), makeEngine(1)]
  const stop = () => Promise.all(engines.map((engine) => engine.stop()))
  let remainingCut = cut
  const savedSteps: string[] = []
  const sync = async (index: number) => {
    const from = scheduler.points.length
    scheduler.cut = remainingCut
    try {
      await engines[index]!.sync()
    } catch (error) {
      if (!(error instanceof EpochError) || scheduler.epoch === 0 || !scheduler.cut) throw error
      remainingCut = undefined
      scheduler.cut = undefined
      await stop()
      fs = fs.reopen()
      states = states.map((state) => state.reopen())
      engines = [makeEngine(0), makeEngine(1)]
      await engines[index]!.sync()
    } finally {
      scheduler.cut = undefined
      const observed = scheduler.points.slice(from)
      const filter =
        process.env.PEER_STORY_ACKS === '1' ? /^acknowledged\.commit#/ : /^(saved\.|state\.commit#)/
      savedSteps.push(...observed.filter((point) => filter.test(point)))
    }
  }
  const create = async (path: string, text: string) => {
    const result = await remote.create(path, text)
    if (result.status !== 'applied') throw new Error('test create failed')
    return result
  }
  const head = async (id: string) => {
    const row = (await remote.manifest()).items.find((item) => item.file_id === id)
    if (!row || row.kind === 'directory') throw new Error('test head missing')
    return row
  }
  const move = async (id: string, to_path: string) => {
    const { version_id } = await head(id)
    const { results } = await remote.commit([
      { op: 'move', file_id: id, base_version_id: version_id, to_path },
    ])
    expect(results[0]?.status).toBe('applied')
  }

  try {
    const old = await create('x.bin', 'old')
    const left = await create('left.bin', 'left')
    const right = await create('right.bin', 'right')
    await sync(seed % 2)
    await sync(1 - (seed % 2))

    const current = await head(old.file_id)
    await remote.commit([
      {
        op: 'modify',
        file_id: old.file_id,
        base_version_id: current.version_id,
        ...(await remote.upload(Buffer.from('incoming'))),
        mtime: 2000,
      },
    ])
    let replacement: Awaited<ReturnType<typeof create>> | undefined
    duringDownload = async () => {
      const current = await head(old.file_id)
      await remote.commit([
        { op: 'delete', file_id: old.file_id, base_version_id: current.version_id },
      ])
      replacement = await create('x.bin', 'new')
      await engines[0]!.sync()
    }
    await sync(1)
    expect(replacement, 'the replacement ran during the download').toBeDefined()
    const newer = replacement!
    await sync(0)
    expect(await fs.read('x.bin')).toEqual(new Uint8Array(Buffer.from('new')))
    expect(attempts).toEqual([])

    // Attribute an atomic editor save to the exact published object. Reuse
    // the old identity's bytes deliberately: content alone cannot own a path.
    const object = await fs.fileIdentity('x.bin')
    const publications = await Promise.all(
      states.map(
        async (state) =>
          JSON.parse(
            (await state.getMeta(publicationKey(newer.file_id))) ?? 'null'
          ) as StoredPublication | null
      )
    )
    const publisher = publications.findIndex((record) => record?.object === object)
    expect(publisher, 'the current object has a durable publisher').toBeGreaterThanOrEqual(0)
    const record = publications[publisher]!
    await fs.writeAtomic('x.bin', new Uint8Array(Buffer.from('old')), 1000)
    await states[publisher]!.setMeta(
      publicationKey(newer.file_id),
      JSON.stringify({
        ...record,
        object: await fs.fileIdentity('x.bin'),
      })
    )
    allowed.push({
      op: 'modify',
      file_id: newer.file_id,
      base_version_id: newer.version_id,
      sha: await sha256(new Uint8Array(Buffer.from('old'))),
      size: 3,
      mtime: 1000,
    })
    await sync(1 - publisher)
    expect(await remote.content(newer.file_id)).toEqual(Buffer.from('old'))

    const destination = seed % 3 === 0 ? 'new-name.bin' : 'moved.bin'
    const edited = await head(newer.file_id)
    await remote.commit([
      {
        op: 'move',
        file_id: edited.file_id,
        base_version_id: edited.version_id,
        to_path: destination,
      },
    ])
    await sync(seed % 2)
    await sync(1 - (seed % 2))
    expect(await fs.stat('x.bin')).toBeNull()
    expect(await fs.read(destination)).toEqual(new Uint8Array(Buffer.from('old')))

    // Let one engine receive the whole permutation in a single page. The
    // other starts from the old placement and can learn the finished group.
    const ids = [left.file_id, right.file_id, newer.file_id]
    if (seed % 2 === 0) ids.reverse()
    for (const length of [2, 3]) {
      const members = ids.slice(0, length)
      const rows = await Promise.all(members.map(head))
      await move(members[0]!, 'temporary.bin')
      for (let index = 1; index < length; index++)
        await move(members[index]!, rows[index - 1]!.path)
      await move(members[0]!, rows[length - 1]!.path)
      const expected = await remote.manifest()
      const sent = attempts.length
      const fetched = downloads
      for (const engine of [(seed + length) % 2, (seed + length + 1) % 2]) {
        await sync(engine)
        for (const row of expected.items) {
          expect(await states[engine]!.byFileId(row.file_id)).toMatchObject({
            path: row.path,
            versionId: row.version_id,
          })
          expect(await fs.read(row.path)).toEqual(new Uint8Array(await remote.content(row.file_id)))
        }
        expect(await fs.stat('temporary.bin')).toBeNull()
      }
      expect(attempts.slice(sent)).toEqual([])
      expect(downloads).toBe(fetched)
      expect(await remote.manifest()).toEqual(expected)
    }
    const finalPath = (await head(newer.file_id)).path

    const deletions: [number, typeof left][] =
      seed % 2
        ? [
            [1, right],
            [0, left],
          ]
        : [
            [0, left],
            [1, right],
          ]
    for (const [index, original] of deletions) {
      await sync(index)
      const current = await head(original.file_id)
      await fs.remove(current.path)
      allowed.push({ op: 'delete', file_id: current.file_id, base_version_id: current.version_id })
      await sync(index)
      await sync(1 - index)
      for (const state of states) expect(await state.byFileId(original.file_id)).toBeNull()
    }
    for (const op of attempts) expect(allowed).toContainEqual(op)
    expect((await remote.manifest()).items.map((item) => item.file_id)).toEqual([newer.file_id])
    expect(await fs.read(finalPath)).toEqual(new Uint8Array(Buffer.from('old')))
    expect([...fs.snapshot().keys()].filter((path) => !path.startsWith('.abele-sync/'))).toEqual([
      finalPath,
    ])
    if (cut) expect(scheduler.epoch, cut).toBe(1)
    return savedSteps
  } finally {
    await stop()
    // Reuse the production server for a shard, with no live members shared
    // between stories. Each new pair joins at a fresh manifest fence.
    const active = (await remote.manifest()).items
    if (active.length)
      await remote.commit(
        active.map((item) => ({
          op: 'delete',
          file_id: item.file_id,
          base_version_id: item.version_id,
        }))
      )
  }
}

const start = Number(process.env.PEER_STORY_START ?? 1)
const count = Number(process.env.PEER_STORY_COUNT ?? 1)

it('covers crashable saved steps across two overlapping engines', async () => {
  const server = await simServer(new SimScheduler(1), { memoryDatabase: true })
  try {
    const points = await story(server, 1)
    console.info(`peer crash story: ${points.length} saved steps`)
    for (let seed = start; seed < start + count; seed++) {
      const cut = points[(seed - 1) % points.length]!
      try {
        await story(server, seed, cut)
      } catch (error) {
        throw new Error(`peer story seed ${seed}, cut ${cut}`, { cause: error })
      }
    }
  } finally {
    await server.close()
  }
}, 120_000)
