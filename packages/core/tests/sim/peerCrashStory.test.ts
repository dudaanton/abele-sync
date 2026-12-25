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
  cut?: string,
  scenario = seed
): Promise<string[]> {
  const scheduler = new SimScheduler(seed)
  const remote = new V2SyncClient(server.token, server.fetch)
  let fs = new MemoryStreamingFS(scheduler)
  let states = [new DurableStateStore(scheduler), new DurableStateStore(scheduler)]
  let duringDownload: (() => Promise<void>) | undefined
  const allowed: CommitOp[] = []
  const attempts: CommitOp[] = []
  let downloads = 0
  let pageSize = 1000
  const makeEngine = (index: number) => {
    const epoch = scheduler.epoch
    const transport = new V2EngineClient(server.token, { fetch: server.fetch })
    const client = new Proxy(transport, {
      get(target, key) {
        // Use the ordinary prefetch path so the replacement can finish
        // while the first engine holds only downloaded private bytes.
        if (key === 'changes')
          return (since: number, limit: number, signal?: AbortSignal) =>
            target.changes(since, Math.min(pageSize, limit), signal)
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
  const sync = async (index: number, afterCrash?: () => Promise<void>) => {
    const from = scheduler.points.length
    scheduler.cut = remainingCut
    try {
      return await engines[index]!.sync()
    } catch (error) {
      if (!(error instanceof EpochError) || scheduler.epoch === 0 || !scheduler.cut) throw error
      remainingCut = undefined
      scheduler.cut = undefined
      await stop()
      fs = fs.reopen()
      states = states.map((state) => state.reopen())
      await afterCrash?.()
      engines = [makeEngine(0), makeEngine(1)]
      return await engines[index]!.sync()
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
  const commitRemote = async (ops: CommitOp[]) => {
    const reply = await remote.commit(ops)
    expect(reply.results.map((result) => result.status)).toEqual(ops.map(() => 'applied'))
    return reply
  }
  const move = async (id: string, to_path: string) => {
    const { version_id } = await head(id)
    await commitRemote([{ op: 'move', file_id: id, base_version_id: version_id, to_path }])
  }

  const recreations = new Map<string, Uint8Array>()
  const recreate = async (path: string, value: Uint8Array, mtime: number) => {
    await fs.writeAtomic(path, value, mtime)
    recreations.set(path, value)
    allowed.push({ op: 'create', path, sha: await sha256(value), size: value.length, mtime })
  }
  try {
    const old = await create('x.bin', 'old')
    const left = await create('left.bin', 'left')
    const right = await create('right.bin', 'right')
    await sync(scenario % 2)
    await sync(1 - (scenario % 2))

    const current = await head(old.file_id)
    await commitRemote([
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
      await commitRemote([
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

    const remoteOnly = scenario % 3 === 2
    const preserved = Buffer.from(remoteOnly ? 'new' : 'old')
    if (!remoteOnly) {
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
    }
    const destination = scenario % 3 === 0 ? 'new-name.bin' : 'moved.bin'
    const edited = await head(newer.file_id)
    await commitRemote([
      {
        op: 'move',
        file_id: edited.file_id,
        base_version_id: edited.version_id,
        to_path: destination,
      },
    ])
    await sync(scenario % 2)
    await sync(1 - (scenario % 2))
    expect(await fs.stat('x.bin')).toBeNull()
    expect(await fs.read(destination)).toEqual(new Uint8Array(preserved))
    pageSize = [1000, 1, 2, 4][scenario % 4]!

    // Let one engine receive the whole permutation in a single page. The
    // other starts from the old placement and can learn the finished group.
    const ids = [left.file_id, right.file_id, newer.file_id]
    if (scenario % 2 === 0) ids.reverse()
    for (const length of [2, 3]) {
      const members = ids.slice(0, length)
      const rows = await Promise.all(members.map(head))
      await move(members[0]!, 'temporary.bin')
      for (let index = 1; index < length; index++)
        await move(members[index]!, rows[index - 1]!.path)
      await move(members[0]!, rows[length - 1]!.path)
      const edit = length === 2 && scenario % 3 !== 2
      const reuse = length === 3 && scenario % 3 !== 1
      if (edit) {
        const file = await head(members.find((id) => id !== newer.file_id)!)
        await commitRemote([
          {
            op: 'modify',
            file_id: file.file_id,
            base_version_id: file.version_id,
            ...(await remote.upload(Buffer.from('remote cycle edit'))),
            mtime: 3000,
          },
        ])
      }
      const temporary = reuse ? await create('temporary.bin', 'reused') : null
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
        if (!reuse) expect(await fs.stat('temporary.bin')).toBeNull()
      }
      expect(attempts.slice(sent)).toEqual([])
      if (!edit && !reuse) expect(downloads).toBe(fetched)
      expect(await remote.manifest()).toEqual(expected)
      if (temporary) {
        const file = await head(temporary.file_id)
        await commitRemote([
          { op: 'delete', file_id: file.file_id, base_version_id: file.version_id },
        ])
        await sync(scenario % 2)
        await sync(1 - (scenario % 2))
      }
    }
    const beforeMove = await head(newer.file_id)
    await move(newer.file_id, 'final.bin')
    const recreateMovedSource = async () => {
      if (scenario % 3 === 2 || recreations.has(beforeMove.path)) return
      if ((await fs.stat('final.bin')) === null || (await fs.stat(beforeMove.path)) !== null) return
      await recreate(
        beforeMove.path,
        new Uint8Array(Buffer.from(scenario % 2 ? 'old' : 'new local bytes')),
        beforeMove.mtime
      )
    }
    await sync(scenario % 2, recreateMovedSource)
    await recreateMovedSource()
    await sync(1 - (scenario % 2))
    const finalPath = (await head(newer.file_id)).path

    const deletions: [number, typeof left][] =
      scenario % 2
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
      const originalBytes = await fs.read(current.path)
      const deletion = {
        op: 'delete' as const,
        file_id: current.file_id,
        base_version_id: current.version_id,
      }
      if (remoteOnly) await commitRemote([deletion])
      else {
        await fs.remove(current.path)
        allowed.push(deletion)
      }
      await sync(index)
      if (scenario % 3 !== 2) {
        const data = scenario % 2 ? originalBytes : Buffer.from('local recreation')
        await recreate(current.path, new Uint8Array(data), current.mtime)
      }
      await sync(1 - index)
      for (const state of states) expect(await state.byFileId(original.file_id)).toBeNull()
    }
    for (const index of [0, 1]) expect((await sync(index)).pull.held).toEqual([])
    for (const op of attempts) expect(allowed).toContainEqual(op)
    for (const engine of engines) expect(engine.status.waitingFiles ?? []).toEqual([])
    const final = await remote.manifest()
    expect(new Set(final.items.map((item) => item.path))).toEqual(
      new Set([finalPath, ...recreations.keys()])
    )
    for (const [path, content] of recreations) {
      expect(await fs.read(path)).toEqual(content)
      const file = final.items.find((item) => item.path === path)!
      expect(await remote.content(file.file_id)).toEqual(Buffer.from(content))
      for (const state of states) expect(await state.byFileId(file.file_id)).toMatchObject({ path })
    }
    expect(await fs.read(finalPath)).toEqual(new Uint8Array(preserved))
    expect(
      new Set([...fs.snapshot().keys()].filter((path) => !path.startsWith('.abele-sync/')))
    ).toEqual(new Set([finalPath, ...recreations.keys()]))
    if (cut) expect(scheduler.epoch, cut).toBe(1)
    return savedSteps
  } finally {
    await stop()
    // Reuse the production server for a shard, with no live members shared
    // between stories. Each new pair joins at a fresh manifest fence.
    const active = (await remote.manifest()).items
    if (active.length)
      await commitRemote(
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
    // Keep the experiment fixed within a shard so its available cuts can be
    // measured once. Use the reference scenario for cuts the variant lacks.
    const variant = (Math.floor((start - 1) / 20) % 12) + 1
    const available = new Set(variant === 1 ? points : await story(server, variant))
    for (let seed = start; seed < start + count; seed++) {
      const cut = points[(seed - 1) % points.length]!
      try {
        const scenario = available.has(cut) ? variant : 1
        await story(server, seed, cut, scenario)
      } catch (error) {
        throw new Error(`peer story seed ${seed}, cut ${cut}`, { cause: error })
      }
    }
  } finally {
    await server.close()
  }
}, 120_000)
