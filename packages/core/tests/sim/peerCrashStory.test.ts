import { decodePullIntent, matchesPendingPullInstallation } from '../../src/pullRecovery.js'
import { retainedVictimMatches, retentionSnapshot } from '../../src/removalRetention.js'
import { DEPARTURE_MARK, loadDepartureMarks } from '../../src/departureMarks.js'
import {
  currentHeadOwners,
  lookupReconciliation,
  reconciliationById,
} from '../../src/pullReconciliation.js'

import { TransferBudget, type AtomicStage } from '../../src/streaming.js'
import type { StateStore } from '../../src/state.js'
import { AsyncLocalStorage } from 'node:async_hooks'
import { expect, it } from 'vitest'
import type { CommitOp, CommitOpResult, V2CommitOp } from '@abele/sync-protocol'
import { V2SyncClient } from '@abele/sync-server/tests/helpers/v2SyncClient.js'
import {
  SyncEngine,
  V2EngineClient,
  peerEffectQueue,
  selectiveDefaults,
  sha256,
  type EngineClient,
  type FileSystem,
  type PeerPublication,
} from '../../src/index.js'
import { DurableStateStore } from './durableState.js'
import {
  lookupPublication,
  publicationKey,
  savePublication,
  savedPublications,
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
const diskSaves = new Set<PropertyKey>([
  'conditionalFile',
  'writeAtomic',
  'remove',
  'move',
  'moveDirectory',
  'mkdir',
  'removeDirectory',
])

/** Crash after a durable root effect. Transaction-private writes are not
 * durable, but a separate cut exercises the pending transaction's rollback. */
function traceSaves<T extends object>(
  adapter: T,
  scheduler: SimScheduler,
  saves: ReadonlySet<PropertyKey>,
  kind: 'disk' | 'state',
  assertTurn?: () => void,
  tracePushCache = false
): T {
  const epoch = scheduler.epoch
  return new Proxy(adapter, {
    get(target, key) {
      const value = Reflect.get(target, key)
      if (typeof value !== 'function') return value
      if (kind === 'disk' && (key === 'beginAtomicWrite' || key === 'reopenStage'))
        return async (...argsOfStage: unknown[]) => {
          const stage = (await Reflect.apply(value, target, argsOfStage)) as AtomicStage
          if (key === 'beginAtomicWrite' && saves.has(key))
            await scheduler.point('saved.disk.stage.allocate', epoch)
          return {
            ...stage,
            get offset() {
              return stage.offset
            },
            commit: async (signal?: AbortSignal) => {
              assertTurn?.()
              await stage.commit(signal)
              await scheduler.point('saved.disk.stage.commit', epoch)
            },
            append: async (...args: Parameters<AtomicStage['append']>) => {
              await stage.append(...args)
              const point =
                tracePushCache && argsOfStage[4] === 'push-cache'
                  ? 'saved.disk.push-cache.append'
                  : 'saved.disk.stage.append'
              await scheduler.point(point, epoch)
            },
            seal: async (...args: Parameters<AtomicStage['seal']>) => {
              await stage.seal(...args)
              await scheduler.point('saved.disk.stage.seal', epoch)
            },
            discard: async () => {
              await stage.discard()
              await scheduler.point('saved.disk.stage.discard', epoch)
            },
          }
        }
      if (!saves.has(key)) return value.bind(target)
      return async (...args: unknown[]) => {
        assertTurn?.()
        const result: unknown = await Reflect.apply(value, target, args)
        if (result !== false) await scheduler.point(`saved.${kind}.${String(key)}`, epoch)
        return result
      }
    },
  })
}

function guardedQueue() {
  const turn = peerEffectQueue()
  const active = new AsyncLocalStorage<boolean>()
  const guardedTurn =
    <T>(work: () => Promise<T>) =>
    async () => {
      return active.run(true, work)
    }
  const withEffectTurn = Object.assign(
    <T>(work: () => Promise<T>, signal?: AbortSignal) => turn(guardedTurn(work), signal),
    {
      recover: <T>(work: () => Promise<T>, signal?: AbortSignal) =>
        turn.recover(guardedTurn(work), signal),
    }
  )
  return { active, withEffectTurn }
}

async function story(
  server: Awaited<ReturnType<typeof simServer>>,
  seed: number,
  cut?: string,
  scenario = seed,
  reviewClock?: SimScheduler,
  peerRemoval?: 'removed for good' | 'added later with a new ledger'
): Promise<string[]> {
  const scheduler = new SimScheduler(seed)
  const remote = new V2SyncClient(server.token, server.fetch)
  let fs = new MemoryStreamingFS(scheduler)
  let states = [new DurableStateStore(scheduler), new DurableStateStore(scheduler)]
  const { active, withEffectTurn } = guardedQueue()
  let duringDownload: (() => Promise<void>) | undefined
  const allowed: CommitOp[] = []
  const attempts: CommitOp[] = []
  let downloads = 0
  let pageSize = 1000
  let unavailable: string | undefined
  let beforeCommit: (() => Promise<void>) | undefined
  const makeEngine = (index: number, shared = true) => {
    const epoch = scheduler.epoch
    const transport = new V2EngineClient(server.token, {
      fetch: (input, init) => {
        expect(active.getStore()).toBeUndefined()
        return server.fetch(input, init)
      },
    })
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
            const race = beforeCommit
            beforeCommit = undefined
            await race?.()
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
      fs: traceSaves(fs, scheduler, diskSaves, 'disk', () =>
        expect(active.getStore()).toBe(shared ? true : undefined)
      ),
      state: traceSaves(states[index]!, scheduler, stateSaves, 'state'),
      selective: selectiveDefaults(),
      deleteGuard: false,
      log: process.env.PEER_STORY_TRACE ? (line) => console.info(index, line) : undefined,
      peerPublications: shared
        ? {
            withEffectTurn,
            ...(peerRemoval ? { reconciliationOwner: 'connection-' + index } : {}),
            lookup: (key) =>
              'path' in key && key.path === unavailable
                ? Promise.resolve({ status: 'unavailable' })
                : lookupPublication(fs, states[1 - index]!, key, true),
            record: (tx, record) => savePublication(fs, tx, record),
          }
        : undefined,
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
      engines = [makeEngine(0), makeEngine(1)]
      await afterCrash?.()
      return await engines[index]!.sync()
    } finally {
      scheduler.cut = undefined
      const observed = scheduler.points.slice(from)
      const filter =
        process.env.PEER_STORY_ACKS === '1'
          ? /^acknowledged\.commit#/
          : /^(saved\.|state\.commit#|acknowledged\.commit#)/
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
  const armCut = (label: string) => {
    remainingCut =
      label + '#' + (1 + scheduler.points.filter((p) => p.startsWith(label + '#')).length)
  }
  const modify = async (id: string, value: string) =>
    commitRemote([
      {
        op: 'modify',
        file_id: id,
        base_version_id: (await head(id)).version_id,
        ...(await remote.upload(Buffer.from(value))),
        mtime: 2000,
      },
    ])
  const reviewEvents = async () => {
    const index = Math.floor(seed / 4) % 2
    const kind = (seed - 1) % 4
    const variant = Math.floor((seed - 1) / 4)
    const source = kind === 0 && variant % 3 === 2 ? 'folder/a.md' : 'a.md'
    const target = kind === 3 || (kind === 0 && variant % 3 === 0) ? 'b.md' : 'renamed/a.md'
    const original =
      'Original paragraph with enough shared text to identify a local rename.\n'.repeat(4)
    const edit = original + 'New paragraph.\n'
    const file = await create(source, original)
    const witness =
      kind === 0 && variant % 3 === 2 && variant % 2 !== 0
        ? await create('folder/witness.bin', 'Unchanged folder member')
        : null
    await sync(index)
    await sync(1 - index)
    if (kind === 0) {
      if (variant % 3 === 2) await fs.moveDirectory('folder', 'renamed')
      else await fs.move(source, target)
      const content = variant % 2 === 0 ? original : edit
      if (content !== original) await fs.writeAtomic(target, Buffer.from(content), 2000)
      // The directory matcher needs an unchanged descendant before it can
      // distinguish the renamed tree from a replacement with similar names.
      if (witness) await fs.move('renamed/witness.bin', '.abele-sync/story-witness')
      unavailable = target
      await sync(index)
      expect(attempts.filter((op) => op.op === 'delete')).toEqual([])
      unavailable = undefined
      if (witness) {
        await fs.move('.abele-sync/story-witness', 'renamed/witness.bin')
        // Let the retry timer expire using the same clock as the engine.
        reviewClock!.time += 30_000
      }
      await sync(index)
      await sync(1 - index)
      expect(await head(file.file_id)).toMatchObject({ path: target })
      if (witness)
        expect(await head(witness.file_id)).toMatchObject({ path: 'renamed/witness.bin' })
      expect(
        (await remote.manifest()).items
          .filter((item) => item.kind !== 'directory')
          .map((item) => item.path)
          .sort()
      ).toEqual(witness ? [target, 'renamed/witness.bin'] : [target])
      expect(await remote.content(file.file_id)).toEqual(Buffer.from(content))
    } else if (kind === 1) {
      const before = (await fs.stat(source))!
      const identity = await fs.fileIdentity(source)
      const copy = `renamed/a (Conflicted copy local ${(await sha256(Buffer.from(original))).slice(0, 16)}).md`
      const obstructed = variant % 2 !== 0
      await move(file.file_id, target)
      await modify(file.file_id, edit)
      let replacement: string | null = null
      const replace = async () => {
        expect(await fs.stat(source)).toBeNull()
        expect(await fs.fileIdentity(target)).toBe(identity)
        await fs.writeAtomic(target, Buffer.from(original), before.mtime)
        if (obstructed) await fs.writeAtomic(copy, Buffer.from('Independent conflict copy'), 3000)
        replacement = await fs.fileIdentity(target)
        expect(replacement).not.toBe(identity)
      }
      if (variant % 4 === 3) {
        scheduler.hook = async (point) => {
          if (!point.startsWith('saved.disk.conditionalFile#')) return
          scheduler.hook = undefined
          await replace()
        }
        await sync(index)
      } else {
        armCut('saved.disk.conditionalFile')
        await sync(index, replace)
      }
      expect(replacement).not.toBeNull()
      const copies = [...fs.snapshot()].filter(([, bytes]) =>
        Buffer.from(bytes).equals(Buffer.from(original))
      )
      expect(copies.length, 'the independently recreated object survives').toBeGreaterThan(0)
      const preserved = copies.map(([path]) => path)
      const objects = await Promise.all(preserved.map((path) => fs.fileIdentity(path)))
      expect(objects).toContain(replacement)
      await sync(index)
      await sync(1 - index)
      expect(await fs.read(target)).toEqual(new Uint8Array(Buffer.from(edit)))
      expect(Buffer.from(await fs.read(preserved[objects.indexOf(replacement)]!))).toEqual(
        Buffer.from(original)
      )
      if (obstructed)
        expect(Buffer.from(await fs.read(copy))).toEqual(Buffer.from('Independent conflict copy'))
    } else if (kind === 2) {
      await modify(file.file_id, edit)
      armCut('fs.conditionalFile')
      if (peerRemoval) {
        await sync(index, async () => {
          expect(await states[index]!.getMeta('pull-write:' + file.file_id)).not.toBeNull()
          expect(await states[index]!.metadataKeys('reconciliation:v1:file:')).toHaveLength(1)
          await stop()
          engines[index] = makeEngine(index, false)
        })
        expect(scheduler.epoch).toBe(1)
        expect(await states[index]!.metadataKeys('reconciliation:v1:')).toEqual([])
        const local = Buffer.from('Independent edit after removing the peer')
        await fs.writeAtomic(source, local, 3000)
        expect((await sync(index)).pull.held).toEqual([])
        expect(await remote.content(file.file_id)).toEqual(local)
        if (peerRemoval === 'added later with a new ledger') {
          await stop()
          states[1 - index] = new DurableStateStore(scheduler)
          engines = [makeEngine(0), makeEngine(1)]
          expect((await sync(1 - index)).pull.held).toEqual([])
          expect(await states[1 - index]!.byFileId(file.file_id)).toMatchObject({
            path: source,
            sha: await sha256(local),
          })
        }
        expect(Buffer.from(await fs.read(source))).toEqual(local)
        expect(attempts.filter((op) => op.op === 'delete')).toEqual([])
        return savedSteps
      }
      await sync(index, async () => {
        expect(await states[index]!.getMeta('pull-write:' + file.file_id)).not.toBeNull()
        const current = await head(file.file_id)
        if (variant % 2 === 0)
          await commitRemote([
            { op: 'delete', file_id: file.file_id, base_version_id: current.version_id },
          ])
        else await move(file.file_id, target)
        await engines[1 - index]!.sync()
      })
      for (const owner of [index, 1 - index]) {
        expect((await sync(owner)).pull.held).toEqual([])
        expect(await states[owner]!.metadataKeys('pull-write:')).toEqual([])
      }
    } else {
      await fs.writeAtomic(source, Buffer.from(edit), 2000)
      beforeCommit = async () => {
        await move(file.file_id, target)
        await fs.writeAtomic(target, Buffer.from('Independent destination'), 2000)
      }
      let victim: string | undefined
      const boundary = ['saved.disk.conditionalFile#', 'saved.disk.writeAtomic#', 'state.commit#'][
        variant % 3
      ]!
      scheduler.hook = async (point) => {
        if (!point.startsWith(boundary)) return
        victim = [...fs.snapshot().keys()].find((path) => path.endsWith('/victim'))
        if (victim) scheduler.crash()
      }
      remainingCut = 'capture inside verdict transaction'
      await sync(index, async () => {
        scheduler.hook = undefined
        expect(victim).toBeDefined()
        await fs.writeAtomic(victim!, Buffer.from('Late write to captured file'), 3000)
        await fs.move(target, 'conflict-copy.md')
      })
      expect(victim).toBeDefined()
      await sync(1 - index)
      await sync(index)
      expect(
        [...fs.snapshot()]
          .filter(([path]) => !path.startsWith('.abele-sync/'))
          .map(([, bytes]) => Buffer.from(bytes).toString())
      ).toContain('Late write to captured file')
      expect(await fs.stat(victim!)).toBeNull()
      expect(Buffer.from(await fs.read('conflict-copy.md'))).toEqual(
        Buffer.from('Independent destination')
      )
    }
    expect(attempts.filter((op) => op.op === 'delete')).toEqual([])
    for (const engine of engines) expect(engine.status.waitingFiles ?? []).toEqual([])
    return savedSteps
  }
  try {
    if (reviewClock) return await reviewEvents()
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
    const files = active.filter((item) => item.kind !== 'directory')
    if (files.length)
      await commitRemote(
        files.map((item) => ({
          op: 'delete',
          file_id: item.file_id,
          base_version_id: item.version_id,
        }))
      )
    for (const dir of active.filter((item) => item.kind === 'directory').reverse()) {
      const result = await remote.commit([
        {
          op: 'delete_directory',
          file_id: dir.file_id,
          base_version_id: dir.version_id,
          empty_only: true,
        },
      ])
      expect(result.results[0]?.status).toBe('applied')
    }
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

async function concurrentStory(
  server: Awaited<ReturnType<typeof simServer>>,
  seed: number,
  varyHost = false,
  varyNetwork = false
) {
  const scheduler = new SimScheduler(seed)
  const remote = new V2SyncClient(server.token, server.fetch)
  let fs = new MemoryStreamingFS(scheduler)
  const count = seed % 4 === 0 ? 3 : 2
  let states = Array.from({ length: count }, () => new DurableStateStore(scheduler))
  const { active, withEffectTurn } = guardedQueue()
  const sent: CommitOp[] = []
  let killEngine = false
  let singleCrash = false
  const remoteOnly = seed % 3 === 0
  const crashIndex = seed % count
  const dimensions = new SimScheduler(seed ^ 0x4abc92)
  const prefetchBytes = varyHost ? [0, 3, 64][Math.floor(dimensions.random() * 3)] : undefined
  const withIdentity = !varyHost || dimensions.random() < 0.5
  const delays = states.map(() => Math.floor(dimensions.random() * 4))
  const failures = states.map(() => 1 + Math.floor(dimensions.random() * 8))
  const offlinePeer = Math.floor(dimensions.random() * count)
  const absentPeer = (offlinePeer + 1) % count
  const absentRounds = 6 + Math.floor(dimensions.random() * 5)
  let outageRound = -1
  const offlineAttempts = new Set<number>()
  const offline = new TypeError('simulated peer offline')
  const dropped = new TypeError('simulated request failure')
  let starting = varyNetwork
  const checkNetworkFailures = (results: PromiseSettledResult<unknown>[]) => {
    for (const result of results) {
      if (result.status !== 'rejected') continue
      if (result.reason?.cause !== offline && result.reason?.cause !== dropped) throw result.reason
    }
  }
  const create = async (path: string, value: string) => {
    const result = await remote.create(path, value)
    if (result.status !== 'applied') throw new Error('test create failed')
    return result.file_id
  }
  const commit = async (op: V2CommitOp) => {
    const result = await remote.commit([op])
    expect(result.results[0]?.status).toBe('applied')
  }
  const head = async (id: string) => {
    const row = (await remote.manifest()).items.find((item) => item.file_id === id)
    if (!row) throw new Error('missing test file')
    return row
  }
  const move = async (id: string, to_path: string) =>
    commit({ op: 'move', file_id: id, base_version_id: (await head(id)).version_id, to_path })
  const makeEngine = (index: number) => {
    const epoch = scheduler.epoch
    let request = 0
    let outageRequest = 0
    const transport = new V2EngineClient(server.token, {
      fetch: async (input, init) => {
        expect(active.getStore()).toBeUndefined()
        request++
        if ((varyHost || varyNetwork) && (request + index - 1) % 4 === delays[index])
          await new Promise<void>((resolve) => setImmediate(resolve))
        await scheduler.point(`client.${index}.request`, epoch)
        if (starting && index === offlinePeer) throw offline
        if (varyNetwork && outageRound >= 0) {
          if (index === offlinePeer && outageRound < 2) {
            offlineAttempts.add(outageRound)
            throw offline
          }
          if (++outageRequest === failures[index]) throw dropped
        }
        const reply = await server.fetch(input, init)
        await scheduler.point(`client.${index}.response`, epoch)
        if (killEngine && index === crashIndex && String(input).includes('/changes')) {
          killEngine = false
          singleCrash = true
          throw new EpochError()
        }
        return reply
      },
    })
    const commitRaw = transport.commitRaw.bind(transport)
    transport.commitRaw = (...args) => {
      sent.push(...args[0])
      return commitRaw(...args)
    }
    const observedFs = traceSaves(fs, scheduler, diskSaves, 'disk', () =>
      expect(active.getStore()).toBe(true)
    )
    const publicationFs = withIdentity ? fs : { stat: fs.stat.bind(fs), read: fs.read.bind(fs) }
    return new SyncEngine({
      client: transport,
      fs: withIdentity
        ? observedFs
        : new Proxy(observedFs, {
            get: (target, key) => (key === 'fileIdentity' ? undefined : Reflect.get(target, key)),
          }),
      state: traceSaves(states[index]!, scheduler, stateSaves, 'state'),
      prefetchBytes,
      selective: selectiveDefaults(),
      deleteGuard: false,
      log: process.env.PEER_STORY_TRACE ? (line) => console.info(index, line) : undefined,
      peerPublications: {
        withEffectTurn,
        record: (tx, publication) => {
          expect(active.getStore()).toBe(true)
          return savePublication(publicationFs, tx, publication)
        },
        async lookup(key) {
          const found = await Promise.all(
            states.flatMap((state, owner) =>
              owner === index ? [] : [lookupPublication(publicationFs, state, key, true)]
            )
          )
          const proofs = found.filter(
            (one): one is Extract<PeerPublication, { revision: string }> => 'revision' in one
          )
          return (
            proofs.sort((a, b) => b.seq - a.seq)[0] ??
            found.find((one) => one.status === 'unavailable') ?? { status: 'none' }
          )
        },
      },
    })
  }
  let engines = states.map((_, index) => makeEngine(index))
  const stop = () => Promise.all(engines.map((engine) => engine.stop()))
  const round = () => Promise.allSettled(engines.map((engine) => engine.sync()))
  try {
    const a = await create('a.bin', 'aaa')
    const b = await create('b.bin', 'bbb')
    const obsolete = await create('renewed.bin', 'obsolete')
    if (starting) {
      const startup = await round()
      checkNetworkFailures(startup)
      expect(startup[offlinePeer]?.status).toBe('rejected')
      starting = false
    }
    const baseline = await round()
    for (const result of baseline) if (result.status === 'rejected') throw result.reason
    if (!withIdentity) {
      const publications = (await Promise.all(states.map(savedPublications))).flat()
      const installed = publications.filter((row) => row.status === 'published')
      expect(installed.length).toBeGreaterThan(0)
      for (const row of installed) {
        expect(row.object).toBeNull()
        expect(row.stamp).toBeDefined()
      }
    }
    await commit({
      op: 'delete',
      file_id: obsolete,
      base_version_id: (await head(obsolete)).version_id,
    })
    await create('renewed.bin', 'renewed')
    const edit = async () =>
      commit({
        op: 'modify',
        file_id: a,
        base_version_id: (await head(a)).version_id,
        ...(await remote.upload(Buffer.from('edited'))),
        mtime: 2000,
      })
    if (seed % 3 === 0) await edit()
    await move(a, 'temp.bin')
    await move(b, 'a.bin')
    if (seed % 3 === 1) await edit()
    await move(a, 'b.bin')
    if (seed % 3 === 2) await edit()
    await create('temp.bin', 'replacement')

    if (seed % 2 === 0) {
      const staged = prefetchBytes === 0 || prefetchBytes === 3
      const effect = staged ? 'stage.commit' : 'conditionalFile'
      const label = `saved.disk.${effect}#`
      const saved = scheduler.points.filter((point) => point.startsWith(label))
      scheduler.cut = `${label}${saved.length + 1 + (staged ? 0 : (seed / 2) % 3)}`
    } else killEngine = true
    const interrupted = await round()
    expect(interrupted.some((result) => result.status === 'rejected')).toBe(true)
    if (seed % 2 === 0) {
      expect(scheduler.epoch).toBe(1)
      await stop()
      scheduler.cut = undefined
      fs = fs.reopen()
      states = states.map((state) => state.reopen())
      const claimed = new Set<string>()
      for (const state of states) {
        for (const key of await state.metadataKeys('pull-write:')) {
          const intent = JSON.parse((await state.getMeta(key))!) as {
            from: string | null
            target: string
          }
          for (const path of new Set([intent.from, intent.target])) {
            if (path === null) continue
            expect(claimed.has(path), `second intent for ${path}`).toBe(false)
            claimed.add(path)
          }
        }
      }
      engines = states.map((_, index) => makeEngine(index))
    } else {
      expect(singleCrash).toBe(true)
      await engines[crashIndex]!.stop()
      engines[crashIndex] = makeEngine(crashIndex)
    }
    if (!remoteOnly)
      await fs.writeAtomic('personal.bin', new TextEncoder().encode('local bytes'), 3000)
    if (varyNetwork) {
      await engines[absentPeer]!.stop()
      for (outageRound = 0; outageRound < absentRounds; outageRound++) {
        checkNetworkFailures(
          await Promise.allSettled(
            engines.flatMap((engine, index) => (index === absentPeer ? [] : [engine.sync()]))
          )
        )
      }
      outageRound = -1
      engines[absentPeer] = makeEngine(absentPeer)
      expect([...offlineAttempts]).toEqual([0, 1])
    }
    let synced = false
    for (let attempt = 0; attempt < 5; attempt++) {
      const results = await round()
      for (const result of results) if (result.status === 'rejected') throw result.reason
      const manifest = await remote.manifest()
      const rows = await Promise.all(
        states.map((state) =>
          Promise.all(manifest.items.map((file) => state.byFileId(file.file_id)))
        )
      )
      if (
        results.every(
          (result) =>
            result.status === 'fulfilled' &&
            result.value.pull.held.length === 0 &&
            !result.value.secondPull?.held.length
        ) &&
        engines.every((engine) => !engine.status.waitingFiles?.length) &&
        rows.every((ledger) =>
          ledger.every(
            (row, i) =>
              row?.path === manifest.items[i]!.path &&
              row.versionId === manifest.items[i]!.version_id
          )
        ) &&
        manifest.items.length === (remoteOnly ? 4 : 5)
      ) {
        synced = true
        const published = new Set(manifest.items.map((row) => row.path))
        expect(
          new Set([...fs.snapshot().keys()].filter((path) => !path.startsWith('.abele-sync/')))
        ).toEqual(published)
        for (const state of states) {
          const paths = new Set<string>()
          for await (const row of state.all()) paths.add(row.path)
          expect(paths).toEqual(published)
          expect(await state.metadataKeys('pull-write:')).toEqual([])
        }
        for (const row of manifest.items)
          expect(await fs.read(row.path)).toEqual(new Uint8Array(await remote.content(row.file_id)))
        break
      }
    }
    if (!synced && process.env.PEER_STORY_TRACE) {
      for (const [index, state] of states.entries()) {
        const intents = await state.metadataKeys('pull-write:')
        console.info(
          index,
          'pending pulls',
          await Promise.all(intents.map((key) => state.getMeta(key)))
        )
      }
    }
    expect(synced, 'all ledgers settled in five rounds').toBe(true)
    expect(await fs.read('a.bin')).toEqual(new Uint8Array(Buffer.from('bbb')))
    expect(await fs.read('b.bin')).toEqual(new Uint8Array(Buffer.from('edited')))
    expect(await fs.read('temp.bin')).toEqual(new Uint8Array(Buffer.from('replacement')))
    expect(await fs.read('renewed.bin')).toEqual(new Uint8Array(Buffer.from('renewed')))
    if (remoteOnly) expect(sent).toEqual([])
    else {
      expect(await fs.read('personal.bin')).toEqual(new Uint8Array(Buffer.from('local bytes')))
      expect(sent.every((op) => op.op === 'create' && op.path === 'personal.bin')).toBe(true)
    }
  } finally {
    await stop()
    for (const row of (await remote.manifest()).items)
      await commit({ op: 'delete', file_id: row.file_id, base_version_id: row.version_id })
  }
}

it.each([1, 2, 3, 4, 5, 6])(
  'recovers an interrupted standalone update without a peer port (seed %i)',
  async (seed) => {
    const scheduler = new SimScheduler(seed)
    const server = await simServer(new SimScheduler(1), { memoryDatabase: true })
    const remote = new V2SyncClient(server.token, server.fetch)
    let fs = new MemoryStreamingFS(scheduler)
    let state = new DurableStateStore(scheduler)
    const prefetchBytes = [0, 3, 64][(seed - 1) % 3]!
    const sent: CommitOp[] = []
    const open = () => {
      const client = new V2EngineClient(server.token, { fetch: server.fetch })
      const commit = client.commitRaw.bind(client)
      client.commitRaw = (...args) => {
        sent.push(...args[0])
        return commit(...args)
      }
      const observed = traceSaves(fs, scheduler, diskSaves, 'disk')
      return new SyncEngine({
        client,
        fs:
          seed < 4
            ? observed
            : new Proxy(observed, {
                get: (target, key) =>
                  key === 'fileIdentity' ? undefined : Reflect.get(target, key),
              }),
        state: traceSaves(state, scheduler, stateSaves, 'state'),
        prefetchBytes,
        selective: selectiveDefaults(),
        deleteGuard: false,
      })
    }
    let engine = open()
    try {
      const created = await remote.create('note.bin', 'old')
      if (created.status !== 'applied') throw new Error('test create failed')
      const update = async (version: string, text: string) => {
        const reply = await remote.commit([
          {
            op: 'modify',
            file_id: created.file_id,
            base_version_id: version,
            ...(await remote.upload(Buffer.from(text))),
            mtime: scheduler.now(),
          },
        ])
        const result = reply.results[0]
        if (result?.status !== 'applied') throw new Error('test update failed')
        return result.version_id
      }
      await engine.sync()
      const interrupted = await update(created.version_id, 'interrupted')
      const effect = prefetchBytes < 'interrupted'.length ? 'stage.commit' : 'conditionalFile'
      const boundary = `saved.disk.${effect}#`
      scheduler.cut = boundary + (1 + scheduler.points.filter((p) => p.startsWith(boundary)).length)
      await expect(engine.sync()).rejects.toThrow()
      expect(scheduler.epoch).toBe(1)
      await engine.stop()
      scheduler.cut = undefined
      fs = fs.reopen()
      state = state.reopen()
      expect(await state.metadataKeys('pull-write:')).toHaveLength(1)
      const latest = await update(interrupted, 'latest')
      engine = open()
      const report = await engine.sync()
      expect(report.pull.held).toEqual([])
      expect(await state.metadataKeys('pull-write:')).toEqual([])
      expect(await state.byFileId(created.file_id)).toMatchObject({ versionId: latest })
      expect(await fs.read('note.bin')).toEqual(new TextEncoder().encode('latest'))
      expect(sent).toEqual([])
    } finally {
      await engine.stop()
      await server.close()
    }
  },
  120_000
)
const concurrentStart = Number(process.env.PEER_CONCURRENT_START ?? 1)
const concurrentCount = Number(process.env.PEER_CONCURRENT_COUNT ?? 4)
const concurrentShardSize = Number(process.env.PEER_CONCURRENT_SHARD_SIZE ?? 20)
if (!Number.isSafeInteger(concurrentShardSize) || concurrentShardSize < 1)
  throw new Error('PEER_CONCURRENT_SHARD_SIZE must be a positive integer')
const concurrentShards = Array.from(
  { length: Math.ceil(concurrentCount / concurrentShardSize) },
  (_, index) => {
    const offset = index * concurrentShardSize
    const start = concurrentStart + offset
    return [start, start + Math.min(concurrentCount - offset, concurrentShardSize) - 1] as const
  }
)

it('a peer delete and replacement settle on a host without file identities (seed 1)', async () => {
  const server = await simServer(new SimScheduler(1), { memoryDatabase: true })
  try {
    await concurrentStory(server, 1, true)
  } finally {
    await server.close()
  }
}, 120_000)

it('returning peers settle an interrupted rename chain after an outage (seed 2)', async () => {
  const server = await simServer(new SimScheduler(1), { memoryDatabase: true })
  try {
    await concurrentStory(server, 2, false, true)
  } finally {
    await server.close()
  }
}, 120_000)

it.each(concurrentShards)(
  'converges concurrent two- and three-engine crash stories (%i–%i)',
  async (start, end) => {
    const server = await simServer(new SimScheduler(1), { memoryDatabase: true })
    try {
      for (let seed = start; seed <= end; seed++) {
        try {
          await concurrentStory(
            server,
            seed,
            process.env.PEER_CONCURRENT_VARY_HOST === '1',
            process.env.PEER_CONCURRENT_VARY_NETWORK === '1'
          )
        } catch (error) {
          throw new Error(`concurrent peer story seed ${seed}`, { cause: error })
        }
      }
    } finally {
      await server.close()
    }
  },
  120_000
)

it.each([true, false])(
  'keeps standalone metadata enumeration within the released idle cycle budget (listStages=%s)',
  async (listStages) => {
    const clock = new SimScheduler(1)
    const server = await simServer(clock, { memoryDatabase: true })
    const fs = new MemoryStreamingFS(clock)
    if (!listStages) Object.defineProperty(fs, 'listStages', { value: undefined })
    const state = new DurableStateStore(clock)
    const enumerate = state.metadataKeys.bind(state)
    const enumerated: string[] = []
    state.metadataKeys = (prefix) => {
      enumerated.push(prefix)
      return enumerate(prefix)
    }
    const engine = new SyncEngine({
      client: new V2EngineClient(server.token, { fetch: server.fetch }),
      fs,
      state,
      selective: selectiveDefaults(),
    })
    try {
      await engine.sync()
      enumerated.length = 0
      await engine.sync()
      expect(enumerated).toHaveLength(8)
    } finally {
      await engine.stop()
      await server.close()
    }
  }
)

it.each(['removed for good', 'added later with a new ledger'] as const)(
  'releases an interrupted update when the peer is %s',
  async (action) => {
    const clock = new SimScheduler(1)
    const server = await simServer(clock, { memoryDatabase: true })
    try {
      await story(server, 3, undefined, 3, clock, action)
    } finally {
      await server.close()
    }
  },
  120_000
)

const reviewStart = Number(process.env.PEER_REVIEW_START ?? 1)
const reviewCount = Number(process.env.PEER_REVIEW_COUNT ?? 4)
const reviewShardSize = Number(process.env.PEER_REVIEW_SHARD_SIZE ?? (reviewCount <= 4 ? 1 : 20))
const reviewShards = Array.from(
  { length: Math.ceil(reviewCount / reviewShardSize) },
  (_, index) => {
    const offset = index * reviewShardSize
    return [
      reviewStart + offset,
      reviewStart + Math.min(reviewCount, offset + reviewShardSize) - 1,
    ] as const
  }
)

it.each(reviewShards)(
  'converges peer evidence stories (%i–%i)',
  async (start, end) => {
    const clock = new SimScheduler(1)
    const server = await simServer(clock, { memoryDatabase: true })
    try {
      for (let seed = start; seed <= end; seed++) {
        try {
          await story(server, seed, undefined, seed, clock)
        } catch (error) {
          throw new Error('peer evidence story seed ' + seed, { cause: error })
        }
      }
    } finally {
      await server.close()
    }
  },
  120_000
)

async function matchesTrackedRecreation(
  path: string,
  content: Uint8Array,
  baseline: { path: string; size: number | null; sha: string | null },
  pathKey: (path: string) => string = (path) => path
): Promise<boolean> {
  return (
    pathKey(path) === pathKey(baseline.path) &&
    content.length === baseline.size &&
    (await sha256(content)) === baseline.sha
  )
}

function expectVisibleEdit(visible: Uint8Array[], edited: Uint8Array): void {
  expect(visible).toContainEqual(edited)
}

it('keeps a differing byte subject to the visible-edit oracle', async () => {
  const tracked = new TextEncoder().encode('original content')
  const baseline = { path: 'Name.bin', size: tracked.length, sha: await sha256(tracked) }
  const edited = tracked.slice()
  edited[0] = edited[0]! ^ 1
  expect(await matchesTrackedRecreation(baseline.path, tracked, baseline)).toBe(true)
  expect(await matchesTrackedRecreation(baseline.path, edited, baseline)).toBe(false)
  expect(await matchesTrackedRecreation('vacated.bin', tracked, baseline)).toBe(false)
  const fs = MemoryStreamingFS.caseInsensitive(new SimScheduler(1))
  const pathKey = fs.pathKey.bind(fs)
  expect(await matchesTrackedRecreation('name.bin', tracked, baseline, pathKey)).toBe(true)
  expect(await matchesTrackedRecreation('name.bin', edited, baseline, pathKey)).toBe(false)
  expect(await matchesTrackedRecreation('vacated.bin', tracked, baseline, pathKey)).toBe(false)
  expect(() => expectVisibleEdit([tracked], edited)).toThrow()
  const pending = { ...baseline, path: 'pending.bin' }
  expect(await matchesTrackedRecreation(pending.path, tracked, pending)).toBe(true)
  expect(await matchesTrackedRecreation(pending.path, edited, pending)).toBe(false)
  expect(await matchesTrackedRecreation(baseline.path, tracked, pending)).toBe(false)
  expect(await matchesTrackedRecreation(pending.path, tracked, { ...pending, sha: null })).toBe(
    false
  )
  expectVisibleEdit([edited], edited)
})

function expectOneExactRecoveryCopy(
  copies: readonly { path: string; sha: string | null; size: number | null }[],
  baseline: { path: string; sha: string | null; size: number | null },
  converged: boolean,
  alternatePath?: string
): void {
  expect(converged).toBe(true)
  expect(copies.length).toBeLessThanOrEqual(1)
  for (const copy of copies) {
    expect(copy).toMatchObject({
      ...baseline,
      path:
        alternatePath !== undefined && copy.path === alternatePath ? alternatePath : baseline.path,
    })
  }
}

it('bounds the interrupted-create exception to one converged exact copy', () => {
  const baseline = { path: 'old.bin', sha: 'original', size: 16 }
  expectOneExactRecoveryCopy([baseline], baseline, true)
  expect(() => expectOneExactRecoveryCopy([baseline, baseline], baseline, true)).toThrow()
  expect(() =>
    expectOneExactRecoveryCopy([{ ...baseline, sha: 'changed' }], baseline, true)
  ).toThrow()
  expect(() =>
    expectOneExactRecoveryCopy([{ ...baseline, path: 'other.bin' }], baseline, true)
  ).toThrow()
  expect(() => expectOneExactRecoveryCopy([baseline], baseline, false)).toThrow()
})

it('checks either evidenced move name and rejects a differing conflict copy', () => {
  const baseline = { path: 'source-copy.bin', sha: 'original', size: 16 }
  const moved = { ...baseline, path: 'target-copy.bin' }
  expectOneExactRecoveryCopy([moved], baseline, true, moved.path)
  expect(() =>
    expectOneExactRecoveryCopy([{ ...moved, sha: 'changed' }], baseline, true, moved.path)
  ).toThrow()
  expect(() => expectOneExactRecoveryCopy([baseline, moved], baseline, true, moved.path)).toThrow()
})

async function recoveryMutationStory(
  seed: number,
  pushCacheCut = false,
  expectRestore = false,
  expectedPublications?: number,
  expectOriginalAtMoveTarget = false,
  forcedCuts?: readonly [RegExp, RegExp]
) {
  const random = new SimScheduler(Math.imul(seed, 0x9e3779b1) ^ 0x7f4a91)
  const pick = <T>(values: readonly T[]) => values[Math.floor(random.random() * values.length)]!
  const effect = pick(['create', 'update', 'move', 'case rename', 'remove', 'depart'])
  const localChoice = pick(['edit', 'delete', 'recreate', 'rename', 'exclude'])
  const remoteChoice = pick(['update', 'rename', 'delete', 'restore', 'depart', 'folder'])
  const local = seed % 11 === 10 ? 'none' : localChoice
  const remoteAction = seed % 13 === 0 ? 'none' : remoteChoice
  const topology = pick(['standalone', 'running peer', 'stopped peer'])
  const transfer = pick(['eager', 'sealed', 'partial'])
  const identity = pick([true, false])
  const bounded = pick([true, false])
  const scenario = { effect, local, remoteAction, topology, transfer, identity, bounded }
  if (process.env.PEER_STORY_TRACE) console.info({ seed, scenario })
  const clock = new SimScheduler(seed)
  const server = await simServer(new SimScheduler(1), { memoryDatabase: true })
  const remote = new V2SyncClient(server.token, server.fetch)
  let fs =
    effect === 'case rename'
      ? MemoryStreamingFS.caseInsensitive(clock)
      : new MemoryStreamingFS(clock)
  let ledgers = Array.from(
    { length: topology === 'standalone' ? 1 : 2 },
    () => new DurableStateStore(clock, undefined, undefined, seed % 2 === 0)
  )
  const { active, withEffectTurn } = guardedQueue()
  const sent: CommitOp[] = []
  const mergedAttachments: { fileId: string; sha: string; size: number }[] = []
  const refusedMoves: { op: Extract<CommitOp, { op: 'move' }>; message: string }[] = []
  const acceptedMoves: {
    op: Extract<CommitOp, { op: 'move' }>
    receipt: Extract<CommitOpResult, { status: 'applied' }>
  }[] = []
  const cuts: string[] = []
  const networkInsideTurn: string[] = []
  const restoredHolds: { fileId: string; path: string }[] = []
  let recreationBefore:
    | {
        sha: string | null
        mtime: number | null
        identity: string | null
        otherName: boolean
      }
    | undefined
  const stageSaves = new Set([
    ...diskSaves,
    'beginAtomicWrite',
    'discardInstallation',
    'discardStage',
  ])
  const settings = selectiveDefaults()
  const bytes = (value: string) => new TextEncoder().encode(value)
  const commit = async (op: V2CommitOp) => {
    const row = (await remote.commit([op])).results[0]!
    if (row.status !== 'applied') throw new Error(JSON.stringify({ op, row }))
    return row
  }
  try {
    const scope =
      effect === 'depart' || remoteAction === 'depart'
        ? await commit({ op: 'mkdir', path: 'Shared' })
        : null
    const token = scope ? (await remote.share(scope.file_id)).token : server.token
    const scopedRemote = new V2SyncClient(token, server.fetch)
    const prefix = scope ? 'Shared/' : ''
    const source = prefix + 'Files/Name.bin'
    const target = prefix + 'Files/' + (effect === 'case rename' ? 'name.bin' : 'moved.bin')
    let lateFolder = seed % 3 === 0 && (effect === 'depart' || remoteAction === 'depart')
    const network = new SimScheduler(seed ^ 0x51bd79)
    const spreadRequests = seed % 2 === 0
    const sync = async (index: number, confirmedDelete?: string, reviewId?: string) => {
      const epoch = clock.epoch
      const client = new V2EngineClient(token, {
        fetch: async (input, init) => {
          const url = new URL(String(input))
          if (active.getStore()) {
            networkInsideTurn.push(url.pathname)
            throw new Error('network ran inside an effect turn: ' + url.pathname)
          }
          if (spreadRequests && network.random() < 0.5)
            await new Promise<void>((resolve) => setImmediate(resolve))
          if (spreadRequests) await clock.point(`mutation.client.${index}.request`, epoch)
          const response = await server.fetch(input, init)
          if (
            lateFolder &&
            epoch === 1 &&
            url.pathname.endsWith('/changes') &&
            Number(url.searchParams.get('since')) !== Number.MAX_SAFE_INTEGER
          ) {
            lateFolder = false
            await commit({ op: 'mkdir', path: prefix + 'Late folder' })
          }
          if (spreadRequests) await clock.point(`mutation.client.${index}.response`, epoch)
          return response
        },
      })
      const commitRaw = client.commitRaw.bind(client)
      client.commitRaw = (...args) => {
        sent.push(...args[0])
        return commitRaw(...args).then((outcome) => {
          for (const [index, op] of args[0].entries()) {
            const result = outcome.body.results[index]
            if (
              topology === 'standalone' &&
              (op.op === 'modify' || (op.op === 'create' && op.prefer === undefined)) &&
              result?.status === 'merged' &&
              result.path.endsWith('.bin') &&
              result.sha !== op.sha &&
              result.mtime > op.mtime
            )
              mergedAttachments.push({ fileId: result.file_id, sha: op.sha, size: op.size })
            if (local !== 'rename' || op.op !== 'move') continue
            if (result?.status === 'applied') acceptedMoves.push({ op, receipt: result })
            if (result?.status === 'rejected' && result.code === 'path_taken')
              refusedMoves.push({ op, message: result.message })
          }
          return outcome
        })
      }
      const disk = new Proxy(traceSaves(fs, clock, stageSaves, 'disk', undefined, pushCacheCut), {
        get(target, key) {
          if (!identity && key === 'fileIdentity') return undefined
          if (!bounded && key === 'boundedReadAvailable') return async () => false
          return Reflect.get(target, key)
        },
      })
      const other = ledgers[1 - index]
      const engine = new SyncEngine({
        client,
        fs: disk,
        state: traceSaves(ledgers[index]!, clock, stateSaves, 'state'),
        selective: settings,
        deleteGuard: false,
        prefetchBytes: transfer === 'eager' ? 64 : 0,
        transferBudget: new TransferBudget({ maxChunkBytes: 4 }),
        log: process.env.PEER_STORY_TRACE ? (line) => console.info(index, line) : undefined,
        now: clock.now,
        ...(other && {
          peerPublications: {
            withEffectTurn,
            reconciliationOwner: String(index),
            lookup: (key) => lookupPublication(disk, other, key, true),
            lookupInstallationHistory: async (id) => {
              const raw = await other.getMeta(publicationKey(id))
              const row = raw ? (JSON.parse(raw) as StoredPublication) : null
              return row?.status === 'published' ? row : null
            },
            lookupReconciliation: (key) => lookupReconciliation([other], key),
            matchesPendingInstallation: (candidate) =>
              matchesPendingPullInstallation(other, candidate),
            record: (tx, publication) => savePublication(disk, tx, publication),
          },
        }),
      })
      try {
        const report = await engine.sync()
        // Generation reconciliation can require confirmation even with the
        // ordinary delete guard disabled. Confirm only the story’s deletion.
        if (confirmedDelete) {
          const decision = await engine.decideDeletes('confirm', [confirmedDelete])
          return decision.report ?? report
        }
        if (reviewId) {
          const holds = await engine.heldDeletes()
          if (holds.length) {
            const head = await scopedRemote.manifest()
            for (const hold of holds) {
              expect(hold.fileId).toBe(reviewId)
              expect(head.items).toContainEqual(expect.objectContaining({ file_id: hold.fileId }))
              // A server-side rename can make a review's spelling stale.
              // Our own acknowledged move must never be offered as a delete.
              expect(
                acceptedMoves.some(
                  ({ receipt }) =>
                    receipt.file_id === hold.fileId &&
                    receipt.path !== hold.path &&
                    head.items.some(
                      (row) =>
                        row.file_id === receipt.file_id && row.version_id === receipt.version_id
                    )
                )
              ).toBe(false)
              restoredHolds.push({ fileId: hold.fileId, path: hold.path })
            }
            const decision = await engine.decideDeletes('restore', [reviewId])
            expect(decision.decided).toBe(holds.length)
            expect(await engine.heldDeletes()).toEqual([])
            return decision.report ?? report
          }
        }
        return report
      } finally {
        await engine.stop()
      }
    }
    const crashDuringSync = async (preferred?: RegExp, overlap = false) => {
      preferred = forcedCuts?.[clock.epoch] ?? preferred
      let remaining = 1 + Math.floor(random.random() * 48)
      const epoch = clock.epoch
      if (process.env.PEER_STORY_TRACE) console.info({ seed, epoch, preferred, overlap })
      clock.hook = async (point) => {
        if (clock.epoch !== epoch) return
        if (
          preferred?.test(point) ||
          (!preferred &&
            /^(saved\.|state\.commit#|stage\.allocate#)/.test(point) &&
            --remaining === 0)
        ) {
          cuts.push(point)
          clock.crash()
        }
      }
      try {
        const results = await Promise.allSettled(overlap ? [sync(0), sync(1)] : [sync(0)])
        for (const result of results) {
          if (result.status === 'fulfilled') continue
          if (!(result.reason instanceof EpochError) || clock.epoch === epoch) throw result.reason
        }
      } finally {
        clock.hook = undefined
      }
      if (clock.epoch === epoch) {
        cuts.push('cycle boundary')
        clock.crash()
      }
      fs = fs.reopen()
      ledgers = ledgers.map((state) => state.reopen())
    }
    const first = await commit({
      op: 'create',
      path: source,
      ...(await remote.upload(Buffer.from('original content'))),
      mtime: 1,
    })
    if (effect !== 'create') for (const index of ledgers.keys()) await sync(index)
    let current = first
    const upload = await remote.upload(Buffer.from('remote revision'))
    const update = () =>
      commit({
        op: 'modify',
        file_id: first.file_id,
        base_version_id: current.version_id,
        ...upload,
        mtime: 4,
      })
    const move = (path: string) =>
      commit({
        op: 'move',
        file_id: first.file_id,
        base_version_id: current.version_id,
        to_path: path,
      })
    const remove = () =>
      commit({ op: 'delete', file_id: first.file_id, base_version_id: current.version_id })
    const restore = () =>
      commit({ op: 'restore', file_id: first.file_id, version_id: first.version_id })
    if (effect === 'move' || effect === 'case rename') {
      current = await move(target)
      if (effect === 'move' && transfer !== 'eager') current = await update()
    } else if (effect === 'update') current = await update()
    else if (effect === 'remove') current = await remove()
    else if (effect === 'depart') current = await move('outside.bin')

    const firstBoundary = pick(['any', 'transfer', 'effect'])
    const stageBoundary = transfer === 'partial' ? 'append' : 'seal'
    await crashDuringSync(
      firstBoundary === 'any'
        ? undefined
        : firstBoundary === 'transfer' && transfer !== 'eager'
          ? new RegExp('^saved\\.disk\\.stage\\.' + stageBoundary + '#')
          : /^saved\.disk\.conditionalFile#/
    )
    const diskPath = (await fs.stat(target)) ? target : source
    let written: Uint8Array | undefined
    let writtenIdentity: string | null = null
    let restoredBase = false
    let undecidableMoveTarget: string | undefined
    let stagedMoveVersion: string | undefined
    let equalTrackedReplacement = false
    let replayedArrival = false
    let receiptedArrival = false
    let replacedInstalledCreate = false
    let replacedUnprovenMoveSource = false
    let recreatedSeparateSource = false
    let renamed: { path: string } | undefined
    let userDeleted = false
    const alreadyRetained = await retentionSnapshot(fs)
    const beforeMutation = await fs.traceSnapshot()
    if (local === 'edit' || local === 'recreate') {
      const path = local === 'recreate' ? source : diskPath
      const value = local === 'recreate' && pick([true, false]) ? 'original content' : 'person edit'
      written = bytes(value)
      let originalAlreadyCaptured = false
      let originalAtMoveTarget = false
      let exactPendingCreate = false
      const originalIdentities = new Set<string>()
      let installedCreateIdentity: string | null = null
      if (local === 'recreate') {
        const present = fs.snapshot()
        const previous = present.get(path)
        // A later restore or update can supersede the staged move. This
        // assertion applies when that stage still describes the remote head.
        if (
          topology === 'standalone' &&
          !identity &&
          effect === 'move' &&
          (remoteAction === 'none' || remoteAction === 'folder') &&
          previous
        ) {
          const raw = await ledgers[0]!.getMeta(`pull-write:${first.file_id}`)
          const pending = raw ? decodePullIntent(raw, first.file_id) : null
          replacedUnprovenMoveSource =
            pending?.from === path &&
            pending.target !== path &&
            pending.stageId !== undefined &&
            pending.base?.versionId === first.version_id &&
            pending.sha !== first.sha &&
            !present.has(pending.target)
        }
        if (previous && effect === 'create') {
          const raw = await ledgers[0]!.getMeta(`pull-write:${first.file_id}`)
          const pending = raw ? decodePullIntent(raw, first.file_id) : null
          receiptedArrival =
            pending?.base === null &&
            pending.from === null &&
            pending.versionId === first.version_id &&
            pending.target === path &&
            pending.sha !== null &&
            pending.sha === first.sha &&
            pending.receiptId !== undefined &&
            (await fs.installedFile(pending.receiptId, path, pending.sha))
        }
        if (!previous && (await fs.stat(path)) === null) {
          const raw = await ledgers[0]!.getMeta(`pull-write:${first.file_id}`)
          const pending = raw ? decodePullIntent(raw, first.file_id) : null
          exactPendingCreate =
            effect === 'create' &&
            pending?.base === null &&
            pending.from === null &&
            pending.wirePath === path &&
            !pending.retiring &&
            !pending.rollback &&
            (await matchesTrackedRecreation(path, written, {
              path: pending.target,
              sha: pending.sha,
              size: pending.size,
            }))
          const moved = pending ? present.get(pending.target) : undefined
          originalAtMoveTarget =
            pending?.from === path &&
            pending.base?.versionId === first.version_id &&
            moved !== undefined &&
            moved.length === pending.size &&
            (await sha256(moved)) === pending.sha
          recreatedSeparateSource = originalAtMoveTarget && fs.pathKey(path) !== fs.pathKey(target)
          undecidableMoveTarget =
            !identity &&
            effect === 'move' &&
            pending?.from === path &&
            pending.base?.versionId === first.version_id &&
            pending.stageId !== undefined &&
            pending.sha !== first.sha &&
            moved !== undefined &&
            moved.length === first.size &&
            (await sha256(moved)) === first.sha
              ? pending.target
              : undefined
          if (undecidableMoveTarget) stagedMoveVersion = pending?.versionId
          for (const capture of await retentionSnapshot(fs)) {
            if (
              capture.path === path &&
              'fileId' in capture.expected &&
              capture.expected.fileId === first.file_id &&
              'versionId' in capture.expected &&
              capture.expected.versionId === first.version_id &&
              capture.expected.sha === first.sha &&
              capture.expected.size === first.size &&
              (await retainedVictimMatches(fs, capture))
            ) {
              originalAlreadyCaptured = true
              break
            }
          }
        }
        if (identity) {
          const trackedCreate =
            effect === 'create' && remoteAction === 'delete'
              ? await ledgers[0]!.byFileId(first.file_id)
              : null
          // A standalone arrival has no other writer here. For a peer create,
          // require its installed ledger row before classifying a replacement.
          if (
            ((topology === 'standalone' && effect === 'create' && remoteAction === 'depart') ||
              (trackedCreate?.path === path && trackedCreate.versionId === first.version_id)) &&
            previous &&
            (await sha256(previous)) === first.sha
          ) {
            installedCreateIdentity = await fs.fileIdentity(path)
            if (installedCreateIdentity !== null) originalIdentities.add(installedCreateIdentity)
          }
          for (const ledger of ledgers) {
            const rawIntent = await ledger.getMeta(`pull-write:${first.file_id}`)
            const intent = rawIntent ? decodePullIntent(rawIntent, first.file_id) : null
            if (
              intent?.sourceIdentity !== undefined &&
              intent.base?.path === path &&
              intent.base.versionId === first.version_id
            )
              originalIdentities.add(intent.sourceIdentity)
            const claim = await reconciliationById(ledger, first.file_id)
            if (claim?.baseline?.path === path && claim.baseline.versionId === first.version_id) {
              if (claim.baselineIdentity) originalIdentities.add(claim.baselineIdentity)
              if (claim.movedObject) originalIdentities.add(claim.movedObject.identity)
            }
            for (const key of await ledger.metadataKeys('pull-private:')) {
              const raw = await ledger.getMeta(key)
              if (!raw?.startsWith('{')) continue
              const observation = JSON.parse(raw)
              if (
                observation.fileId === first.file_id &&
                observation.path === path &&
                observation.versionId === first.version_id &&
                typeof observation.sourceIdentity === 'string'
              )
                originalIdentities.add(observation.sourceIdentity)
            }
          }
        }
        recreationBefore = {
          sha: previous ? await sha256(previous) : null,
          mtime: (await fs.stat(path))?.mtime ?? null,
          identity: identity ? await fs.fileIdentity(path) : null,
          otherName:
            target !== source &&
            (present.has(target) || (diskPath !== source && present.has(diskPath))),
        }
      }
      if (local === 'edit' && (await fs.stat(path))) await fs.editInPlace(path, written, 3)
      else await fs.writeAtomic(path, written, value === 'original content' ? 1 : 3)
      writtenIdentity = await fs.fileIdentity(path)
      const trackedBefore = await ledgers[0]!.byFileId(first.file_id)
      const recreatedIdentity = originalIdentities.size ? await fs.fileIdentity(path) : null
      const provenReplacement =
        recreatedIdentity !== null && !originalIdentities.has(recreatedIdentity)
      replacedInstalledCreate =
        installedCreateIdentity !== null &&
        recreatedIdentity !== null &&
        recreatedIdentity !== installedCreateIdentity
      // The host can resolve two spellings to the same tracked name.
      // Digest and size must still match, and durable identity evidence wins.
      restoredBase =
        local === 'recreate' &&
        !originalAlreadyCaptured &&
        !originalAtMoveTarget &&
        !replacedUnprovenMoveSource &&
        (trackedBefore === null ||
          (trackedBefore.sha === first.sha &&
            trackedBefore.size === first.size &&
            (await matchesTrackedRecreation(path, written, trackedBefore, fs.pathKey.bind(fs))))) &&
        !provenReplacement &&
        (exactPendingCreate ||
          trackedBefore !== null ||
          recreationBefore?.sha != null ||
          recreationBefore?.otherName === true) &&
        (await matchesTrackedRecreation(path, written, first))
      replayedArrival =
        restoredBase &&
        !receiptedArrival &&
        effect === 'create' &&
        (exactPendingCreate || (!identity && recreationBefore?.sha === first.sha))
      equalTrackedReplacement =
        provenReplacement &&
        (trackedBefore?.path === path ||
          (effect === 'case rename' && fs.pathKey(source) === fs.pathKey(target))) &&
        trackedBefore?.sha === first.sha &&
        trackedBefore.size === first.size &&
        (await matchesTrackedRecreation(path, written, first))
    } else if (local === 'delete' && (await fs.stat(diskPath))) {
      await fs.remove(diskPath)
      userDeleted = true
    } else if (local === 'rename' && (await fs.stat(diskPath))) {
      written = await fs.read(diskPath)
      renamed = { path: prefix + 'Files/local.bin' }
      await fs.move(diskPath, renamed.path)
      writtenIdentity = await fs.fileIdentity(renamed.path)
    } else if (local === 'exclude') settings.excludedFolders.push(prefix + 'Files')

    if (remoteAction === 'folder') await commit({ op: 'mkdir', path: prefix + 'Arrived' })
    else if (remoteAction === 'restore') {
      if (effect !== 'remove') await remove()
      current = await restore()
    } else if (remoteAction !== 'none') {
      if (effect === 'remove') current = await restore()
      if (remoteAction === 'update') current = await update()
      if (remoteAction === 'rename') current = await move(prefix + 'Final.bin')
      if (remoteAction === 'delete') current = await remove()
      if (remoteAction === 'depart') current = await move('departed.bin')
    }
    if (topology === 'running peer') await sync(1)
    const pushCacheAppend = /^saved\.disk\.push-cache\.append#/
    await crashDuringSync(pushCacheCut ? pushCacheAppend : undefined, topology === 'running peer')
    if (pushCacheCut) expect(cuts[1]).toMatch(pushCacheAppend)
    forcedCuts?.forEach((pattern, index) => expect(cuts[index]).toMatch(pattern))
    for (let round = 0; round < 6; round++) {
      clock.time += 300_001
      for (const index of ledgers.keys()) {
        const report = await sync(
          index,
          userDeleted ? first.file_id : undefined,
          userDeleted ? undefined : first.file_id
        )
        if (round === 5) {
          expect(report.pull.held).toEqual([])
          expect(report.secondPull?.held ?? []).toEqual([])
        }
      }
    }
    expect(
      sent.filter((op) => op.op === 'delete' && !(userDeleted && op.file_id === first.file_id))
    ).toEqual([])
    expect(networkInsideTurn).toEqual([])
    const head = await scopedRemote.manifest()
    const excluded = (path: string) =>
      settings.excludedFolders.some((dir) => path.startsWith(dir + '/'))
    const live = head.items
      .filter((row) => row.kind !== 'directory')
      .filter((row) => !excluded(row.path))
    if (effect === 'create' && local === 'none' && remoteAction === 'rename') {
      expect(live.map((row) => row.file_id)).toEqual([first.file_id])
      expect(await fs.stat(source)).toBeNull()
    }
    for (const state of ledgers) {
      expect(await currentHeadOwners(state)).toEqual(new Map())
      expect(await lookupReconciliation([state], { fileId: first.file_id })).toEqual({
        status: 'none',
      })
      expect(await state.metadataKeys('pull-write:')).toEqual([])
      const tracked = []
      for await (const row of state.all()) if (!excluded(row.wirePath)) tracked.push(row.fileId)
      expect(tracked.sort()).toEqual(live.map((row) => row.file_id).sort())
      for (const row of live) {
        expect(await state.byFileId(row.file_id)).toMatchObject({
          versionId: row.version_id,
          wirePath: row.path,
          sha: row.sha,
          size: row.size,
        })
        expect(await fs.read(row.path)).toEqual(
          new Uint8Array(await scopedRemote.content(row.file_id))
        )
      }
    }
    expect(fs.stages.size).toBe(0)
    const captures = await retentionSnapshot(fs)
    expect(captures.filter(({ phase }) => phase !== 'committed')).toEqual([])
    const root = await remote.manifest()
    const files = root.items.filter((row) => row.kind !== 'directory')
    const published = files.filter((row) => row.file_id !== first.file_id)
    if (expectedPublications !== undefined) expect(published).toHaveLength(expectedPublications)
    if (expectOriginalAtMoveTarget && written) {
      expect(files).toContainEqual(
        expect.objectContaining({ file_id: first.file_id, path: target })
      )
      expect(new Uint8Array(await remote.content(first.file_id))).toEqual(written)
      expect(new Uint8Array(await remote.content(first.file_id, first.version_id))).toEqual(
        bytes('original content')
      )
    }
    const writtenSha = written && (await sha256(written))
    const history = new V2EngineClient(server.token, { fetch: server.fetch })
    const originalVersions = await history.versions(first.file_id)
    const headMatchesStage = live.some(
      (row) => row.file_id === first.file_id && row.version_id === stagedMoveVersion
    )
    const uploadedWrite = []
    for (const row of published) {
      if (
        alreadyRetained.some(
          (capture) =>
            row.path === `${capture.path}.sync-conflict-${capture.id}` &&
            row.sha === capture.expected.sha &&
            row.size === capture.expected.size
        )
      )
        continue
      if (row.path.includes(' (Conflicted copy ')) {
        const observedIdentity = await fs.fileIdentity(row.path)
        if (
          !(headMatchesStage && row.sha === writtenSha) &&
          beforeMutation.some(
            (file) =>
              file.identity === observedIdentity &&
              file.identity !== writtenIdentity &&
              file.sha === row.sha &&
              file.size === row.size
          )
        )
          continue
        if (row.sha !== writtenSha) {
          const serverVersion = originalVersions.find(
            (version) => version.sha === row.sha && version.size === row.size
          )
          if (serverVersion) {
            expect(new Uint8Array(await remote.content(row.file_id))).toEqual(
              new Uint8Array(await remote.content(first.file_id, serverVersion.version_id))
            )
            continue
          }
        }
      }
      uploadedWrite.push(row)
    }
    // Each story issues at most one local write, so it can introduce at most
    // one additional identity. A receipt replay is not a second upload.
    expect(uploadedWrite.length).toBeLessThanOrEqual(written ? 1 : 0)
    if (replayedArrival && live.some((row) => row.file_id === first.file_id))
      expect(uploadedWrite).toEqual([])
    if (written) {
      const digest = writtenSha!
      for (const row of uploadedWrite) {
        expect(new Uint8Array(await remote.content(row.file_id))).toEqual(written)
      }
      const retained: { content: Uint8Array; identity: string | null }[] = []
      for (const capture of captures) {
        const stat = await fs.stat(capture.victim)
        if (stat?.size === written.length)
          retained.push({
            content: await fs.read(capture.victim),
            identity: await fs.fileIdentity(capture.victim),
          })
      }
      const visible = [...fs.snapshot()].filter(([name]) => !name.startsWith('.abele-sync/'))
      const hasBytes = (content: Uint8Array) => Buffer.from(content).equals(written)
      const liveBytes = visible.filter(([, content]) => hasBytes(content))
      const retainedBytes = retained.some(({ content }) => hasBytes(content))
      const historyIds = new Set([
        first.file_id,
        ...files.map(({ file_id }) => file_id),
        ...mergedAttachments.filter(({ sha }) => sha === digest).map(({ fileId }) => fileId),
      ])
      let inHistory = false
      for (const id of historyIds) {
        const versions = id === first.file_id ? originalVersions : await history.versions(id)
        for (const version of versions) {
          if (version.sha !== digest || version.size !== written.length) continue
          inHistory ||= hasBytes(new Uint8Array(await remote.content(id, version.version_id)))
          if (inHistory) break
        }
        if (inHistory) break
      }
      expect(liveBytes.length > 0 || retainedBytes || inHistory).toBe(true)
      if (renamed && liveBytes.length === 0) {
        // An archived body alone cannot acknowledge a local rename. Require
        // a receipt for the requested move or a proved competing server move.
        const accepted = acceptedMoves.find(
          ({ op, receipt }) =>
            op.file_id === first.file_id &&
            op.to_path === renamed.path &&
            receipt.file_id === first.file_id &&
            live.some((row) => row.file_id === receipt.file_id && row.path === receipt.path)
        )
        const refused = refusedMoves.find(
          ({ op, message }) =>
            op.file_id === first.file_id &&
            op.to_path === renamed.path &&
            live.some(
              (row) =>
                row.file_id === op.file_id && message === `the file has since moved to ${row.path}`
            )
        )
        const receipt = accepted ?? refused
        expect(receipt).toBeDefined()
        expect(
          new Uint8Array(await remote.content(first.file_id, receipt!.op.base_version_id))
        ).toEqual(written)
      }

      const departed = new Set<string>()
      for (const state of ledgers) await loadDepartureMarks(state, DEPARTURE_MARK, departed)
      const markedDeparture = (path: string) =>
        [...departed].some((name) => fs.pathKey(name) === fs.pathKey(path))
      const departedWrittenSource = (path: string) =>
        remoteAction === 'depart' &&
        fs.pathKey(path) === fs.pathKey(source) &&
        !live.some((row) => row.file_id === first.file_id) &&
        files.some((row) => row.file_id === first.file_id && row.path === 'departed.bin')
      const visibleDepartedWrite = (
        await Promise.all(
          liveBytes.map(
            async ([path]) =>
              (markedDeparture(path) || departedWrittenSource(path)) &&
              (await fs.fileIdentity(path)) === writtenIdentity
          )
        )
      ).some(Boolean)

      // An independent write needs its own outcome. Equal bytes already in
      // the original version are insufficient evidence of recovery.
      const independent =
        replacedUnprovenMoveSource ||
        receiptedArrival ||
        replacedInstalledCreate ||
        (!!undecidableMoveTarget && headMatchesStage) ||
        (!restoredBase && !equalTrackedReplacement && !renamed)
      if (independent) {
        const represented = files.some((row) => row.sha === digest && row.size === written.length)
        const acceptedIntoHistory =
          mergedAttachments.some(({ sha, size }) => sha === digest && size === written.length) &&
          inHistory
        const retainedWrite = retained.some(
          ({ content, identity: object }) =>
            hasBytes(content) && (digest !== first.sha || object === writtenIdentity)
        )
        expect(represented || retainedWrite || acceptedIntoHistory || visibleDepartedWrite).toBe(
          true
        )
      }
      if (recreatedSeparateSource) {
        expect(uploadedWrite).toContainEqual(
          expect.objectContaining({ sha: digest, size: written.length })
        )
      }
      if (
        replacedUnprovenMoveSource ||
        (undecidableMoveTarget &&
          !retainedBytes &&
          topology === 'standalone' &&
          live.some((row) => row.file_id === first.file_id && row.version_id === stagedMoveVersion))
      ) {
        expect(uploadedWrite).toContainEqual(expect.objectContaining({ path: source, sha: digest }))
      }
      if (
        renamed &&
        !retainedBytes &&
        uploadedWrite.length &&
        !live.some((row) => row.file_id === first.file_id && row.path === renamed.path)
      ) {
        expect(uploadedWrite).toContainEqual(expect.objectContaining({ path: renamed.path }))
      }

      // A marked departed path may retain either the former baseline or the
      // person’s verified replacement in the public folder.
      for (const [path, content] of visible) {
        if (excluded(path) || live.some((row) => fs.pathKey(path) === fs.pathKey(row.path)))
          continue
        const remoteHead = files.find((row) => row.file_id === first.file_id)
        expect(remoteHead && !live.some((row) => row.file_id === first.file_id)).toBeTruthy()
        const exactWrite = hasBytes(content) && (await fs.fileIdentity(path)) === writtenIdentity
        expect(markedDeparture(path) || (exactWrite && departedWrittenSource(path))).toBe(true)
        if (!exactWrite) expect(await sha256(content)).toBe(first.sha)
      }
    }
    if (expectRestore) expect(restoredHolds).not.toHaveLength(0)
  } catch (cause) {
    throw new Error(
      JSON.stringify({
        seed,
        scenario,
        cuts,
        sent,
        acceptedMoves,
        restoredHolds,
        recreationBefore,
        networkInsideTurn,
        ledgers: await Promise.all(
          ledgers.map(async (state) => {
            const rows = []
            for await (const row of state.all()) rows.push(row)
            return {
              rows,
              claims: await Promise.all(
                (await state.metadataKeys('reconciliation:v1:file:')).map((key) =>
                  state.getMeta(key)
                )
              ),
            }
          })
        ),
        disk: await fs.traceSnapshot(),
      }),
      { cause }
    )
  } finally {
    await server.close()
  }
}

it(
  'publishes a local file at a departed name that was never tracked (seed 5256)',
  () => recoveryMutationStory(5256),
  120_000
)
it(
  'publishes a recreated edit after the departure is superseded (seed 5611)',
  () => recoveryMutationStory(5611),
  120_000
)
it(
  'settles the remote update after a confirmed delete at a case alias (seed 5090)',
  () => recoveryMutationStory(5090),
  120_000
)

it(
  'allows one exact copy from an undecidable interrupted move (seed 5071)',
  () => recoveryMutationStory(5071),
  120_000
)

it.each([5133, 5956, 5546, 5417])(
  'settles the equal recreation of a pending create before upload (seed %i)',
  (seed) => recoveryMutationStory(seed),
  120_000
)

it.each([5405, 5703])(
  'classifies a recreation using its tracked name and exact bytes (seed %i)',
  (seed) => recoveryMutationStory(seed),
  120_000
)

it.each([5427, 5886])(
  'preserves a recreation after a peer installed the skipped update (seed %i)',
  (seed) => recoveryMutationStory(seed),
  120_000
)
it(
  'preserves a recreation when a peer-installed update is followed by a rename (seed 7374)',
  () => recoveryMutationStory(7374),
  120_000
)

it.each([8410, 8912])(
  'verifies the older standalone attachment upload in history after a crash (seed %i)',
  (seed) => recoveryMutationStory(seed),
  120_000
)
it(
  'rechecks a held server move to a local destination with the older bytes (seed 8692)',
  () => recoveryMutationStory(8692),
  120_000
)
it(
  'retires the old departure baseline when the person replaced the observed object (seed 8657)',
  () => recoveryMutationStory(8657),
  120_000
)
it(
  'retries a case-alias departure after a peer publication invalidates its authority (seed 8478)',
  () => recoveryMutationStory(8478),
  120_000
)
it(
  'uses the exact peer installation as the baseline for a recreation (seed 8511)',
  () => recoveryMutationStory(8511),
  120_000
)
it(
  'retires a receipted create after a peer installs a newer name (seed 8667)',
  () => recoveryMutationStory(8667),
  120_000
)

it(
  'preserves an edit at a case alias after a partial rename download (seed 9958)',
  () => recoveryMutationStory(9958),
  120_000
)

it(
  'keeps a recreated source beside an exact pending move when the file departs (seed 9246)',
  () => recoveryMutationStory(9246),
  120_000
)
it(
  'settles a peer departure after the recreated source is published (seed 9632)',
  () => recoveryMutationStory(9632),
  120_000
)

const recoveryMutationStart = Number(process.env.PEER_MUTATION_START ?? 1)
const recoveryMutationCount = Number(process.env.PEER_MUTATION_COUNT ?? 0)
const recoveryMutationSeeds =
  process.env.PEER_MUTATION_SEEDS?.split(',').map(Number) ??
  Array.from({ length: recoveryMutationCount }, (_, index) => recoveryMutationStart + index)
it(
  'does not infer a delete from an edited intermediate move source (seed 3511)',
  () => recoveryMutationStory(3511),
  120_000
)
it(
  'does not infer a delete while current-head placement moves the same identity (seed 7002)',
  () => recoveryMutationStory(7002),
  120_000
)
it(
  'does not infer a delete after the person renames an interrupted update (seed 7053)',
  () => recoveryMutationStory(7053),
  120_000
)
it(
  'does not delete an identity when its held update names the peer move destination (seed 7366)',
  () => recoveryMutationStory(7366),
  120_000
)
it(
  'rechecks a missing peer update whose bytes are visible at another name (seed 7554)',
  () => recoveryMutationStory(7554),
  120_000
)
it(
  'settles a held server tombstone without sending another delete (seed 7142)',
  () => recoveryMutationStory(7142),
  120_000
)
it(
  'keeps the locally renamed file when the server identity was deleted (seed 7106)',
  () => recoveryMutationStory(7106),
  120_000
)
it(
  'follows a tracked recreation through a case-alias departure (seed 7778)',
  () => recoveryMutationStory(7778),
  120_000
)
it(
  'preserves a replaced case-alias source before resuming the held move (seed 7033)',
  () => recoveryMutationStory(7033),
  120_000
)
it(
  'retains the head restriction when cleanup retires a superseded case move (seed 7271)',
  () => recoveryMutationStory(7271),
  120_000
)
it(
  'rechecks a held server move when its bytes survive at a third name (seed 7532)',
  () => recoveryMutationStory(7532),
  120_000
)
it(
  'does not review a missing stale name after a competing remote rename (seed 3033)',
  () => recoveryMutationStory(3033),
  120_000
)
it.each([3166, 3201, 3291])(
  'preserves a standalone edit before recovering a newer remote head (seed %i)',
  (seed) => recoveryMutationStory(seed),
  120_000
)
it.each([150, 421])(
  'preserves edits at an interrupted move before settling departure (seed %i)',
  (seed) => recoveryMutationStory(seed),
  120_000
)
it(
  'preserves an intermediate file beside the installed head after a second crash (seed 408)',
  () => recoveryMutationStory(408),
  120_000
)
it(
  'preserves an edited case alias before following the server spelling (seed 946)',
  () => recoveryMutationStory(946),
  120_000
)
it(
  'follows a move out of an excluded directory after an interrupted move (seed 205)',
  () => recoveryMutationStory(205),
  120_000
)
it.each([165, 334, 209])(
  'checks recreation against the observed pre-mutation disk (seed %i)',
  (seed) => recoveryMutationStory(seed),
  120_000
)
it.each([425, 985, 390])(
  'restores an inferred deletion held for review (seed %i)',
  (seed) => recoveryMutationStory(seed, false, true),
  120_000
)
it(
  'verifies the exact base of a rename accepted with newer bytes (seed 192)',
  () => recoveryMutationStory(192),
  120_000
)
it(
  'clears the standalone conflict-copy stage after interrupted recovery (seed 537)',
  () => recoveryMutationStory(537),
  120_000
)
it.each([196, 239])(
  'uploads a local save after a captured departure (seed %i)',
  (seed) => recoveryMutationStory(seed),
  120_000
)
it(
  'preserves an equal-content recreation when an interrupted update leaves scope (seed 314)',
  () => recoveryMutationStory(314),
  120_000
)
it(
  'preserves an edited peer move destination without inferring a source deletion (seed 990)',
  () => recoveryMutationStory(990),
  120_000
)
it(
  'preserves the offline edit in the mixed recovery story (seed 2061)',
  () => recoveryMutationStory(2061),
  120_000
)
it(
  'preserves an equal-content recreation in the mixed recovery story (seed 983)',
  () => recoveryMutationStory(983),
  120_000
)
it(
  'preserves the offline edit and clears stages with a stopped peer (seed 4745)',
  () => recoveryMutationStory(4745, true),
  120_000
)
it(
  'preserves an equal-content replacement after a buffered update (seed 19)',
  () => recoveryMutationStory(19),
  120_000
)
it(
  'retires matching bytes at the shared spelling of a departing move (seed 12)',
  () => recoveryMutationStory(12),
  120_000
)
it(
  'publishes a recreation after the original is captured and departs (seed 14)',
  () => recoveryMutationStory(14),
  120_000
)
it(
  'retires a stopped peer baseline without taking the replacement (seed 3)',
  () => recoveryMutationStory(3),
  120_000
)
it(
  'clears an interrupted move when its paths are excluded (seed 18)',
  () => recoveryMutationStory(18),
  120_000
)
it(
  'publishes a recovered deletion before adopting its replacement (seed 47)',
  () => recoveryMutationStory(47),
  120_000
)
it(
  'converges a local rename with a remote restore and retains the prior version (seed 38)',
  () => recoveryMutationStory(38),
  120_000
)
it(
  'cleans a partial create when its path is excluded (seed 55)',
  () => recoveryMutationStory(55),
  120_000
)
it(
  'ignores old peer evidence when a held feed pins the cursor (seed 56)',
  () => recoveryMutationStory(56),
  120_000
)
it(
  'preserves a recreation moved by a peer with a stale baseline (seed 59)',
  () => recoveryMutationStory(59),
  120_000
)
it(
  'retires an excluded case-only move before applying a remote deletion (seed 66)',
  () => recoveryMutationStory(66),
  120_000
)
it(
  'converges a local delete after reconciliation asks for confirmation (seed 72)',
  () => recoveryMutationStory(72),
  120_000
)
it(
  'preserves edits at an interrupted move destination that leaves scope (seed 75)',
  () => recoveryMutationStory(75),
  120_000
)
it(
  'retains the original version after rejecting a competing rename (seed 78)',
  () => recoveryMutationStory(78),
  120_000
)
it(
  'preserves a recreated binary file that loses a create race (seed 84)',
  () => recoveryMutationStory(84),
  120_000
)
it(
  'keeps a recreated source when the interrupted move leaves scope (seed 110)',
  () => recoveryMutationStory(110),
  120_000
)
it(
  'clears a settled case-only move without host file identity (seed 104)',
  () => recoveryMutationStory(104),
  120_000
)
it(
  'retires a tombstone beneath a verified peer replacement (seed 105)',
  () => recoveryMutationStory(105),
  120_000
)
it.each([123, 126])(
  'preserves edits at the tracked path when it leaves scope (seed %i)',
  (seed) => recoveryMutationStory(seed),
  120_000
)
it(
  'settles peer departure after the captured baseline advances (seed 131)',
  () => recoveryMutationStory(131),
  120_000
)
it(
  'settles a case-only departure after the recreation is published (seed 134)',
  () => recoveryMutationStory(134),
  120_000
)
it(
  'uploads a same-byte recreation after a completed folder departure without file identity',
  () => recoveryMutationStory(910),
  120_000
)
it(
  'retires a peer baseline when a prior capture already removed the departing file',
  () => recoveryMutationStory(284),
  120_000
)
it(
  'finishes a departure behind a peer-published replacement at the tracked name',
  () => recoveryMutationStory(179),
  120_000
)
it(
  'verifies restored base bytes after the file leaves the token scope',
  () => recoveryMutationStory(410),
  120_000
)
it(
  'adopts equal public bytes while retiring an interrupted create stage',
  () => recoveryMutationStory(325),
  120_000
)
it(
  'preserves an edit at the shared spelling of a departing case-only move',
  () => recoveryMutationStory(2022),
  120_000
)
it(
  'preserves an equal-content replacement during interrupted private download',
  () => recoveryMutationStory(886),
  120_000
)
it.each([744, 2058])(
  'keeps a file that the departing create did not install (seed %i)',
  (seed) => recoveryMutationStory(seed),
  120_000
)
it(
  'restarts placement when an interrupted stage cannot prove ownership of a case alias',
  () => recoveryMutationStory(728),
  120_000
)
it(
  'keeps a peer replacement when the departing identity was never tracked locally',
  () => recoveryMutationStory(298),
  120_000
)
it(
  'uses physical identity to preserve a recreation at a departing case alias',
  () => recoveryMutationStory(301),
  120_000
)
it(
  'clears a settled case rename despite a peer still publishing its old spelling',
  () => recoveryMutationStory(565),
  120_000
)
it('settles an absent head with a captured source and a pending move claim', () =>
  recoveryMutationStory(13639))
it('accounts for a retained recreation and a departed baseline at separate names', () =>
  recoveryMutationStory(13492))
it('accounts for an equal-byte recreation recovered in retention', () =>
  recoveryMutationStory(13376))
it('publishes one recreation beside a pending move with no file identity', () =>
  recoveryMutationStory(13247))
it('accounts for an equal-byte recreation uploaded after an interrupted arrival', () =>
  recoveryMutationStory(13098))
it('restores a held identity after the server changes its spelling', () =>
  recoveryMutationStory(13083))
it('keeps the recreated source at its name after an interrupted staged move', () =>
  recoveryMutationStory(12571))
it('keeps the replacement when a peer deletes the installed original', () =>
  recoveryMutationStory(12413))
it('settles a retried departure after an equal-byte replacement', () =>
  recoveryMutationStory(11016))
it('settles a departure after replay advances the baseline to the same case alias', () =>
  recoveryMutationStory(11239))
it('preserves an unproven recreated source beside a pending staged move', () =>
  recoveryMutationStory(11677))
it('finishes a case-only move after a crash before the spelling changes', () =>
  recoveryMutationStory(10581))
it('publishes the new object after a same-byte recreation of an installed arrival departs', () =>
  recoveryMutationStory(10521))
it(
  'moves one verified same-content source after abandoning an unproven stage',
  () => recoveryMutationStory(2105),
  120_000
)
it(
  'settles a missing recovery source after the person renames the installed file',
  () => recoveryMutationStory(2292),
  120_000
)
it(
  'adopts a restored peer version when the earlier create receipt still binds',
  () => recoveryMutationStory(2287),
  120_000
)
it(
  'restores a pending remote case rename after both spellings disappear',
  () => recoveryMutationStory(2205),
  120_000
)
it('settles a same-content staged move when only its destination survives', () =>
  recoveryMutationStory(14277))
it('retries an unwritten in-place stage after an equal-byte replacement', () =>
  recoveryMutationStory(15271))
it('preserves an untracked edited alias while settling the server spelling', () =>
  recoveryMutationStory(16423, false, false, 0, true))
it('accounts for the visible replacement at a marked departed alias', () =>
  recoveryMutationStory(16652))
it('pairs a shared rename before delete review can split it into two operations', () =>
  recoveryMutationStory(20795))
it('publishes the unclaimed edit once when the server no longer owns its path', () =>
  recoveryMutationStory(19420))
it('recognizes the committed restore after cleaning up its old stage', () =>
  recoveryMutationStory(19094))
it('keeps a recreated source when preservation of the old destination spans a crash', () =>
  recoveryMutationStory(20454, false, false, 1))
it('releases an in-place stage when its head has settled under another name', () =>
  recoveryMutationStory(20523))
it('retries a private case-alias stage against the verified tracked body', () =>
  recoveryMutationStory(20763))
it('retires the held intermediate body after confirming the identity left scope', () =>
  recoveryMutationStory(20634))
it('proves an edited departure survivor by its exact visible object', () =>
  recoveryMutationStory(17572))
it('keeps a captured old move destination private across a peer restart', () =>
  recoveryMutationStory(22576, false, false, 1))
it('does not replay the intermediate move after settling its captured departure', () =>
  recoveryMutationStory(26431, false, false, 1))
it.fails('BUG: an incomplete stage can leave a duplicate source without identity', () =>
  recoveryMutationStory(23605, false, false, 0)
)
it('distinguishes a recreated arrival from replay using the installation receipt', () =>
  recoveryMutationStory(22133, false, false, 1))
it('keeps a shared rename intact across delete review', () => recoveryMutationStory(30940))
it('retries an uninstalled staged update at the original case spelling', () =>
  recoveryMutationStory(30458))
it.fails('BUG: a sealed private move can duplicate the tracked source without identity', () =>
  recoveryMutationStory(32207)
)
it('does not delete a held remote move when the person moved its bytes', () =>
  recoveryMutationStory(33066))
it('publishes a departure recovered after the peer captured its bytes', () =>
  recoveryMutationStory(36607, false, false, undefined, false, [
    /^saved[.]disk[.]conditionalFile#1$/,
    /^state[.]commit#20$/,
  ]))
it('holds an alias removal while its predecessor owns the capture', () =>
  recoveryMutationStory(37481))
it('preserves an unproven same-byte recreation beside an incomplete stage', () =>
  recoveryMutationStory(39415))
it('settles a stopped peer departure after capture recovery at a later manifest head', () =>
  recoveryMutationStory(58677, false, false, undefined, false, [
    /^saved[.]disk[.]conditionalFile#2$/,
    /^saved[.]disk[.]conditionalFile#3$/,
  ]))
// A refused rename must not silently republish the bytes at the rollback name.
it.fails(
  'BUG: replay after a refused local rename publishes the rollback source as a new file',
  () =>
    recoveryMutationStory(55235, false, false, undefined, false, [
      /^saved[.]state[.]setMeta#20$/,
      /^saved[.]state[.]setMeta#33$/,
    ])
)
if (recoveryMutationSeeds.length)
  it.each(recoveryMutationSeeds)(
    'recovers mixed offline mutations after two crashes (seed %i)',
    (seed) => recoveryMutationStory(seed),
    120_000
  )

it.each([false, true])(
  'reports physical path equivalence across restart (folding=%s)',
  (folding) => {
    const clock = new SimScheduler(1)
    const fs = folding ? MemoryStreamingFS.caseInsensitive(clock) : new MemoryStreamingFS(clock)
    for (const disk of [fs, fs.reopen()]) {
      const key = (path: string) => (disk as FileSystem).pathKey?.(path) ?? path
      expect(key('Files/Name.bin') === key('Files/name.bin')).toBe(folding)
    }
  }
)

it.each(['inside', 'after'] as const)(
  'reopens an equal-file join cut %s the page commit',
  async (cut) => {
    const clock = new SimScheduler(1)
    const server = await simServer(new SimScheduler(1), { memoryDatabase: true })
    const remote = new V2SyncClient(server.token, server.fetch)
    let fs = new MemoryStreamingFS(clock)
    let ledger = new DurableStateStore(clock)
    const wanted = []
    const content = new TextEncoder().encode('already present')
    const upload = await remote.upload(Buffer.from(content))
    try {
      for (let index = 0; index < 3; index++) {
        const path = `equal-${index}.bin`
        await fs.writeAtomic(path, content, 1)
        const [row] = (await remote.commit([{ op: 'create', path, mtime: 1, ...upload }])).results
        expect(row?.status).toBe('applied')
        if (row?.status === 'applied') wanted.push(row)
      }
      let armed = true
      let crashed = false
      const sync = async () => {
        const disk = new Proxy(fs, {
          get(target, key) {
            if (key === 'stat')
              return async (path: string) => {
                const info = await target.stat(path)
                return info && { ...info, ctime: Number(await target.fileIdentity(path)) }
              }
            const value = Reflect.get(target, key)
            return typeof value === 'function' ? value.bind(target) : value
          },
        })
        const state = new Proxy(ledger, {
          get(target, key) {
            if (key === 'transaction')
              return async <T>(work: (tx: StateStore) => Promise<T>) => {
                let count = 0
                const result = await target.transaction((tx) =>
                  work(
                    new Proxy(tx, {
                      get(view, property) {
                        if (property === 'put')
                          return async (row: Parameters<StateStore['put']>[0]) => {
                            await view.put(row)
                            count++
                            if (armed && cut === 'inside' && count === 2) {
                              crashed = true
                              clock.crash()
                              throw new EpochError()
                            }
                          }
                        const value = Reflect.get(view, property)
                        return typeof value === 'function' ? value.bind(view) : value
                      },
                    })
                  )
                )
                if (armed && cut === 'after' && count === 3) {
                  crashed = true
                  clock.crash()
                  throw new EpochError()
                }
                return result
              }
            const value = Reflect.get(target, key)
            return typeof value === 'function' ? value.bind(target) : value
          },
        })
        const engine = new SyncEngine({
          fs: disk,
          state,
          client: new V2EngineClient(server.token, { fetch: server.fetch }),
          selective: selectiveDefaults(),
          now: clock.now,
        })
        try {
          await engine.sync()
        } catch (error) {
          if (!(error instanceof EpochError)) throw error
        } finally {
          await engine.stop()
        }
      }
      await sync()
      expect(crashed).toBe(true)
      fs = fs.reopen()
      ledger = ledger.reopen()
      expect(await ledger.getCursor()).toBeLessThan(wanted[0]!.seq)
      for (const row of wanted) {
        expect(await ledger.byFileId(row.file_id)).toEqual(
          cut === 'inside' ? null : expect.objectContaining({ versionId: row.version_id })
        )
        const recorded = await ledger.getMeta(`pull-applied:${encodeURIComponent(row.file_id)}`)
        expect(recorded === null ? null : JSON.parse(recorded)).toEqual(
          cut === 'inside' ? null : expect.objectContaining({ version: row.version_id })
        )
        expect(await fs.read(row.path)).toEqual(content)
      }
      armed = false
      await sync()
      for (const row of wanted)
        expect(await ledger.byFileId(row.file_id)).toMatchObject({ versionId: row.version_id })
    } finally {
      await server.close()
    }
  }
)
