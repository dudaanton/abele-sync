import { TransferBudget, type AtomicStage } from '../../src/streaming.js'
import { expect, it } from 'vitest'
import type { CommitOp } from '@abele/sync-protocol'
import { V2SyncClient } from '@abele/sync-server/tests/helpers/v2SyncClient.js'
import { SyncEngine, V2EngineClient, selectiveDefaults, sha256 } from '../../src/index.js'
import { DurableStateStore } from './durableState.js'
import { EpochError, SimScheduler } from './scheduler.js'
import { simServer } from './server.js'
import { MemoryStreamingFS } from './streamingMemoryFs.js'

class CrashScheduler extends SimScheduler {
  override fence(epoch: number): void {
    if (this.epoch === epoch) return
    const error = new EpochError()
    error.name = 'AbortError'
    throw error
  }
}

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
  kind: 'disk' | 'state'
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
              await stage.commit(signal)
              await scheduler.point('saved.disk.stage.commit', epoch)
            },
            append: async (...args: Parameters<AtomicStage['append']>) => {
              await stage.append(...args)
              await scheduler.point('saved.disk.stage.append', epoch)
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
        const result: unknown = await Reflect.apply(value, target, args)
        if (result !== false) await scheduler.point(`saved.${kind}.${String(key)}`, epoch)
        return result
      }
    },
  })
}
async function recoveryMutationStory(
  seed: number,
  options: { single?: boolean; mtime?: number; quiet?: boolean } = {}
) {
  const random = new SimScheduler(Math.imul(seed, 0x9e3779b1) ^ 0x7f4a91)
  const pick = <T>(values: readonly T[]) => values[Math.floor(random.random() * values.length)]!
  const effect = pick(['create', 'update', 'move', 'case rename', 'remove', 'depart'])
  const localChoice = pick(['edit', 'delete', 'recreate', 'rename', 'exclude'])
  const remoteChoice = pick(['update', 'rename', 'delete', 'restore', 'depart', 'folder'])
  const local = seed % 11 === 10 ? 'none' : localChoice
  const remoteAction = options.quiet || seed % 13 === 0 ? 'none' : remoteChoice
  const topology = pick(['standalone', 'running peer', 'stopped peer'])

  if (topology !== 'standalone') return
  const transfer = pick(['eager', 'sealed', 'partial'])
  const identity = pick([true, false])
  const bounded = pick([true, false])
  const scenario = { effect, local, remoteAction, topology, transfer, identity, bounded }
  if (process.env.PEER_STORY_TRACE) console.info({ seed, scenario })
  const clock = new CrashScheduler(seed)
  const server = await simServer(new SimScheduler(1), { memoryDatabase: true })
  const remote = new V2SyncClient(server.token, server.fetch)
  let fs =
    effect === 'case rename'
      ? MemoryStreamingFS.caseInsensitive(clock)
      : new MemoryStreamingFS(clock)
  let ledger = new DurableStateStore(clock)
  const sent: CommitOp[] = []
  const rejectedMoves: { op: Extract<CommitOp, { op: 'move' }>; message: string }[] = []
  const cuts: string[] = []
  const stageSaves = new Set([
    ...diskSaves,
    'beginAtomicWrite',
    'discardInstallation',
    'discardStage',
  ])
  const settings = selectiveDefaults()
  const bytes = (value: string) => new TextEncoder().encode(value)
  let edited: Uint8Array | undefined
  let editedInterruptedTarget = false
  let fileId: string | undefined
  const savedInHistory = async (value: Uint8Array) => {
    if (!fileId || editedInterruptedTarget) return false
    const client = new V2EngineClient(server.token, { fetch: server.fetch })
    const digest = await sha256(value)
    return (await client.versions(fileId)).some(
      (version) => version.sha === digest && version.size === value.length
    )
  }
  let requestedDelete: string | undefined
  const held = new Set<string>()
  const commit = async (op: Parameters<V2SyncClient['commit']>[0][number]) => {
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
    const sync = async (confirmedDelete?: string, metadataReads?: string[]) => {
      const epoch = clock.epoch
      const client = new V2EngineClient(token, {
        fetch: async (input, init) => {
          const url = new URL(String(input))
          if (spreadRequests && network.random() < 0.5)
            await new Promise<void>((resolve) => setImmediate(resolve))
          if (spreadRequests) await clock.point('mutation.client.0.request', epoch)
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
          if (spreadRequests) await clock.point('mutation.client.0.response', epoch)
          return response
        },
      })
      const commitRaw = client.commitRaw.bind(client)
      client.commitRaw = (...args) => {
        sent.push(...args[0])
        const answer = commitRaw(...args)
        if (local !== 'rename') return answer
        return answer.then((outcome) => {
          for (const [index, op] of args[0].entries()) {
            const result = outcome.body.results[index]
            if (op.op === 'move' && result?.status === 'rejected' && result.code === 'path_taken')
              rejectedMoves.push({ op, message: result.message })
          }
          return outcome
        })
      }
      const disk = new Proxy(traceSaves(fs, clock, stageSaves, 'disk'), {
        get(target, key) {
          if (key === 'listDirectories')
            return async function* () {
              for await (const info of target.listDirectories())
                if (info.path !== '.abele-sync' && !info.path.startsWith('.abele-sync/')) yield info
            }
          if (!identity && key === 'fileIdentity') return undefined
          if (!bounded && key === 'boundedReadAvailable') return async () => false
          return Reflect.get(target, key)
        },
      })
      const state = traceSaves(ledger, clock, stateSaves, 'state')
      const engine = new SyncEngine({
        client,
        fs: disk,
        state: metadataReads
          ? new Proxy(state, {
              get(target, key) {
                if (key === 'metadataKeys')
                  return async (prefix: string) => {
                    metadataReads.push(prefix)
                    return target.metadataKeys(prefix)
                  }
                return Reflect.get(target, key)
              },
            })
          : state,
        selective: settings,
        deleteGuard: false,
        transferBudget: new TransferBudget({ maxChunkBytes: 4 }),
        now: clock.now,
      })
      try {
        const report = await engine.sync()
        // Generation reconciliation can require confirmation even with the
        // ordinary delete guard disabled. Confirm only the story’s deletion.
        if (confirmedDelete) {
          const decision = await engine.decideDeletes('confirm', [confirmedDelete])
          return decision.report ?? report
        }
        return report
      } finally {
        await engine.stop()
      }
    }
    const crashDuringSync = async (preferred?: RegExp) => {
      let remaining = 1 + Math.floor(random.random() * 48)
      const epoch = clock.epoch
      if (process.env.PEER_STORY_TRACE) console.info({ seed, epoch, preferred })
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
        await sync()
      } catch (error) {
        if (!(error instanceof EpochError) || clock.epoch === epoch) throw error
      } finally {
        clock.hook = undefined
      }
      if (clock.epoch === epoch) {
        cuts.push('cycle boundary')
        clock.crash()
      }
      fs = fs.reopen()
      ledger = ledger.reopen()
    }
    const first = await commit({
      op: 'create',
      path: source,
      ...(await remote.upload(Buffer.from('original content'))),
      mtime: 1,
    })
    fileId = first.file_id
    if (effect !== 'create') await sync()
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
    if (options.single) expect(cuts).toEqual(['saved.disk.conditionalFile#2'])
    const diskPath = (await fs.stat(target)) ? target : source
    let written: Uint8Array | undefined
    let renamed: { path: string; version: string; sha: string | null } | undefined
    if (local === 'edit' || local === 'recreate') {
      const path = local === 'recreate' ? source : diskPath
      const value = local === 'recreate' && pick([true, false]) ? 'original content' : 'person edit'
      written = bytes(value)
      if (value === 'person edit') edited = written
      const intent = await ledger.getMeta(`pull-write:${first.file_id}`)
      editedInterruptedTarget = intent != null && JSON.parse(intent).target === path
      const mtime = value === 'original content' ? 1 : (options.mtime ?? 3)
      if (local === 'edit' && !process.env.REPLACING_SAVES && (await fs.stat(path)))
        await fs.editInPlace(path, written, mtime)
      else await fs.writeAtomic(path, written, mtime)
    } else if (local === 'delete' && (await fs.stat(diskPath))) {
      await fs.remove(diskPath)
      requestedDelete = first.file_id
    } else if (local === 'rename' && (await fs.stat(diskPath))) {
      written = await fs.read(diskPath)
      renamed = { path: prefix + 'Files/local.bin', version: current.version_id, sha: current.sha }
      await fs.move(diskPath, renamed.path)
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
    if (!options.single) await crashDuringSync()
    for (let round = 0; round < 6; round++) {
      clock.time += 300_001
      const report = await sync(requestedDelete)
      if (round === 5) {
        for (const item of [...report.pull.held, ...(report.secondPull?.held ?? [])])
          held.add(item.file_id)
      }
    }
    expect([...held]).toEqual([])
    expect(sent.filter((op) => op.op === 'delete' && op.file_id !== requestedDelete)).toEqual([])
    const head = await scopedRemote.manifest()
    const excluded = (path: string) =>
      settings.excludedFolders.some((dir) => path.startsWith(dir + '/'))
    const live = head.items.filter((row) => row.kind !== 'directory' && !excluded(row.path))
    {
      expect(await ledger.metadataKeys('pull-write:')).toEqual([])
      const tracked = []
      for await (const row of ledger.all()) if (!excluded(row.wirePath)) tracked.push(row.fileId)
      expect(tracked.sort()).toEqual(live.map((row) => row.file_id).sort())
      for (const row of live) {
        expect(await ledger.byFileId(row.file_id)).toMatchObject({ versionId: row.version_id })
        expect(await fs.read(row.path)).toEqual(
          new Uint8Array(await scopedRemote.content(row.file_id))
        )
      }
    }
    expect(fs.stages.size).toBe(0)
    const restoredRename =
      written &&
      renamed &&
      renamed.sha === (await sha256(written)) &&
      remoteAction === 'restore' &&
      live.some((row) => row.file_id === first.file_id && row.path === renamed?.path)
    const competingMove =
      renamed &&
      rejectedMoves.find(
        ({ op, message }) =>
          op.file_id === first.file_id &&
          op.to_path === renamed?.path &&
          live.some(
            (row) =>
              row.file_id === op.file_id && message === `the file has since moved to ${row.path}`
          )
      )
    if (written && competingMove) {
      // The server explicitly rejected a divergent rename. Verify the
      // bytes the person moved are still retrievable from its exact base.
      expect(
        new Uint8Array(await scopedRemote.content(first.file_id, competingMove.op.base_version_id))
      ).toEqual(written)
    } else if (written && renamed && restoredRename) {
      // A server restore changes the live bytes. Prove the rename reached
      // the original identity and the bytes it moved are still in history.
      expect(new Uint8Array(await scopedRemote.content(first.file_id, renamed.version))).toEqual(
        written
      )
      expect(await fs.read(renamed.path)).toEqual(
        new Uint8Array(await scopedRemote.content(first.file_id, first.version_id))
      )
    } else if (written) {
      const visible = [...fs.snapshot()]
        .filter(([name]) => !name.startsWith('.abele-sync/'))
        .map(([, content]) => content)
      const ordinaryHistory = edited !== undefined && (await savedInHistory(edited))
      if (!ordinaryHistory) expect(visible).toContainEqual(written)
      if (options.single && options.mtime !== undefined) {
        const head = await scopedRemote.content(first.file_id)
        expect(new Uint8Array(head)).toEqual(bytes('remote revision'))
        const copies = [...fs.snapshot()].filter(([name]) => name.includes('(Conflicted copy '))
        expect(copies).toHaveLength(1)
        const reads: string[] = []
        await sync(undefined, reads)
        expect(
          reads.filter(
            (prefix) =>
              prefix === 'pull-' || prefix === 'pull-write:' || prefix === 'conflict-copy-stage:'
          )
        ).toEqual(['pull-'])
      }
      if (!ordinaryHistory)
        expect(
          await Promise.all(
            live.map(async (row) => new Uint8Array(await scopedRemote.content(row.file_id)))
          )
        ).toContainEqual(written)
      if (
        local === 'recreate' &&
        effect === 'move' &&
        !live.some((row) => row.path === source && row.file_id === first.file_id)
      ) {
        expect(
          await Promise.all(
            live
              .filter((row) => row.file_id !== first.file_id)
              .map(async (row) => new Uint8Array(await scopedRemote.content(row.file_id)))
          )
        ).toContainEqual(written)
      }
    }
  } catch (cause) {
    const disk = await Promise.all(
      [...fs.snapshot()].map(async ([path, body]) => ({
        path,
        size: body.length,
        sha: await sha256(body),
      }))
    )
    throw new Error(JSON.stringify({ seed, scenario, cuts, sent, disk }), { cause })
  } finally {
    try {
      if (process.env.SEEDS) {
        for (const key of await ledger.metadataKeys('pull-write:'))
          held.add(key.slice('pull-write:'.length))
        for (const key of await ledger.metadataKeys('settlement-departure:row:')) {
          const row = JSON.parse((await ledger.getMeta(key)) ?? 'null')
          if (
            row?.pending &&
            row.base &&
            !settings.excludedFolders.some((folder) =>
              [row.base.wirePath, row.event.path].some(
                (path) => typeof path === 'string' && path.startsWith(folder + '/')
              )
            )
          ) {
            held.add(row.event.file_id)
            console.log('HELD DEPARTURE', seed, row.base.wirePath, row.event.path)
          }
        }
        const visible = [...fs.snapshot()].some(
          ([path, body]) =>
            !path.startsWith('.abele-sync/') &&
            edited &&
            Buffer.from(body).equals(Buffer.from(edited))
        )
        console.log(
          'METRIC',
          seed,
          Number(
            edited !== undefined && !visible && !(await savedInHistory(edited).catch(() => false))
          ),
          Number(sent.some((op) => op.op === 'delete' && op.file_id !== requestedDelete)),
          held.size
        )
      }
    } finally {
      await server.close()
    }
  }
}

const directed = [858, 255, 256, 308, 316, 372, 456, 580, 750, 939, 231, 167, 458, 557, 326, 584]
it.each(process.env.SEEDS?.split(',').map(Number) ?? directed)(
  'standalone recovery seed %i',
  (seed) => recoveryMutationStory(seed),
  120_000
)

if (!process.env.SEEDS) {
  it.each([3, 5])('recovers a single interrupted move with local mtime %i', (mtime) =>
    recoveryMutationStory(858, { single: true, quiet: true, mtime })
  )
  it(
    'settles a case rename when the file subsequently leaves the share',
    () => recoveryMutationStory(1013),
    120_000
  )
}
