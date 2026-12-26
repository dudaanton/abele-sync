import { describe, expect, it } from 'vitest'
import { encodeAccessToken } from '@abele/sync-protocol'
import { V2EngineClient, sha256 } from '../../src/index.js'
import { captureDepartures, dispatchDepartures } from '../../src/departureSettlement.js'
import { commitAppliedSettlement } from '../../src/settlement.js'
import { DurableStateStore } from './durableState.js'
import { MemoryStreamingFS } from './streamingMemoryFs.js'
import { EpochError, SimScheduler } from './scheduler.js'
import { peerEffectQueue } from '../../src/peerEffectQueue.js'

it('keeps departure host handling and acknowledgement in one turn', async () => {
  const state = new DurableStateStore(new SimScheduler(1))
  const queue = peerEffectQueue()
  let turn = 0
  await captureDepartures(state, [
    {
      connection: 'test',
      generation: null,
      event: {
        type: 'removal',
        file_id: 'file',
        path: 'a.md',
        cursor: 1,
        at: '2026-01-01T00:00:00.000Z',
      },
    },
  ])
  await dispatchDepartures(
    state,
    {
      async settleDeparture() {
        expect(turn).toBe(1)
        return async (tx) => {
          expect(turn).toBe(1)
          await tx.setMeta!('host-handled', 'yes')
          return true
        }
      },
    },
    undefined,
    1000,
    undefined,
    (work, signal) =>
      queue(async () => {
        turn++
        try {
          return await work()
        } finally {
          turn++
        }
      }, signal)
  )
  expect(turn).toBe(2)
  expect(await state.getMeta('host-handled')).toBe('yes')
})

describe.each(['remove', 'retain', 'defer'] as const)(
  'replays departure capture, host handling and publication through every crash/recovery cut (host=%s)',
  (mode) => {
    const retained = mode !== 'remove'
    async function execute(cut?: string, recoveryCut?: string) {
      const scheduler = new SimScheduler(7011)
      let state = new DurableStateStore(scheduler),
        fs = new MemoryStreamingFS(scheduler)
      const bytes = new Uint8Array([1]),
        path = 'Root/a.md'
      const base = {
        path,
        wirePath: path,
        fileId: 'file',
        versionId: 'v1',
        sha: await sha256(bytes),
        size: 1,
        mtime: 1,
      }
      await fs.writeAtomic(path, bytes, 1)
      await state.put(base)
      await state.setCursor(1)
      const scope = { kind: 'folder' as const, id: 'root', path: 'Root' }
      const event = {
        type: 'removal',
        file_id: 'file',
        path,
        cursor: 3,
        at: '2026-01-01T00:00:00.000Z',
      }
      const content = {
        type: 'content',
        file_id: 'file',
        path,
        cursor: 2,
        at: event.at,
        prev_path: null,
        item: {
          file_id: 'file',
          path,
          version_id: 'v2',
          sha: base.sha,
          size: base.size,
          mtime: base.mtime,
          kind: 'note',
        },
      }
      let calls = 0
      let accepted = mode !== 'defer'
      const client = async () => {
        const client = new V2EngineClient(
          encodeAccessToken({ v: 1, address: 'https://example.test', key: 'k'.repeat(43), scope }),
          {
            fetch: async (url) =>
              new URL(String(url)).pathname === '/v2/connection'
                ? Response.json({
                    protocol: 2,
                    token_id: 'token',
                    space_id: 'space',
                    scope,
                    status: 'active',
                    limits: { max_file_bytes: 10000, quota_bytes: null },
                  })
                : Response.json({ items: [content, event], cursor: 3, next: null }),
          }
        )
        await client.prepare(fs, state, () => false, undefined, true)
        if (retained)
          client.onRemoval = async () => {
            calls++
            const row = JSON.parse(
              (await state.getMeta('settlement-departure:row:00000000000003'))!
            )
            expect(row.pending).toBe(true)
            await state.setMeta('retained-share-copy:file', JSON.stringify(base))
            await scheduler.point('host.retained')
            return accepted
          }
        return client
      }
      const attempt = async (point?: string) => {
        const current = await client()
        scheduler.cut = point
        const start = scheduler.points.length
        const epoch = scheduler.epoch
        try {
          const before = await state.getMeta('settlement-departure:row:00000000000003')
          const page = await current.changes(1)
          if (before && JSON.parse(before).pending === false) {
            expect(page.items).toHaveLength(0)
            expect(current.includes(path)).toBe(false)
          }
          await captureDepartures(state, page.departures, fs, page.memberships)
          await dispatchDepartures(state, current)
          await scheduler.point('departure.before-cursor-publication')
          await commitAppliedSettlement(
            state,
            () => ({ reached: 3, firstUnresolved: null }),
            async () => {}
          )
        } catch (error) {
          if (!(error instanceof EpochError) || !point) throw error
        }
        if (point) expect(scheduler.epoch, point).toBe(epoch + 1)
        scheduler.cut = undefined
        return scheduler.points.slice(start)
      }
      const reopen = async () => {
        state = state.reopen()
        fs = fs.reopen()
        const raw = await state.getMeta('settlement-departure:row:00000000000003')
        const row = raw === null ? null : JSON.parse(raw)
        const resolved = row?.pending === false
        expect(await state.byFileId('file')).toEqual(resolved ? null : base)
        if ((await state.getCursor()) === 3) expect(resolved).toBe(true)
        if (resolved) expect((await client()).includes(path)).toBe(false)
        if (retained) expect(await fs.read(path)).toEqual(bytes)
        if (resolved && retained)
          expect(await state.getMeta('retained-share-copy:file')).not.toBeNull()
      }
      const cuts = await attempt(cut)
      await reopen()
      accepted = true
      const recoveryCuts = await attempt(recoveryCut)
      await reopen()
      await attempt()
      await reopen()
      const completedCalls = calls
      await attempt()
      expect(calls).toBe(completedCalls)
      expect(await state.getCursor(), `capture=${cut}; recovery=${recoveryCut}`).toBe(3)
      expect(await state.byFileId('file')).toBeNull()
      if (!retained) expect(await fs.stat(path)).toBeNull()
      return { cuts, recoveryCuts }
    }
    // Partition only the outer cuts: each keeps its entire recovery-cut matrix.
    // The capacity assertion prevents new boundaries from silently falling out.
    // Removing touches retention storage, which adds recovery cuts per trace.
    const cutsPerShard = mode === 'remove' ? 1 : 8
    const shardCount = mode === 'remove' ? 288 : 32
    let cuts: string[] | undefined
    it.each(Array.from({ length: shardCount }, (_, shard) => shard))(
      `cuts shard %i (at most ${cutsPerShard}, with every recovery cut)`,
      async (shard) => {
        if (!cuts) {
          cuts = (await execute()).cuts
          console.info(`departureSettlement host=${mode}: ${cuts.length} initial crash cuts`)
        }
        expect(cuts.length).toBeLessThanOrEqual(shardCount * cutsPerShard)
        for (const cut of cuts.slice(shard * cutsPerShard, (shard + 1) * cutsPerShard)) {
          const { recoveryCuts } = await execute(cut)
          for (const recoveryCut of recoveryCuts) await execute(cut, recoveryCut)
        }
      },
      60000
    )
  }
)

it.each(['none', 'single', 'cohort', 'cohort veto'] as const)(
  'acknowledges a captured departure already published by a peer (callback=%s)',
  async (callback) => {
    const scheduler = new SimScheduler(1)
    const state = new DurableStateStore(scheduler)
    const fs = new MemoryStreamingFS(scheduler)
    const scope = { kind: 'folder' as const, id: 'root', path: 'Root' }
    const client = new V2EngineClient(
      encodeAccessToken({ v: 1, address: 'https://example.test', key: 'k'.repeat(43), scope }),
      {
        fetch: async () =>
          Response.json({
            protocol: 2,
            token_id: 'token',
            space_id: 'space',
            scope,
            status: 'active',
            limits: { max_file_bytes: 10000, quota_bytes: null },
          }),
      }
    )
    const path = 'Root/a.md'
    const base = {
      path,
      wirePath: path,
      fileId: 'file',
      versionId: 'v1',
      sha: await sha256(new Uint8Array([1])),
      size: 1,
      mtime: 1,
    }
    await client.prepare(fs, state, () => false, undefined, true, {
      withEffectTurn: peerEffectQueue(),
      lookup: async () => ({
        status: 'removed',
        fileId: base.fileId,
        path,
        wirePath: path,
        versionId: 'departure:v1',
        seq: 3,
        generation: null,
        revision: 'peer',
      }),
    })
    await state.put(base)
    await captureDepartures(
      state,
      [
        {
          connection: 'token',
          generation: null,
          event: {
            type: 'removal',
            file_id: base.fileId,
            path,
            cursor: 3,
            at: '2026-01-01T00:00:00.000Z',
          },
        },
      ],
      fs
    )
    const recreation = new Uint8Array([2])
    await fs.writeAtomic(path, recreation, 1)
    let acknowledged = 0
    if (callback === 'single')
      client.onRemoval = async (id, name) => {
        expect([id, name]).toEqual([base.fileId, path])
        acknowledged++
        return true
      }
    if (callback === 'cohort' || callback === 'cohort veto')
      client.onRemovalCohort = async (row, cohort) => {
        expect(row.event.file_id).toBe(base.fileId)
        acknowledged++
        return cohort.retain({
          path,
          expected: base,
          effect: { kind: 'remove' },
          authorize: async () => callback !== 'cohort veto',
        })
      }
    await dispatchDepartures(state, client)
    expect(acknowledged).toBe(callback === 'none' ? 0 : 1)
    if (callback === 'cohort veto') {
      expect(await state.byFileId(base.fileId)).toEqual(base)
      expect(await fs.read(path)).toEqual(recreation)
      return
    }
    expect(await state.byFileId(base.fileId)).toBeNull()
    expect(
      JSON.parse((await state.getMeta('settlement-departure:row:00000000000003'))!)
    ).toMatchObject({ pending: false })
    expect(await fs.read(path)).toEqual(recreation)
  }
)

it('settles a coalesced update and departure while preserving an edit after peer installation', async () => {
  const scheduler = new SimScheduler(1)
  const state = new DurableStateStore(scheduler)
  const fs = new MemoryStreamingFS(scheduler)
  const scope = { kind: 'folder' as const, id: 'root', path: 'Root' }
  const client = new V2EngineClient(
    encodeAccessToken({ v: 1, address: 'https://example.test', key: 'k'.repeat(43), scope }),
    {
      fetch: async () =>
        Response.json({
          protocol: 2,
          token_id: 'token',
          space_id: 'space',
          scope,
          status: 'active',
          limits: { max_file_bytes: 10000, quota_bytes: null },
        }),
    }
  )
  const path = 'Root/a.md'
  const base = {
    path,
    wirePath: path,
    fileId: 'file',
    versionId: 'v1',
    sha: await sha256(new Uint8Array([1])),
    size: 1,
    mtime: 1,
  }
  const installed = {
    ...base,
    versionId: 'v2',
    sha: await sha256(new Uint8Array([2])),
    mtime: 2,
  }
  await client.prepare(fs, state, () => false, undefined, true, {
    withEffectTurn: peerEffectQueue(),
    lookup: async () => ({ status: 'none' }),
    lookupInstallationHistory: async () => ({
      status: 'published',
      entry: installed,
      seq: 2,
      generation: null,
    }),
  })
  await state.put(base)
  const edit = new Uint8Array([3])
  await fs.writeAtomic(path, edit, 3)
  const at = '2026-01-01T00:00:00.000Z'
  const context = { connection: 'token', generation: null }
  await captureDepartures(
    state,
    [{ ...context, event: { type: 'removal', file_id: base.fileId, path, cursor: 3, at } }],
    fs,
    [
      {
        ...context,
        event: {
          type: 'content',
          file_id: base.fileId,
          path,
          cursor: 2,
          at,
          prev_path: null,
          item: {
            file_id: base.fileId,
            path,
            kind: 'note',
            version_id: installed.versionId,
            sha: installed.sha,
            size: installed.size,
            mtime: installed.mtime,
          },
        },
      },
    ]
  )

  await dispatchDepartures(state, client)

  expect(await state.byFileId(base.fileId)).toBeNull()
  expect(await fs.read(path)).toEqual(edit)
  expect(client.includes(path)).toBe(true)
  expect(
    JSON.parse((await state.getMeta('settlement-departure:row:00000000000003'))!)
  ).toMatchObject({ pending: false })
})

it('reads the scoped head outside the effect turn before settling an adopted move departure', async () => {
  const scheduler = new SimScheduler(1)
  const state = new DurableStateStore(scheduler)
  const fs = new MemoryStreamingFS(scheduler)
  const queue = peerEffectQueue()
  let active = false
  const withEffectTurn: typeof queue = Object.assign(
    <T>(work: () => Promise<T>, signal?: AbortSignal) =>
      queue(async () => {
        active = true
        try {
          return await work()
        } finally {
          active = false
        }
      }, signal),
    { recover: queue.recover }
  )
  const scope = { kind: 'folder' as const, id: 'root', path: 'Root' }
  const client = new V2EngineClient(
    encodeAccessToken({ v: 1, address: 'https://example.test', key: 'k'.repeat(43), scope }),
    {
      fetch: async (input) => {
        expect(active, 'network inside departure effect turn').toBe(false)
        const path = new URL(String(input)).pathname
        if (path.endsWith('/changes')) return Response.json({ items: [], cursor: 4, next: null })
        if (path.endsWith('/manifest'))
          return Response.json({
            items: [
              {
                file_id: 'directory',
                path: 'Root/Arrived',
                kind: 'directory',
                version_id: 'dir-v1',
                mtime: 1,
              },
            ],
            cursor: 4,
            next: null,
          })
        return Response.json({
          protocol: 2,
          token_id: 'token',
          space_id: 'space',
          scope,
          status: 'active',
          limits: { max_file_bytes: 10000, quota_bytes: null },
        })
      },
    }
  )
  const path = 'Root/new.md'
  const body = new Uint8Array([1])
  const base = {
    path,
    wirePath: path,
    fileId: 'file',
    versionId: 'v2',
    sha: await sha256(body),
    size: 1,
    mtime: 1,
  }
  const old = 'Root/old.md'
  await client.prepare(fs, state, () => false, undefined, true, {
    withEffectTurn,
    lookup: async () => ({ status: 'none' }),
    lookupReconciliation: async () => ({
      status: 'unresolved',
      records: [
        {
          schema: 1,
          connection: 'stopped',
          generation: null,
          revision: 'move',
          fileId: 'file',
          paths: [path, old],
          baseline: { ...base, path: old, wirePath: old, versionId: 'v1' },
          incoming: { versionId: 'v2', sha: base.sha, size: 1 },
          artifacts: [{ kind: 'receipt', id: 'receipt' }],
        },
      ],
    }),
  })
  await fs.writeAtomic(path, body, 1)
  await state.put(base)
  await captureDepartures(
    state,
    [
      {
        connection: 'token',
        generation: null,
        event: {
          type: 'removal',
          file_id: 'file',
          path,
          cursor: 3,
          at: '2026-01-01T00:00:00.000Z',
        },
      },
    ],
    fs
  )
  client.onRemoval = async () => true
  await dispatchDepartures(state, client, undefined, 1000, undefined, withEffectTurn)
  expect(await state.byFileId('file')).toBeNull()
  expect(await fs.read(path)).toEqual(body)
  expect(await fs.listChildren('Root')).not.toContainEqual(
    expect.objectContaining({ path: 'Root/Arrived' })
  )
  await client.manifest(null)
  expect(await fs.listChildren('Root')).toContainEqual(
    expect.objectContaining({ path: 'Root/Arrived' })
  )
})
