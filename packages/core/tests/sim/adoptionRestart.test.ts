import { ExpectedWrites, MemoryFileSystem, pull, type EngineClient } from '../../src/index.js'
import { change } from '../unit/holdFixture.js'
import { DurableStateStore } from './durableState.js'
import { expect, it } from 'vitest'
import { V2SyncClient } from '@abele/sync-server/tests/helpers/v2SyncClient.js'
import { simServer } from './server.js'
import { EpochError, SimScheduler } from './scheduler.js'
import { SimDevice } from './simDevice.js'

it('restart during first upload never downloads or rewrites equal final remote content', async () => {
  const scheduler = new SimScheduler(81),
    server = await simServer(scheduler, { memoryDatabase: true })
  const paged: typeof fetch = (input, init) => {
    const url = new URL(String(input))
    if (url.pathname === '/v2/changes') url.searchParams.set('limit', '1')
    return server.fetch(url, init)
  }
  let device = new SimDevice(scheduler, server.token, paged)
  try {
    for (let n = 0; n < 6; n++) await device.write(`file-${n}.md`, `own ${n}`)
    scheduler.cut = 'net.after.POST./v2/commit#1'
    await expect(device.engine.sync()).rejects.toThrow()
    expect(scheduler.epoch).toBe(1)
    scheduler.cut = undefined
    const owner = new V2SyncClient(server.token, server.fetch)
    const original = (await owner.manifest()).items.find((item) => item.path === 'file-0.md')!
    let version = original.version_id
    // History accumulated while the device was down. Neither historical bytes nor
    // the final bytes already held by this device should be downloaded on restart.
    for (const text of ['intermediate', 'final']) {
      const blob = await owner.upload(Buffer.from(text))
      const response = await owner.commit([
        { op: 'modify', file_id: original.file_id, base_version_id: version, ...blob, mtime: 2000 },
      ])
      const result = response.results[0]!
      if (result.status !== 'applied') throw new Error('expected applied remote history')
      version = result.version_id
    }
    device = device.crash()
    // The offline editor independently reached the current remote content while
    // the unfinished first-upload receipt still describes its older submission.
    await device.write('file-0.md', 'final')
    const start = scheduler.points.length
    await device.quiesce()
    expect(device.network.downloads).toEqual([])
    expect(
      scheduler.points
        .slice(start)
        .filter((point) =>
          /^fs\.(writeAtomic|stage.commit|conditionalFile|remove|move)#/.test(point)
        )
    ).toEqual([])
    for (let n = 0; n < 6; n++)
      expect(new TextDecoder().decode(await device.fs.read(`file-${n}.md`))).toBe(
        n === 0 ? 'final' : `own ${n}`
      )
    expect(device.network.commits).toHaveLength(1)
    expect((await device.state.get('file-0.md'))?.versionId).toBe(version)
    expect(await device.state.getJournal()).toBeNull()
  } finally {
    await device.engine.stop()
    await server.close()
  }
}, 20000)

it.each([1, 3])(
  'replays a portable point manifest at settlement boundaries (width %i)',
  async (width) => {
    const members = await Promise.all(
      [0, 1, 2].map(async (index) => ({
        ...(await change(index)),
        op: 'create' as const,
      }))
    )
    async function run(cut?: string) {
      const clock = new SimScheduler(81)
      let state = new DurableStateStore(clock, undefined, undefined, true)
      const fs = new MemoryFileSystem()
      Object.defineProperty(fs, 'fileIdentity', { value: undefined })
      for (const member of members) await fs.writeAtomic(member.path, new Uint8Array([1]), 1)
      const client = {
        changes: async () => ({ items: [], next_since: 3, head_seq: 3 }),
        state: async () => ({ head_seq: 3 }),
        manifest: async () => ({ items: members, next: null, head_seq: 3 }),
        getBlob: async () => {
          throw new Error('an equal file was downloaded')
        },
      } as unknown as EngineClient
      const sync = () =>
        pull(client, fs, state, {
          expected: new ExpectedWrites(),
          dirty: new Set(),
          filter: { excluded: () => false },
          placementConcurrency: width,
          onApplied: async () => {
            await clock.point('notice.before')
            await clock.point('notice.after')
          },
        })
      clock.cut = cut
      try {
        await sync()
      } catch (error) {
        if (!(error instanceof EpochError) || !cut) throw error
      }
      const points = clock.points.slice()
      if (cut) {
        expect(clock.epoch).toBe(1)
        clock.cut = undefined
        state = state.reopen()
        const frontier = await state.getCursor()
        for (const member of members.filter(({ seq }) => seq <= frontier))
          expect(await state.byFileId(member.file_id)).toMatchObject({
            versionId: member.version_id,
          })
        await sync()
      }
      for (const member of members) {
        expect(await state.byFileId(member.file_id)).toMatchObject({ versionId: member.version_id })
        expect(await fs.read(member.path)).toEqual(new Uint8Array([1]))
      }
      expect(await state.getCursor()).toBe(3)
      return points
    }
    const points = await run()
    let insideSnapshot = false
    const cuts = points.filter((point) => {
      if (point.startsWith('state.point.afterSnapshot')) insideSnapshot = true
      if (point.startsWith('state.point.afterFlush')) insideSnapshot = false
      return (
        /^(state[.]point[.]|notice[.]|state[.]commit#)/.test(point) ||
        (insideSnapshot && /^state[.](byFileId|put|setMeta|setCursor)#/.test(point))
      )
    })
    expect(cuts.filter((point) => point.startsWith('state.point.beforeFlush'))).toHaveLength(3)
    for (const cut of cuts) await run(cut)
  },
  90_000
)
