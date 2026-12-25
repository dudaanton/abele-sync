import { expect, it } from 'vitest'
import { V2SyncClient } from '@abele/sync-server/tests/helpers/v2SyncClient.js'
import { SyncEngine, V2EngineClient, selectiveDefaults } from '../../src/index.js'
import { DurableStateStore } from './durableState.js'
import { SimScheduler } from './scheduler.js'
import { simServer } from './server.js'
import { MemoryStreamingFS } from './streamingMemoryFs.js'

it.each(['paused', 'running', 'restarted', 'restore', 'confirm', 'below'] as const)(
  'guards a folder deletion (%s)',
  async (mode) => {
    const scheduler = new SimScheduler(165)
    // Inject requests directly into the routes without opening a listener.
    const server = await simServer(scheduler, { memoryDatabase: true })
    const remote = new V2SyncClient(server.token, server.fetch)
    const paths = Array.from({ length: 60 }, (_, n) => 'F/Sub/n' + n + '.md').sort()
    const original = ['F', 'F/Sub', ...paths, 'keep.md']
    const onServer = async () => (await remote.manifest()).items.map((item) => item.path).sort()
    const fs = new MemoryStreamingFS(scheduler)
    const state = new DurableStateStore(scheduler)
    let loseAnswer = false
    const commitKeys: Array<string | null> = []
    const make = (disk = fs, ledger = state) =>
      new SyncEngine({
        fs: disk,
        state: ledger,
        client: new V2EngineClient(server.token, {
          fetch: async (url, init) => {
            const response = await server.fetch(url, init)
            if (new URL(String(url)).pathname === '/v2/commit') {
              commitKeys.push(new Headers(init?.headers).get('idempotency-key'))
              if (loseAnswer) {
                loseAnswer = false
                throw new TypeError('commit response lost')
              }
            }
            return response
          },
        }),
        selective: selectiveDefaults(),
        deleteGuard: mode === 'below' ? { count: 61, floor: 61, share: 1 } : undefined,
        now: scheduler.now,
      })
    let engine = make()
    const peerFs = new MemoryStreamingFS(scheduler)
    const peer = make(peerFs, new DurableStateStore(scheduler))
    const restart = async () => {
      await engine.stop()
      // The journal uses the real wall clock, while replay checks the simulated clock.
      scheduler.time = new Date().getTime()
      engine = make(fs.reopen(), state.reopen())
    }
    const replayAfterRestart = async () => {
      const journal = await state.getJournal()
      expect(journal).not.toBeNull()
      expect(commitKeys.at(-1)).toBe(journal!.idempotencyKey)
      const before = commitKeys.length
      await restart()
      await engine.sync()
      expect(commitKeys[before]).toBe(journal!.idempotencyKey)
      expect(await state.getJournal()).toBeNull()
    }
    try {
      for (const path of [...paths, 'keep.md'])
        await fs.writeAtomic(path, new TextEncoder().encode(path), scheduler.now())
      await engine.sync()
      await peer.sync()
      expect(await onServer()).toEqual(original)
      if (mode === 'paused') engine.pause()
      for (const path of paths) await fs.remove(path)
      await fs.removeDirectory('F/Sub')
      await fs.removeDirectory('F')
      if (mode === 'paused') {
        expect(await onServer()).toEqual(original)
        engine.resume()
      }
      if (mode === 'restarted') await restart()
      if (mode === 'below') {
        loseAnswer = true
        await expect(engine.sync()).rejects.toThrow()
        expect(await onServer()).toEqual(['F', 'F/Sub', 'keep.md'])
        await replayAfterRestart()
        expect(await engine.heldDeletes()).toEqual([])
        expect(await onServer()).toEqual(['keep.md'])
        await fs.remove('keep.md')
        await engine.sync()
        expect(await engine.heldDeletes()).toEqual([expect.objectContaining({ path: 'keep.md' })])
        expect(await onServer()).toEqual(['keep.md'])
        return
      }
      for (let turn = 0; turn < 2; turn++) {
        await engine.sync()
        expect((await engine.heldDeletes()).map(({ path }) => path).sort()).toEqual(paths)
        expect(await onServer()).toEqual(original)
      }
      expect(await fs.stat(paths[0]!)).toBeNull()
      const held = await engine.heldDeletes()
      if (mode === 'restore') {
        await restart()
        expect(
          await engine.decideDeletes(
            'restore',
            held.map(({ fileId }) => fileId)
          )
        ).toMatchObject({ decided: 60 })
        expect(await onServer()).toEqual(original)
        expect(await engine.heldDeletes()).toEqual([])
        for (const path of paths) expect(new TextDecoder().decode(await fs.read(path))).toBe(path)
      }
      if (mode === 'confirm') {
        loseAnswer = true
        await expect(
          engine.decideDeletes(
            'confirm',
            held.slice(0, 59).map(({ fileId }) => fileId)
          )
        ).rejects.toThrow()
        await replayAfterRestart()
        expect(await state.getMeta('recent-deletes')).toBeNull()
        expect(await engine.heldDeletes()).toEqual(held.slice(59))
        expect(await onServer()).toEqual(['F', 'F/Sub', held[59]!.path, 'keep.md'])
        await engine.decideDeletes('confirm', [held[59]!.fileId])
        expect(await onServer()).toEqual(['keep.md'])
        await peer.sync()
        for (const path of paths) expect(await peerFs.stat(path)).toBeNull()
        for await (const dir of peerFs.listDirectories()) expect(dir.path).not.toMatch(/^F(?:\/|$)/)
        await fs.remove('keep.md')
        await engine.sync()
        expect(await onServer()).toEqual([])
      }
    } finally {
      await engine.stop()
      await peer.stop()
      await server.close()
    }
  }
)
