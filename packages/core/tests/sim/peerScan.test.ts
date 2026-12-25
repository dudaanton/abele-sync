import { expect, it } from 'vitest'
import { V2SyncClient } from '@abele/sync-server/tests/helpers/v2SyncClient.js'
import {
  MemoryFileSystem,
  MemoryStateStore,
  SyncEngine,
  V2EngineClient,
  selectiveDefaults,
} from '../../src/index.js'
import { SimScheduler } from './scheduler.js'
import { simServer } from './server.js'

it('sends an unrelated same-stamp edit while peer evidence stays unavailable', async () => {
  const server = await simServer(new SimScheduler(2), { memoryDatabase: true })
  const remote = new V2SyncClient(server.token, server.fetch)
  const fs = new MemoryFileSystem()
  const state = new MemoryStateStore()
  let unavailable = false
  const engine = new SyncEngine({
    client: new V2EngineClient(server.token, { fetch: server.fetch }),
    fs,
    state,
    selective: selectiveDefaults(),
    deleteGuard: false,
    peerPublications: {
      lookup: async (key) => ({
        status: unavailable && 'path' in key && key.path === 'a.bin' ? 'unavailable' : 'none',
      }),
    },
  })
  try {
    await remote.create('a.bin', 'aaa')
    const original = await remote.create('b.bin', 'bbb')
    if (original.status !== 'applied') throw new Error('test create failed')
    await engine.sync()
    const before = (await fs.stat('b.bin'))!
    await fs.writeAtomic('b.bin', new TextEncoder().encode('ccc'), before.mtime)
    unavailable = true
    await engine.sync()
    expect(await remote.content(original.file_id)).toEqual(Buffer.from('ccc'))
  } finally {
    await engine.stop()
    await server.close()
  }
})
