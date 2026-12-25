import { expect, it } from 'vitest'
import { sha256 } from '../../src/index.js'
import { PeerBaselines, type PeerPublications } from '../../src/peerPublications.js'
import { MemoryStreamingFS } from './streamingMemoryFs.js'
import { DurableStateStore } from './durableState.js'
import { SimScheduler } from './scheduler.js'

const bytes = new Uint8Array([1])
const row = async () => ({
  path: 'x.bin',
  wirePath: 'x.bin',
  fileId: 'f',
  versionId: 'v1',
  sha: await sha256(bytes),
  size: 1,
  mtime: 1,
})

it('retires a held private download superseded by a completed peer installation', async () => {
  const scheduler = new SimScheduler(1)
  const fs = new MemoryStreamingFS(scheduler)
  const state = new DurableStateStore(scheduler)
  const entry = { ...(await row()), versionId: 'v2' }
  const stage = await fs.beginAtomicWrite('x.bin', 1, null)
  await stage.append(0, bytes)
  await stage.seal(entry)
  await state.setMeta(
    'pull-write:f',
    JSON.stringify({
      fileId: 'f',
      seq: 2,
      versionId: 'v2',
      target: 'x.bin',
      wirePath: 'x.bin',
      from: null,
      base: null,
      sha: entry.sha,
      size: 1,
      mtime: 1,
      stageId: stage.id,
      heldOrder: 1,
    })
  )
  await fs.writeAtomic('x.bin', bytes, 1)
  scheduler.crash()
  const reopened = fs.reopen()
  const ledger = state.reopen()
  const port: PeerPublications = {
    lookup: async () => ({
      status: 'published',
      entry,
      observed: (await reopened.stat('x.bin'))!,
      seq: 2,
      generation: null,
      revision: 'v2',
    }),
  }
  await new PeerBaselines(port, reopened, ledger, { excluded: () => false }).reconcile({
    fileId: 'f',
  })
  expect(await ledger.byFileId('f')).toMatchObject(entry)
  expect(await ledger.getMeta('pull-write:f')).toBeNull()
  expect(reopened.stages.has(stage.id)).toBe(false)
})
