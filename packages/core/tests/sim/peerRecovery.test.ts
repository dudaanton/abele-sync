import { expect, it } from 'vitest'
import { MemoryStateStore, recoverPendingPullWrites, sha256 } from '../../src/index.js'
import type { PeerPublications } from '../../src/peerPublications.js'
import { MemoryStreamingFS } from './streamingMemoryFs.js'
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

it('defers recovery when the source ownership is unavailable', async () => {
  const fs = new MemoryStreamingFS(new SimScheduler(1))
  const state = new MemoryStateStore()
  const base = await row()
  await fs.writeAtomic(base.path, bytes, 1)
  await state.put(base)
  const stage = await fs.beginAtomicWrite('y.bin', 1, base)
  await stage.append(0, bytes)
  await stage.seal(base)
  const raw = JSON.stringify({
    fileId: 'f',
    seq: 2,
    versionId: 'v2',
    wirePath: 'y.bin',
    target: 'y.bin',
    from: 'x.bin',
    base,
    sha: base.sha,
    size: 1,
    mtime: 1,
    stageId: stage.id,
  })
  await state.setMeta('pull-write:f', raw)
  const peerPublications: PeerPublications = {
    lookup: async (key) => ({
      status: 'path' in key && key.path === 'x.bin' ? 'unavailable' : 'none',
    }),
  }
  const opts = { peerPublications }
  const report = await recoverPendingPullWrites(
    fs,
    state,
    ['f'],
    {
      getBlob: async () => bytes,
      openVersion: async () => {
        throw new Error('sealed stage')
      },
    },
    opts
  )
  expect(report.held).toEqual([expect.objectContaining({ file_id: 'f' })])
  expect(await fs.read('x.bin')).toEqual(bytes)
  expect(await fs.stat('y.bin')).toBeNull()
  expect(await state.getMeta('pull-write:f')).toBe(raw)
  expect(fs.stages.has(stage.id)).toBe(true)
})
