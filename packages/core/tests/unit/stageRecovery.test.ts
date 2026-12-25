import { expect, it, vi } from 'vitest'
import { MemoryFileSystem, type FileSystem } from '../../src/fs.js'
import { MemoryStateStore } from '../../src/state.js'
import { recoverOrphanStages } from '../../src/stageRecovery.js'

it('reaps only unowned durable push caches at the serial recovery boundary', async () => {
  const fs: FileSystem = new MemoryFileSystem(),
    state = new MemoryStateStore()
  const stages = [
    { id: 'orphan', purpose: 'push-cache' as const },
    { id: 'owned', purpose: 'push-cache' as const },
    { id: 'unclear', purpose: 'unknown' as const },
  ]
  fs.listStages = async function* () {
    yield* stages
  }
  const discard = vi.fn(async (_id: string) => {})
  fs.discardStage = discard
  await state.setMeta('pull-write:file', JSON.stringify({ stageId: 'owned' }))
  await recoverOrphanStages(fs, state)
  expect(discard).toHaveBeenCalledExactlyOnceWith('orphan')
  discard.mockClear()
  await state.setMeta('pull-cleanup:broken', '{')
  await recoverOrphanStages(fs, state)
  expect(discard).not.toHaveBeenCalled()
})

it('skips stage owner lookups when the filesystem has no stages', async () => {
  const fs: FileSystem = new MemoryFileSystem()
  fs.listStages = async function* () {}
  const state = new MemoryStateStore()
  const keys = vi.spyOn(state, 'metadataKeys')
  await recoverOrphanStages(fs, state)
  expect(keys.mock.calls).toEqual([['pull-private:']])
})
