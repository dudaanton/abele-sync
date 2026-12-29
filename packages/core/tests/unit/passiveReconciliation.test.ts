import { expect, it } from 'vitest'
import {
  reconciliationById,
  reconciliationByPath,
  saveCurrentHeadOwners,
  writeReconciliation,
} from '../../src/pullReconciliation.js'
import { reconcileGeneration } from '../../src/restoreGeneration.js'
import { MemoryStateStore } from '../../src/state.js'

it('shares the folded index and rejects public effect evidence in a passive record', async () => {
  const state = new MemoryStateStore()
  const record = {
    schema: 2 as const,
    fileId: 'file',
    revision: 'revision',
    generation: null,
    connection: 'local',
    paths: ['Old.bin', 'old.bin'],
    baseline: null,
    incoming: null,
    artifacts: [],
  }
  await writeReconciliation(state, record.fileId, record)
  expect(await reconciliationByPath(state, 'OLD.bin')).toEqual([record])
  await state.setMeta(
    'reconciliation:v1:file:file',
    JSON.stringify({ ...record, interruptedMove: true })
  )
  await expect(reconciliationById(state, record.fileId)).rejects.toThrow('unreadable')
  await state.setMeta('reconciliation:v1:file:file', JSON.stringify(record))
  await writeReconciliation(state, record.fileId, null)
  expect(await reconciliationByPath(state, 'OLD.bin')).toEqual([])
})

it('carries a matching passive owner through a generation transfer', async () => {
  const state = new MemoryStateStore()
  await state.setCursor(1)
  const record = {
    schema: 2 as const,
    fileId: 'file',
    revision: 'revision',
    generation: null,
    connection: 'local',
    paths: ['Old.bin'],
    baseline: null,
    incoming: null,
    artifacts: [],
  }
  await writeReconciliation(state, record.fileId, record)
  await saveCurrentHeadOwners(state, new Map([[record.fileId, record.revision]]))
  await reconcileGeneration(state, 'new-generation')
  expect(await reconciliationByPath(state, 'old.bin')).toEqual([
    { ...record, generation: 'new-generation' },
  ])
})
