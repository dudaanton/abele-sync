import { expect, it } from 'vitest'
import {
  reconciliationById,
  reconciliationByPath,
  saveCurrentHeadOwners,
  writeReconciliation,
  type ReconciliationRecord,
} from '../../src/pullReconciliation.js'
import { DEFERRED_KEY } from '../../src/defer.js'
import { PendingPullWrites } from '../../src/pullWrite.js'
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

it('releases a passive owner without live evidence on first generation contact', async () => {
  const state = new MemoryStateStore()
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
  expect(await reconcileGeneration(state, 'new-generation')).toBe(true)
  expect(await reconciliationByPath(state, 'old.bin')).toEqual([])
  expect(await reconciliationById(state, record.fileId)).toBeNull()
  expect(await state.getMeta('reconciliation-current-head')).toBeNull()
})

it.each([
  'capture',
  'removal',
  'held order',
  'staged decision',
  'active intent',
  'unmatched artifact',
  'private handoff',
  'queued cleanup',
])('classifies a carried interrupted move with %s on restore', async (evidence) => {
  const state = new MemoryStateStore()
  await state.setCursor(1)
  const record: ReconciliationRecord = {
    schema: 1,
    interruptedMove: true,
    fileId: 'file',
    revision: 'revision',
    generation: null,
    connection: 'local',
    paths: ['Old.bin'],
    baseline: null,
    incoming: null,
    artifacts:
      evidence === 'capture'
        ? [{ kind: 'capture', id: 'capture' }]
        : evidence === 'unmatched artifact'
          ? [{ kind: 'stage', id: 'unmatched' }]
          : evidence === 'private handoff' || evidence === 'queued cleanup'
            ? [
                { kind: 'stage', id: 'stage' },
                { kind: 'receipt', id: 'receipt' },
              ]
            : [],
  }
  const intent = {
    fileId: 'file',
    versionId: 'incoming',
    target: 'Old.bin',
    wirePath: 'Old.bin',
    from: null,
    base: null,
    sha: 'a'.repeat(64),
    size: 1,
    mtime: 1,
    compatibilityHandoff: evidence === 'active intent' ? undefined : true,
    heldOrder: evidence === 'held order' ? 1 : undefined,
    stageId: 'stage',
    receiptId: 'receipt',
  }
  await writeReconciliation(state, record.fileId, record)
  await saveCurrentHeadOwners(state, new Map([[record.fileId, record.revision]]))
  if (evidence === 'removal') await state.setMeta('removal-source:file', 'capture')
  if (evidence === 'staged decision')
    await state.setMeta(
      DEFERRED_KEY,
      JSON.stringify({
        staged: [{ change: { file_id: 'file', path: 'Old.bin', seq: 1 }, base: null }],
      })
    )
  if (['held order', 'active intent', 'private handoff', 'queued cleanup'].includes(evidence))
    await state.setMeta('pull-write:file', JSON.stringify(intent))
  if (evidence === 'queued cleanup') {
    const writes = new PendingPullWrites(state)
    await writes.retireCompatibilityHandoff(state, record.fileId)
  }
  await reconcileGeneration(state, 'restored-generation')
  const cleanup = await state.getMeta('pull-cleanup-head')
  if (evidence === 'private handoff' || evidence === 'queued cleanup') {
    expect(await reconciliationByPath(state, 'old.bin')).toEqual([])
    expect(await state.getMeta('reconciliation-current-head')).toBeNull()
    expect(await state.getMeta('pull-write:file')).toBeNull()
    expect(JSON.parse((await state.getMeta(cleanup!))!)).toMatchObject({
      next: null,
      pending: { stageId: 'stage', receiptId: 'receipt' },
    })
  } else {
    expect(cleanup).toBeNull()
    expect(await reconciliationByPath(state, 'old.bin')).toEqual([record])
    expect(await state.getMeta('reconciliation-current-head')).toBe(
      JSON.stringify([['file', 'revision']])
    )
  }
})
