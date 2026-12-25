import { expect, it } from 'vitest'
import { MemoryStateStore } from '../../src/state.js'
import {
  reconciliationByPath,
  writeReconciliation,
  type ReconciliationRecord,
} from '../../src/pullReconciliation.js'
import { classifyReconciliation, type ReconciliationEvidence } from '../../src/pullReconciliation.js'

const active = { effect: 'public' } as const
const original = { content: 'original' } as const
const received = { content: 'received' } as const
const local = { content: 'local' } as const

it.each<[ReconciliationEvidence, string]>([
  [{}, 'ordinary'],
  [{ effect: 'private' }, 'private only'],
  [{ ...active, settlement: 'local' }, 'already settled'],
  [{ ...active, source: original }, 'original present'],
  [{ ...active, target: received }, 'received bytes present'],
  [active, 'absent by sync'],
  [{ ...active, source: local }, 'local content present'],
  [{ ...active, source: original, target: local }, 'both names occupied'],
  [{ ...active, captured: true }, 'captured victim'],
  [{ ...active, settlement: 'peer', source: original }, 'peer settled'],
  [{ ...active, departed: true, source: original }, 'departed or excluded'],
  [{ ...active, deferred: true }, 'deferred by user'],
  [{ ...active, blocked: 'state unreadable' }, 'blocked'],
  [{ effect: 'cleanup' }, 'cleanup only'],
])('classifies %j as %s', (evidence, state) => {
  expect(classifyReconciliation(evidence).state).toBe(state)
})

it('indexes overlapping physical paths and rolls back an interrupted update', async () => {
  const store = new MemoryStateStore()
  const record = (fileId: string, paths: string[]): ReconciliationRecord => ({
    schema: 1,
    connection: 'connection',
    generation: 'generation',
    revision: '1',
    fileId,
    paths,
    baseline: null,
    incoming: null,
    artifacts: [],
  })
  const a = record('a', ['Old.bin', 'Next.bin'])
  const b = record('b', ['next.bin'])
  await store.transaction(async (tx) => {
    await writeReconciliation(tx, 'a', a)
    await writeReconciliation(tx, 'b', b)
  })
  await expect(
    store.transaction(async (tx) => {
      await writeReconciliation(tx, 'a', record('a', ['different.bin']))
      throw new Error('interrupted')
    })
  ).rejects.toThrow('interrupted')
  expect(await reconciliationByPath(store, 'old.bin')).toEqual([a])
  expect(await reconciliationByPath(store, 'NEXT.BIN')).toEqual([a, b])
  expect(await reconciliationByPath(store, 'different.bin')).toEqual([])
  await store.transaction((tx) => writeReconciliation(tx, 'a', null))
  expect(await reconciliationByPath(store, 'old.bin')).toEqual([])
  expect(await reconciliationByPath(store, 'next.bin')).toEqual([b])
})
