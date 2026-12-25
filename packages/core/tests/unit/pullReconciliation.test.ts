import { expect, it } from 'vitest'
import { lookupReconciliation } from '../../src/pullReconciliation.js'
import {
  peerPushAllowed,
  peerScanFilter,
  type PeerPublicationAccess,
} from '../../src/peerPublications.js'
import { MemoryFileSystem } from '../../src/fs.js'
import { sha256 } from '../../src/hash.js'
import { scan } from '../../src/scanner.js'
import { MemoryStateStore } from '../../src/state.js'
import {
  reconciliationByPath,
  writeReconciliation,
  type ReconciliationRecord,
} from '../../src/pullReconciliation.js'
import {
  classifyReconciliation,
  type ReconciliationEvidence,
} from '../../src/pullReconciliation.js'

const original = { sha: 'original', size: 1, fileId: 'file' }
const received = { sha: 'received', size: 1, fileId: 'file' }
const local = { sha: 'local', size: 1, fileId: 'file' }
const record: ReconciliationRecord = {
  schema: 1,
  connection: 'connection',
  generation: 'generation',
  revision: 'move',
  fileId: 'file',
  paths: ['old.bin', 'new.bin'],
  baseline: { ...original, path: 'old.bin', wirePath: 'old.bin', versionId: 'old', mtime: 1 },
  incoming: { ...received, versionId: 'new' },
  artifacts: [],
}
const active = { effect: 'public', record } as const
const peer = { kind: 'peer', fileId: record.fileId, generation: record.generation } as const

it.each<[ReconciliationEvidence, string]>([
  [{}, 'ordinary'],
  [{ effect: 'private' }, 'private only'],
  [{ ...active, settlement: { ...peer, kind: 'local' } }, 'already settled'],
  [{ ...active, source: original }, 'original present'],
  [{ ...active, target: received }, 'received bytes present'],
  [active, 'absent by sync'],
  [{ ...active, source: local }, 'local content present'],
  [{ ...active, source: original, target: local }, 'both names occupied'],
  [{ ...active, captured: true }, 'captured victim'],
  [{ ...active, settlement: peer, source: original }, 'peer settled'],
  [{ ...active, departed: true, source: original }, 'departed or excluded'],
  [{ ...active, deferred: true }, 'deferred by user'],
  [{ ...active, blocked: 'state unreadable' }, 'blocked'],
  [{ effect: 'cleanup' }, 'cleanup only'],
  [{ blocked: 'state unreadable' }, 'blocked'],
  [{ ...active, target: { ...received, fileId: undefined } }, 'local content present'],
  [{ ...active, target: { ...received, fileId: 'occupant' } }, 'local content present'],
  [{ ...active, settlement: { ...peer, generation: 'previous' } }, 'absent by sync'],
  [{ ...active, settlement: peer, departed: true }, 'departed or excluded'],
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

it('fences scanner and fresh pushes using a stopped ledger', async () => {
  const stopped = new MemoryStateStore()
  const running = new MemoryStateStore()
  const fs = new MemoryFileSystem()
  const record: ReconciliationRecord = {
    schema: 1,
    connection: 'stopped',
    generation: null,
    revision: 'move',
    fileId: 'file',
    paths: ['old.bin', 'new.bin'],
    baseline: null,
    incoming: null,
    artifacts: [],
  }
  await stopped.transaction((tx) => writeReconciliation(tx, record.fileId, record))
  const original = {
    fileId: 'file',
    versionId: 'old',
    path: 'old.bin',
    wirePath: 'old.bin',
    size: 1,
    mtime: 1,
    sha: await sha256(new Uint8Array([1])),
  }
  await running.put(original)
  await running.put({
    ...original,
    fileId: 'unrelated-missing',
    path: 'missing.bin',
    wirePath: 'missing.bin',
  })
  await fs.writeAtomic('new.bin', new Uint8Array([1]), 1)
  await fs.writeAtomic('unrelated.bin', new Uint8Array([2]), 1)
  const port: PeerPublicationAccess = {
    lookup: async () => ({ status: 'none' }),
    lookupReconciliation: (key) => lookupReconciliation([stopped], key),
  }
  const { filter } = await peerScanFilter(port, fs, running, { excluded: () => false }, {})
  expect((await scan(fs, running, filter)).ops).toMatchObject([
    { op: 'delete', file_id: 'unrelated-missing' },
    { op: 'create', path: 'unrelated.bin' },
  ])
  expect(
    await peerPushAllowed(
      port,
      running,
      {
        op: 'delete',
        file_id: 'file',
        base_version_id: 'old',
      },
      original
    )
  ).toBe(false)
  expect(await lookupReconciliation([null], { path: 'new.bin' })).toEqual({ status: 'unavailable' })
})
