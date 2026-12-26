import { expect, it } from 'vitest'
import {
  hasUnresolvedReconciliation,
  lookupReconciliation,
  lookupReconciliationPage,
} from '../../src/pullReconciliation.js'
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
  planRecovery,
  type ReconciliationEvidence,
} from '../../src/pullReconciliation.js'

const original = { sha: 'original', size: 1, fileId: 'file' }
const received = { sha: 'received', size: 1, fileId: 'file' }
const local = { sha: 'local', size: 1, fileId: 'file' }

it('settles an ownerless restriction before a standalone scan and keeps a live head handoff', async () => {
  const state = new MemoryStateStore()
  const fs = new MemoryFileSystem()
  for (const id of ['orphan', 'handoff']) {
    await writeReconciliation(state, id, {
      schema: 1,
      connection: 'former-peer',
      generation: null,
      revision: id,
      fileId: id,
      paths: [id + '.md'],
      baseline: null,
      incoming: null,
      artifacts: [],
    })
  }
  await state.setMeta('reconciliation-current-head', JSON.stringify([['handoff', 'handoff']]))

  const result = await peerScanFilter(undefined, fs, state, { excluded: () => false }, {})

  expect(result.filter.excluded('orphan.md', 1)).toBe(false)
  expect(await reconciliationByPath(state, 'orphan.md')).toEqual([])
  expect(result.filter.excluded('handoff.md', 1)).toBe(true)
})

it('skips per-file restriction lookups in an unchanged 30,000-entry vault', async () => {
  const fs = new MemoryFileSystem()
  const state = new MemoryStateStore()
  const content = new Uint8Array([1])
  const sha = await sha256(content)
  for (let index = 0; index < 30_000; index++) {
    const path = `note-${index}.bin`
    await fs.writeAtomic(path, content, 1)
    await state.put({ path, wirePath: path, fileId: path, versionId: 'v1', size: 1, mtime: 1, sha })
  }
  let contentReads = 0
  const read = fs.read.bind(fs)
  fs.read = async (path) => {
    contentReads++
    return read(path)
  }
  let lookups = 0
  let checks = 0
  const stopped = new MemoryStateStore()
  const port = {
    reconciliationOwner: 'running',
    lookup: async () => ({ status: 'none' as const }),
    lookupReconciliation: async (key: { fileId: string } | { path: string }) => {
      lookups++
      return lookupReconciliation([stopped], key)
    },
    hasUnresolvedReconciliation: async () => {
      checks++
      return hasUnresolvedReconciliation([stopped])
    },
  }
  const measure = async (access: PeerPublicationAccess) => {
    const start = performance.now()
    const { filter } = await peerScanFilter(access, fs, state, { excluded: () => false }, {})
    expect((await scan(fs, state, filter)).ops).toEqual([])
    return Math.round(performance.now() - start)
  }
  const baseline = await measure({ ...port, hasUnresolvedReconciliation: undefined })
  const baselineLookups = lookups
  lookups = 0
  const optimized = await measure(port)
  console.info({ baseline, optimized, baselineLookups, lookups, checks, contentReads })
  expect(baselineLookups).toBe(60_000)
  expect(lookups).toBe(0)
  expect(checks).toBe(1)
  expect(contentReads).toBe(0)
}, 120_000)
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
    hasUnresolvedReconciliation: () => hasUnresolvedReconciliation([stopped]),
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
  expect(await hasUnresolvedReconciliation([null])).toBe(true)
})

it.each([
  ['unobserved', 'retry'],
  ['unreadable', 'retry'],
  ['absent', 'restore head'],
] as const)('distinguishes %s disk evidence during a move', (kind, action) => {
  expect(
    planRecovery({
      evidence: 'pending',
      scope: 'included',
      head: 'live',
      source: { kind },
      target: { kind },
      absenceExplained: true,
    })
  ).toBe(action)
})

it.each([
  ['pending', 'included', 'separate', 'preserve'],
  ['pending', 'included', 'alias', 'resume'],
  ['stale peer', 'included', 'alias', 'retry'],
  ['changed generation', 'included', 'alias', 'retry'],
  ['pending', 'excluded', 'alias', 'respect scope'],
] as const)(
  'plans recovery from %s evidence, %s scope and %s names',
  (evidence, scope, names, action) => {
    const owned = { kind: 'present', ownership: 'baseline' } as const
    expect(
      planRecovery({
        evidence,
        scope,
        names,
        head: 'live',
        exactAttempt: true,
        source: owned,
        target: owned,
      })
    ).toBe(action)
  }
)

it('preserves a replacement before considering a committed settlement', () => {
  expect(
    planRecovery({
      evidence: 'committed',
      scope: 'included',
      head: 'live',
      source: { kind: 'absent' },
      target: { kind: 'present', ownership: 'independent' },
    })
  ).toBe('preserve')
})

it('fences local recovery claims before scan even without a current-head owner', async () => {
  const state = new MemoryStateStore()
  const fs = new MemoryFileSystem()
  const bytes = new Uint8Array([1])
  const base = {
    fileId: 'file',
    versionId: 'old',
    path: 'old.bin',
    wirePath: 'old.bin',
    size: bytes.length,
    mtime: 1,
    sha: await sha256(bytes),
  }
  await state.put(base)
  await fs.writeAtomic('new.bin', bytes, 1)
  await fs.writeAtomic('unrelated.bin', new Uint8Array([2]), 1)
  await writeReconciliation(state, base.fileId, {
    schema: 1,
    connection: 'local',
    generation: null,
    revision: 'move',
    fileId: base.fileId,
    paths: ['old.bin', 'new.bin'],
    baseline: base,
    incoming: null,
    artifacts: [],
  })
  expect((await scan(fs, state, { excluded: () => false })).ops).toMatchObject([
    { op: 'create', path: 'unrelated.bin' },
  ])
})

it('reads a page of file and path claims in at most two metadata transactions', async () => {
  const state = new MemoryStateStore()
  await writeReconciliation(state, 'claimed', {
    schema: 1,
    connection: 'peer',
    generation: null,
    revision: 'one',
    fileId: 'claimed',
    paths: ['Name.bin'],
    baseline: null,
    incoming: null,
    artifacts: [],
  })
  let batches = 0
  const host = new Proxy(state, {
    get(target, key) {
      if (key === 'getMetaMany')
        return async (keys: readonly string[]) => {
          batches++
          return new Map(
            await Promise.all(keys.map(async (name) => [name, await state.getMeta(name)] as const))
          )
        }
      const value = Reflect.get(target, key)
      return typeof value === 'function' ? value.bind(target) : value
    },
  })
  const keys = [{ fileId: 'claimed' }, { path: 'name.bin' }, { fileId: 'unused' }]
  expect((await lookupReconciliationPage([host], keys)).map((result) => result.status)).toEqual([
    'unresolved',
    'unresolved',
    'none',
  ])
  expect(batches).toBe(2)
  expect(
    (await lookupReconciliationPage([host, null], keys)).map((result) => result.status)
  ).toEqual(['unavailable', 'unavailable', 'unavailable'])
})
