import { decorateStateTransactions } from '../helpers/stateTransactions.js'
import { DurableStateStore } from '../sim/durableState.js'
import { EngineError } from '../../src/errors.js'
import { fileErrors, FileRetries } from '../../src/fileRetry.js'
import { pullHistoryKey } from '../../src/pullHistory.js'
import { PullPlacer, adoptExistingWithFallback } from '../../src/pullPlace.js'
import { retentionSnapshot } from '../../src/removalRetention.js'
import { expect, it } from 'vitest'
import { GENERATION_KEY, reconcileGeneration } from '../../src/restoreGeneration.js'
import { MemoryStreamingFS } from '../sim/streamingMemoryFs.js'
import { SimScheduler } from '../sim/scheduler.js'
import { PendingPullWrites } from '../../src/pullWrite.js'
import {
  lookupReconciliation,
  reconciliationById,
  saveCurrentHeadOwners,
  writeReconciliation,
} from '../../src/pullReconciliation.js'
import { peerEffectQueue } from '../../src/peerEffectQueue.js'
import type { ChangeItem, CommitOp } from '@abele/sync-protocol'
import { MemoryFileSystem, type FileSystem } from '../../src/fs.js'
import {
  MemoryStateStore,
  POINT_SETTLEMENT,
  type PointSettlementPlan,
  type StateStore,
} from '../../src/state.js'
import { ExpectedWrites } from '../../src/echo.js'
import { applyStaged, pull } from '../../src/puller.js'
import { sha256 } from '../../src/hash.js'
import { SyncEngine } from '../../src/engine.js'
import { StagedChanges } from '../../src/defer.js'
import { push, resumeJournal } from '../../src/pusher.js'
import { scan } from '../../src/scanner.js'
import { recoverOrphanStages } from '../../src/stageRecovery.js'
import type { AtomicStage } from '../../src/streaming.js'
import { selectiveDefaults } from '../../src/selective.js'
import type { EngineClient } from '../../src/engineClient.js'
import { recoverPendingPullWrites, recoverPullIntents } from '../../src/pullRecovery.js'

async function seedCurrentHeadHandoff(
  state: StateStore,
  entries: Record<string, string>,
  interruptedMove?: true
) {
  const owners = new Map<string, string>()
  for (const [fileId, path] of Object.entries(entries)) {
    const revision = `handoff-${fileId}`
    await writeReconciliation(state, fileId, {
      schema: 1,
      fileId,
      paths: [path],
      connection: 'local',
      generation: null,
      revision,
      baseline: await state.byFileId(fileId),
      interruptedMove,
      incoming: null,
      artifacts: [],
    })
    owners.set(fileId, revision)
  }
  await saveCurrentHeadOwners(state, owners)
}

it.each([1, 4])('D-015 settles a buffered move from the current head (%i bytes)', async (size) => {
  const f = await fixture()
  f.bytes = new Uint8Array(size).fill(2)
  f.sha = await sha256(f.bytes)
  const old = new Uint8Array([1])
  const base = {
    path: 'before.bin',
    wirePath: 'before.bin',
    fileId: 'file',
    versionId: 'old',
    sha: await sha256(old),
    size: 1,
    mtime: 1,
  }
  await f.state.put(base)
  await f.fs.writeAtomic('file.bin', old, 1)
  await f.state.setMeta(
    'pull-write:file',
    JSON.stringify({
      fileId: 'file',
      versionId: 'new',
      wirePath: 'file.bin',
      sha: f.sha,
      size,
      mtime: 2,
      target: 'file.bin',
      from: 'before.bin',
      base,
    })
  )
  let downloads = 0
  const client = {
    state: async () => ({ head_seq: 2 }),
    manifest: async () => ({
      items: [{ ...f.change, size, sha: f.sha }],
      next: null,
      head_seq: 2,
    }),
    changes: async () => ({ items: [], next_since: 2, head_seq: 2 }),
    getBlob: async () => {
      downloads++
      return f.bytes
    },
  } as unknown as EngineClient
  await recoverPullIntents(f.fs, f.state, ['file'], client)
  expect(downloads).toBe(0)
  expect(await f.fs.read('file.bin')).toEqual(old)
  await f.state.setCursor(2)
  await pull(client, f.fs, f.state, {
    expected: new ExpectedWrites(),
    filter: { excluded: () => false },
    dirty: new Set(),
    prefetchBytes: 64,
  })
  expect(await f.fs.read('file.bin')).toEqual(f.bytes)
  expect(await f.state.get('before.bin')).toBeNull()
  expect(await f.state.get('file.bin')).toMatchObject({ versionId: 'new' })
  expect(await f.state.getMeta('pull-write:file')).toBeNull()
  expect(downloads).toBe(1)
})

async function fixture() {
  const fs: FileSystem = new MemoryFileSystem(),
    state = new MemoryStateStore()
  const bytes = new Uint8Array([2]),
    sha = await sha256(bytes)
  const change: ChangeItem = {
    seq: 2,
    file_id: 'file',
    version_id: 'new',
    path: 'file.bin',
    prev_path: null,
    op: 'modify',
    sha,
    size: 1,
    mtime: 2,
    kind: 'attachment',
    actor: { kind: 'system', id: 'server', name: 'server' },
    at: '',
  }
  const client = {
    openVersion: async () => ({
      size: 1,
      read: async () => bytes,
      assertUnchanged: async () => {},
      close: async () => {},
    }),
  } as unknown as EngineClient
  return { fs, state, bytes, sha, change, client }
}
it('adds no reads or transactions to ordinary receipt publication and cleanup', async () => {
  const f = await fixture()
  const counts = { transactions: 0, metadata: 0, reads: 0, privateProbes: 0 }
  decorateStateTransactions(f.state, (state) => {
    const transaction = state.transaction.bind(state)
    const getMeta = state.getMeta!.bind(state)
    state.transaction = (work) => {
      counts.transactions++
      return transaction(work)
    }
    state.getMeta = (key) => {
      counts.metadata++
      return getMeta(key)
    }
  })
  const read = f.fs.read.bind(f.fs)
  f.fs.read = (path) => {
    counts.reads++
    return read(path)
  }
  f.fs.privateArtifactMissing = async () => {
    counts.privateProbes++
    return true
  }
  await pull(
    {
      ...f.client,
      getBlob: async () => f.bytes,
      state: async () => ({ head_seq: 2 }),
      manifest: async () => ({ items: [{ ...f.change, op: 'create' }], next: null, head_seq: 2 }),
      changes: async () => ({ items: [], next_since: 2, head_seq: 2 }),
    } as unknown as EngineClient,
    f.fs,
    f.state,
    { expected: new ExpectedWrites(), dirty: new Set(), filter: { excluded: () => false } }
  )
  expect(await f.state.byFileId('file')).toMatchObject({ versionId: 'new' })
  expect(counts).toEqual({ transactions: 7, metadata: 78, reads: 0, privateProbes: 0 })
})

it.each([undefined, 11])(
  'recovery orders a receipt by its real sequence, never a synthetic one (seq=%s)',
  async (seq) => {
    const f = await fixture()
    const old = new Uint8Array([1])
    const base = {
      path: 'file.bin',
      wirePath: 'file.bin',
      fileId: 'file',
      versionId: 'old',
      sha: await sha256(old),
      size: 1,
      mtime: 1,
    }
    await f.fs.writeAtomic('file.bin', old, 1)
    await f.state.put(base)
    await f.state.setMeta(
      'pull-applied:file',
      JSON.stringify({ generation: null, seq: 10, version: 'old', absent: false })
    )
    await f.fs.conditionalFile!({
      path: 'file.bin',
      expected: base,
      effect: { kind: 'write', bytes: f.bytes, mtime: 2, receipt: 'receipt' },
    })
    await f.state.setMeta(
      'pull-write:file',
      JSON.stringify({
        ...(seq === undefined ? {} : { seq }),
        receiptId: 'receipt',
        fileId: 'file',
        versionId: 'new',
        wirePath: 'file.bin',
        sha: f.sha,
        size: 1,
        mtime: 2,
        target: 'file.bin',
        from: null,
        base,
      })
    )
    await recoverPendingPullWrites(f.fs, f.state, ['file'])
    expect(await f.state.byFileId('file')).toMatchObject({ versionId: 'new' })
    expect(await f.state.getMeta('pull-write:file')).toBeNull()
    const proof = await f.state.getMeta('pull-applied:file')
    if (seq === undefined) expect(proof).toBeNull()
    else expect(JSON.parse(proof!)).toMatchObject({ seq: 11, version: 'new' })
  }
)
it('D-016 persists pull ownership before stage allocation and keeps its stage id before creation', async () => {
  const f = await fixture()
  f.fs.reopenStage = async () => {
    throw new Error('no stage')
  }
  f.fs.beginAtomicWrite = async (_path, _mtime, _base, beforeCreate) => {
    expect(await f.state.getMeta('pull-write:file')).not.toBeNull()
    expect(beforeCreate).toBeTypeOf('function')
    await beforeCreate!('allocated')
    expect(JSON.parse((await f.state.getMeta('pull-write:file'))!).stageId).toBe('allocated')
    throw new Error('allocation interrupted')
  }
  await expect(
    applyStaged(f.client, f.fs, f.state, [f.change], {
      expected: new ExpectedWrites(),
      prefetchBytes: 0,
      dirty: new Set(),
      filter: { excluded: () => false },
    })
  ).rejects.toThrow('allocation interrupted')
})

it('D-016 retains the intent through stage discard after the installed file ledger is durable', async () => {
  const f = await fixture()
  const stage = {
    id: 'stage',
    offset: 0,
    append: async () => {},
    seal: async () => {},
    commit: async () => {
      await f.fs.writeAtomic('file.bin', f.bytes, 2)
    },
    discard: async () => {
      expect(await f.state.get('file.bin')).toMatchObject({ versionId: 'new' })
      expect(await f.state.getMeta('pull-write:file')).not.toBeNull()
    },
  }
  f.fs.beginAtomicWrite = async () => stage
  f.fs.reopenStage = async () => stage
  await applyStaged(f.client, f.fs, f.state, [f.change], {
    expected: new ExpectedWrites(),
    prefetchBytes: 0,
    dirty: new Set(),
    filter: { excluded: () => false },
  })
  expect(await f.state.getMeta('pull-write:file')).toBeNull()
})

it('D-016 engine startup settles a completed old-version pull before scan or a newer feed', async () => {
  const f = await fixture()
  const base = {
    path: 'file.bin',
    wirePath: 'file.bin',
    fileId: 'file',
    versionId: 'old',
    sha: await sha256(new Uint8Array([1])),
    size: 1,
    mtime: 1,
  }
  await f.state.put(base)
  await f.fs.writeAtomic('file.bin', new Uint8Array([1]), 1)
  await f.fs.conditionalFile!({
    path: 'file.bin',
    expected: base,
    effect: { kind: 'write', bytes: f.bytes, mtime: 2, receipt: 'completed-pull' },
  })
  await f.state.setCursor(1)
  await f.state.setMeta(
    'pull-write:file',
    JSON.stringify({
      receiptId: 'completed-pull',
      fileId: 'file',
      versionId: 'new',
      wirePath: 'file.bin',
      sha: f.sha,
      size: 1,
      mtime: 2,
      target: 'file.bin',
      from: null,
      base,
    })
  )
  const client = {
    state: async () => ({ head_seq: 2, settings: { max_file_bytes: 10000, quota_bytes: null } }),
    changes: async () => ({ items: [], next_since: 2, head_seq: 2 }),
  } as unknown as EngineClient
  const engine = new SyncEngine({
    fs: f.fs,
    state: f.state,
    client,
    selective: selectiveDefaults(),
  })
  await engine.sync()
  expect(await f.state.get('file.bin')).toMatchObject({ versionId: 'new' })
  expect(await f.state.getMeta('pull-write:file')).toBeNull()
  await engine.stop()
})

it('re-places a same-version file from a complete current manifest', async () => {
  const f = await fixture()
  await f.state.setCursor(5)
  await f.state.put({
    path: f.change.path,
    wirePath: f.change.path,
    fileId: f.change.file_id,
    versionId: f.change.version_id,
    sha: f.sha,
    size: 1,
    mtime: 2,
  })
  await f.state.put({
    path: 'gone.bin',
    wirePath: 'gone.bin',
    fileId: 'gone',
    versionId: 'old',
    sha: f.sha,
    size: 1,
    mtime: 1,
  })
  let manifests = 0
  Object.assign(f.client, {
    changes: async () => ({ items: [], next_since: 5, head_seq: 5 }),
    getBlob: async () => f.bytes,
    state: async () => ({ head_seq: 5 }),
    manifest: async (cursor: string | null) => {
      manifests++
      return cursor === null
        ? { items: [], next: 'last', head_seq: 5 }
        : { items: [f.change], next: null, head_seq: 5 }
    },
  })
  const options = {
    filter: { excluded: () => false },
    expected: new ExpectedWrites(),
    dirty: new Set<string>(),
    protectMissing: true,
    prefetchBytes: 0,
  }
  await pull(f.client, f.fs, f.state, options)
  expect(manifests).toBe(0)
  expect(await f.fs.stat(f.change.path)).toBeNull()
  await seedCurrentHeadHandoff(f.state, { [f.change.file_id]: f.change.path, gone: 'gone.bin' })
  const report = await pull(f.client, f.fs, f.state, options)
  expect(manifests).toBe(2)
  expect(report.currentHeadAbsent).toEqual(['gone'])
  expect(await f.state.byFileId('gone')).toBeNull()
  expect(await f.fs.read(f.change.path)).toEqual(f.bytes)
  expect(await f.state.getCursor()).toBe(5)
})

it('does not place a version from a manifest whose last page changed heads', async () => {
  const f = await fixture()
  await f.state.setCursor(5)
  let downloads = 0
  Object.assign(f.client, {
    changes: async () => ({ items: [], next_since: 5, head_seq: 5 }),
    state: async () => ({ head_seq: 6 }),
    getBlob: async () => {
      downloads++
      return f.bytes
    },
    manifest: async (cursor: string | null) =>
      cursor === null
        ? { items: [f.change], next: 'last', head_seq: 5 }
        : { items: [], next: null, head_seq: 6 },
  })
  await seedCurrentHeadHandoff(f.state, { [f.change.file_id]: f.change.path })
  const report = await pull(f.client, f.fs, f.state, {
    filter: { excluded: () => false },
    expected: new ExpectedWrites(),
    dirty: new Set<string>(),
  })
  expect(report.currentHeadUnavailable).toBe(true)
  expect(report.currentHeadAbsent).toBeUndefined()
  expect(await f.fs.stat(f.change.path)).toBeNull()
  expect(downloads).toBe(0)
})

it.each([0, 5])(
  'keeps selected feed work recoverable at cursor %i if the manifest changes',
  async (cursor) => {
    const f = await fixture()
    await f.state.setCursor(cursor)
    await f.state.put({
      path: f.change.path,
      wirePath: f.change.path,
      fileId: f.change.file_id,
      versionId: 'original',
      sha: f.sha,
      size: 1,
      mtime: 1,
    })
    await f.fs.writeAtomic(f.change.path, f.bytes, 1)
    Object.assign(f.client, {
      changes: async (since: number) => ({
        items: since < 6 ? [{ ...f.change, seq: 6 }] : [],
        next_since: 6,
        head_seq: 6,
      }),
      getBlob: async () => f.bytes,
      state: async () => ({ head_seq: 7 }),
      manifest: async () => ({ items: [], next: null, head_seq: 5 }),
    })
    const options = {
      filter: { excluded: () => false },
      expected: new ExpectedWrites(),
      dirty: new Set<string>(),
      protectMissing: true,
      prefetchBytes: 0,
    }
    await seedCurrentHeadHandoff(f.state, { [f.change.file_id]: f.change.path })
    const interrupted = await pull(f.client, f.fs, f.state, options)
    expect(interrupted.currentHeadUnavailable).toBe(true)
    expect(await f.fs.read(f.change.path)).toEqual(f.bytes)
    Object.assign(f.client, {
      state: async () => ({ head_seq: 6 }),
      manifest: async () => ({ items: [{ ...f.change, seq: 6 }], next: null, head_seq: 6 }),
    })
    await pull(f.client, f.fs, f.state, options)
    expect(await f.state.byFileId(f.change.file_id)).toMatchObject({
      versionId: f.change.version_id,
    })
  }
)

it.each(['buffered update', 'staged move'] as const)(
  'releases the protected %s through direct recovery',
  async (kind) => {
    const f = await fixture()
    const fs = new MemoryStreamingFS(new SimScheduler(1))
    const old = new Uint8Array([1])
    const base = {
      fileId: f.change.file_id,
      versionId: 'old',
      path: 'old.bin',
      wirePath: 'old.bin',
      sha: await sha256(old),
      size: 1,
      mtime: 1,
    }
    await f.state.put(base)
    const moved = kind === 'staged move'
    const path = moved ? f.change.path : base.path
    if (!moved) await fs.writeAtomic(path, old, base.mtime)
    const change = {
      ...f.change,
      path,
      op: moved ? ('move' as const) : ('modify' as const),
      prev_path: moved ? base.path : null,
    }
    await new PendingPullWrites(f.state, fs).prepare(
      change,
      base,
      path,
      change.prev_path,
      moved ? 'lost-stage' : undefined,
      moved ? undefined : 'receipt',
      undefined,
      moved ? true : undefined,
      'owner'
    )
    let lookups = 0
    const options = {
      filter: { excluded: () => false },
      expected: new ExpectedWrites(),
      peerPublications: {
        lookup: async () => ({ status: 'none' as const }),
        lookupReconciliation: async () => {
          lookups++
          return { status: 'none' as const }
        },
        withEffectTurn: peerEffectQueue(),
        reconciliationOwner: 'owner',
      },
    }
    const client = {
      state: async () => ({ head_seq: change.seq }),
      manifest: async () => ({ items: [change], next: null, head_seq: change.seq }),
      changes: async () => ({ items: [], next_since: change.seq, head_seq: change.seq }),
      openVersion: f.client.openVersion,
      getBlob: async () => f.bytes,
    } as unknown as EngineClient
    await recoverPullIntents(fs, f.state, [base.fileId], client, options)
    expect(lookups).toBeGreaterThan(0)
    const pending = await f.state.getMeta('pull-write:file')
    if (moved) {
      expect(JSON.parse(pending!)).toMatchObject({
        compatibilityHandoff: true,
        stageId: 'lost-stage',
      })
    } else expect(pending).toBeNull()
    await f.state.setCursor(change.seq)
    await pull(client, fs, f.state, { ...options, dirty: new Set() })
    expect(await fs.read(path)).toEqual(f.bytes)
    expect(await f.state.getMeta('pull-write:file')).toBeNull()
    expect(await lookupReconciliation([f.state], { fileId: base.fileId })).toEqual({
      status: 'none',
    })
  }
)

it('hands an interrupted update to the new generation until current absence is confirmed', async () => {
  const f = await fixture()
  await f.state.setMeta(GENERATION_KEY, 'old-generation')
  const base = {
    fileId: f.change.file_id,
    versionId: 'old',
    path: f.change.path,
    wirePath: f.change.path,
    sha: f.sha,
    size: 1,
    mtime: 1,
  }
  await f.state.put(base)
  await new PendingPullWrites(f.state).prepare(
    f.change,
    base,
    base.path,
    null,
    undefined,
    'receipt',
    undefined,
    undefined,
    'owner'
  )
  await reconcileGeneration(f.state, 'new-generation')
  expect(await f.state.getMeta('pull-write:file')).toBeNull()
  expect(await lookupReconciliation([f.state], { fileId: base.fileId })).toMatchObject({
    status: 'unresolved',
  })
  Object.assign(f.client, {
    changes: async () => ({ items: [], next_since: 5, head_seq: 5 }),
    state: async () => ({ head_seq: 5 }),
    manifest: async () => ({ items: [], next: null, head_seq: 5 }),
  })
  await pull(f.client, f.fs, f.state, {
    filter: { excluded: () => false },
    expected: new ExpectedWrites(),
    dirty: new Set<string>(),
  })
  expect(await lookupReconciliation([f.state], { fileId: base.fileId })).toEqual({ status: 'none' })
})

it('settles a selected feed hold when the complete head confirms an untracked identity is gone', async () => {
  const f = await fixture()
  await f.state.setCursor(5)
  Object.assign(f.client, {
    changes: async (cursor: number) => ({
      items: cursor < 6 ? [{ ...f.change, seq: 6 }] : [],
      next_since: 7,
      head_seq: 7,
    }),
    manifest: async () => ({ items: [], next: null, head_seq: 7 }),
    state: async () => ({ head_seq: 7 }),
  })
  await seedCurrentHeadHandoff(f.state, { [f.change.file_id]: f.change.path })
  const report = await pull(f.client, f.fs, f.state, {
    filter: { excluded: () => false },
    expected: new ExpectedWrites(),
    dirty: new Set<string>(),
  })
  expect(report.currentHeadAbsent).toEqual([f.change.file_id])
  expect(report.held).toEqual([])
  expect(await f.state.getCursor()).toBe(7)
})

it('releases a departed handoff while leaving excluded bytes in place', async () => {
  const f = await fixture()
  await f.state.setCursor(5)
  await f.fs.writeAtomic(f.change.path, f.bytes, 1)
  await seedCurrentHeadHandoff(f.state, { [f.change.file_id]: f.change.path }, true)
  Object.assign(f.client, {
    changes: async () => ({ items: [], next_since: 5, head_seq: 5 }),
    manifest: async () => ({ items: [], next: null, head_seq: 5 }),
    state: async () => ({ head_seq: 5 }),
  })

  await pull(f.client, f.fs, f.state, {
    filter: { excluded: (path) => path === f.change.path },
    expected: new ExpectedWrites(),
    dirty: new Set<string>(),
  })

  expect(await lookupReconciliation([f.state], { fileId: f.change.file_id })).toEqual({
    status: 'none',
  })
  expect(await f.fs.read(f.change.path)).toEqual(f.bytes)
})

it('hands a private in-place receipt to the current head without replaying it', async () => {
  const f = await fixture()
  const path = f.change.path
  await new PendingPullWrites(f.state).prepare(
    f.change,
    null,
    path,
    null,
    undefined,
    'unused-receipt'
  )
  const requests: string[] = []
  await recoverPullIntents(f.fs, f.state, [f.change.file_id], {
    getBlob: async (hash) => {
      requests.push(hash)
      throw new Error('historical download')
    },
  })
  expect(requests).toEqual([])
  expect(await f.state.getMeta('pull-write:file')).toBeNull()
  expect(await lookupReconciliation([f.state], { path })).toMatchObject({ status: 'unresolved' })
  await f.state.setCursor(5)
  const head = { ...f.change, version_id: 'current', seq: 5 }
  Object.assign(f.client, {
    changes: async () => ({ items: [], next_since: 5, head_seq: 5 }),
    manifest: async () => ({ items: [head], next: null, head_seq: 5 }),
    state: async () => ({ head_seq: 5 }),
    getBlob: async () => f.bytes,
  })
  let cleanupAttempts = 0
  const discard = f.fs.discardInstallation?.bind(f.fs)
  f.fs.discardInstallation = async (id) => {
    if (id !== 'unused-receipt') return discard?.(id)
    if (++cleanupAttempts === 1) throw new Error('interrupted receipt cleanup')
  }
  const opts = {
    filter: { excluded: () => false },
    expected: new ExpectedWrites(),
    dirty: new Set<string>(),
  }
  await expect(pull(f.client, f.fs, f.state, opts)).rejects.toThrow('interrupted receipt cleanup')
  expect(await lookupReconciliation([f.state], { path })).toMatchObject({ status: 'unresolved' })
  await pull(f.client, f.fs, f.state, opts)
  expect(cleanupAttempts).toBe(2)
  expect(await f.fs.read(path)).toEqual(f.bytes)
  expect(await f.state.byFileId(f.change.file_id)).toMatchObject({ versionId: 'current' })
  expect(await lookupReconciliation([f.state], { path })).toEqual({ status: 'none' })
})

it('keeps the in-place handoff owner through protected current-head preparation', async () => {
  const f = await fixture()
  const path = f.change.path
  const old = new Uint8Array([1])
  const base = {
    fileId: f.change.file_id,
    path,
    wirePath: path,
    versionId: 'old',
    sha: await sha256(old),
    size: 1,
    mtime: 1,
  }
  await f.state.put(base)
  await f.fs.writeAtomic(path, old, 1)
  await new PendingPullWrites(f.state).prepare(f.change, base, path, null, undefined, 'legacy')
  await recoverPullIntents(f.fs, f.state, [base.fileId], undefined, {})
  const restriction = await lookupReconciliation([f.state], { path })
  const conditional = f.fs.conditionalFile!.bind(f.fs)
  f.fs.conditionalFile = async (op) => {
    if (op.effect.kind === 'write')
      expect(await lookupReconciliation([f.state], { path })).toEqual(restriction)
    return conditional(op)
  }
  await f.state.setCursor(5)
  Object.assign(f.client, {
    changes: async () => ({ items: [], next_since: 5, head_seq: 5 }),
    manifest: async () => ({
      items: [{ ...f.change, version_id: 'current', seq: 5 }],
      next: null,
      head_seq: 5,
    }),
    state: async () => ({ head_seq: 5 }),
    getBlob: async () => f.bytes,
  })
  await pull(f.client, f.fs, f.state, {
    filter: { excluded: () => false },
    expected: new ExpectedWrites(),
    dirty: new Set<string>(),
    peerPublications: {
      lookup: async () => ({ status: 'none' }),
      withEffectTurn: peerEffectQueue(),
      reconciliationOwner: 'owner',
    },
  })
  expect(await f.fs.read(path)).toEqual(f.bytes)
  expect(await f.state.getMeta('reconciliation-current-head')).toBeNull()
  expect(await lookupReconciliation([f.state], { path })).toEqual({ status: 'none' })
})

it('keeps a partial in-place stage owned across restart until cleanup', async () => {
  const f = await fixture()
  const fs = new MemoryStreamingFS(new SimScheduler(1))
  const stage = await fs.beginAtomicWrite(f.change.path, 2, null)
  await stage.append(0, f.bytes)
  await new PendingPullWrites(f.state, fs).prepare(
    { ...f.change, size: 2 },
    null,
    f.change.path,
    null,
    stage.id
  )
  await recoverPullIntents(fs, f.state, [f.change.file_id], undefined, {})
  expect(fs.stages.has(stage.id)).toBe(true)
  expect(JSON.parse((await f.state.getMeta('pull-write:file'))!)).toMatchObject({
    compatibilityHandoff: true,
    stageId: stage.id,
  })

  // Only a verified head can retire the compatibility handoff and its stage.
  await recoverPullIntents(fs, f.state, [f.change.file_id])
  expect(fs.stages.has(stage.id)).toBe(true)
  await f.state.setCursor(2)
  Object.assign(f.client, {
    changes: async () => ({ items: [], next_since: 2, head_seq: 2 }),
    manifest: async () => ({ items: [], next: null, head_seq: 2 }),
    state: async () => ({ head_seq: 2 }),
  })
  await pull(f.client, fs, f.state, {
    filter: { excluded: () => false },
    expected: new ExpectedWrites(),
    dirty: new Set(),
  })
  expect(fs.stages.has(stage.id)).toBe(false)
  expect(await f.state.getMeta('pull-write:file')).toBeNull()
  expect(await f.state.getMeta('pull-cleanup-head')).toBeNull()
  expect(await fs.stat(f.change.path)).toBeNull()
  expect(await lookupReconciliation([f.state], { path: f.change.path })).toEqual({ status: 'none' })
})

it.each(['absent', 'edited', 'original', 'unproven'] as const)(
  'hands off an interrupted move without replay or undo (%s)',
  async (scenario) => {
    const occupied = scenario !== 'absent'
    const original = scenario === 'original'
    const unproven = scenario === 'unproven'
    const f = await fixture()
    const source = 'old.bin'
    const target = f.change.path
    const old = new Uint8Array([1])
    const base = {
      fileId: f.change.file_id,
      path: source,
      wirePath: source,
      versionId: 'old',
      sha: await sha256(old),
      size: 1,
      mtime: 1,
    }
    await f.state.put(base)
    let sourceIdentity: string | undefined
    if (original || unproven) {
      await f.fs.writeAtomic(source, old, 1)
      sourceIdentity = (await f.fs.fileIdentity?.(source)) ?? undefined
      expect(sourceIdentity).toBeDefined()
      if (original) await f.fs.move(source, target)
      else {
        await f.fs.remove(source)
        await f.fs.writeAtomic(target, old, 1)
      }
    }
    if (occupied) {
      if (!original && !unproven) await f.fs.writeAtomic(target, new Uint8Array([9]), 3)
      await f.fs.writeAtomic(source, new Uint8Array([8]), 4)
    }
    const move = { ...f.change, op: 'move' as const, prev_path: source }
    await new PendingPullWrites(f.state).prepare(
      move,
      base,
      target,
      source,
      undefined,
      undefined,
      sourceIdentity,
      true
    )
    const before = await f.fs.stat(target)
    const reads: string[] = []
    await recoverPullIntents(f.fs, f.state, [base.fileId], {
      getBlob: async (hash) => {
        reads.push(hash)
        throw new Error('historical download')
      },
    })
    expect(reads).toEqual([])
    expect(await f.state.getMeta('pull-write:file')).toBeNull()
    if (occupied) expect(await f.fs.read(source)).toEqual(new Uint8Array([8]))
    else expect(await f.fs.stat(source)).toBeNull()
    expect(await f.fs.stat(target)).toEqual(before)
    for (const path of [source, target])
      expect(await lookupReconciliation([f.state], { path })).toMatchObject({
        status: 'unresolved',
      })

    await f.state.setCursor(5)
    Object.assign(f.client, {
      changes: async () => ({ items: [], next_since: 5, head_seq: 5 }),
      manifest: async () => ({
        items: [{ ...move, version_id: 'current', seq: 5 }],
        next: null,
        head_seq: 5,
      }),
      state: async () => ({ head_seq: 5 }),
      getBlob: async () => f.bytes,
    })
    const opts = {
      expected: new ExpectedWrites(),
      filter: { excluded: () => false },
      dirty: new Set<string>(),
      protectMissing: true,
    }
    const conditional = f.fs.conditionalFile!.bind(f.fs)
    let copy: string | undefined
    if (scenario === 'edited') {
      f.fs.conditionalFile = async (op) => {
        const applied = await conditional(op)
        if (applied && op.effect.kind === 'move' && op.path === target) {
          copy = op.effect.to
          throw new Error('interrupted after preserving local bytes')
        }
        return applied
      }
      await expect(pull(f.client, f.fs, f.state, opts)).rejects.toThrow(
        'interrupted after preserving'
      )
      expect(await lookupReconciliation([f.state], { path: copy! })).toMatchObject({
        status: 'unresolved',
      })
      expect(await f.fs.read(copy!)).toEqual(new Uint8Array([9]))
    }
    const report = await pull(f.client, f.fs, f.state, opts)
    if (unproven) {
      // Equal old bytes without the original identity are user content.
      // Placement can finish once a public copy preserves those bytes.
      const copies: Uint8Array[] = []
      for await (const file of f.fs.list())
        if (file.path !== target && !file.path.startsWith('.abele-sync/'))
          copies.push(await f.fs.read(file.path))
      expect(copies).toContainEqual(old)
      expect(await retentionSnapshot(f.fs)).toEqual([])
      expect(report.held).toEqual([])
    }
    expect(await f.fs.stat(source)).toBeNull()
    expect(await f.fs.read(target)).toEqual(f.bytes)
    if (copy || original) {
      if (copy) expect(await f.fs.read(copy)).toEqual(new Uint8Array([9]))
      const bodies: number[][] = []
      for await (const file of f.fs.list())
        if (!file.path.startsWith('.abele-sync/')) bodies.push([...(await f.fs.read(file.path))])
      expect(bodies).toContainEqual([8])
      if (original) {
        expect(bodies).not.toContainEqual([1])
        const [retained] = await retentionSnapshot(f.fs)
        expect(retained?.path).toBe(target)
        expect(await f.fs.read(retained!.victim)).toEqual(old)
      }
    }
    expect(await lookupReconciliation([f.state], { path: target })).toEqual({ status: 'none' })
  }
)

it('records the original object identity before installing a streamed in-place update', async () => {
  const f = await fixture()
  const fs = new MemoryStreamingFS(new SimScheduler(1))
  const old = new Uint8Array([1])
  const base = {
    path: f.change.path,
    wirePath: f.change.path,
    fileId: f.change.file_id,
    versionId: 'old',
    sha: await sha256(old),
    size: old.length,
    mtime: 1,
  }
  await fs.writeAtomic(base.path, old, base.mtime)
  await f.state.put(base)
  const identity = await fs.fileIdentity(base.path)
  expect(identity).toBeTruthy()
  const begin = fs.beginAtomicWrite.bind(fs)
  let plannedIdentity: string | undefined
  let restrictedIdentity: string | undefined
  fs.beginAtomicWrite = async (...args) => {
    const stage = await begin(...args)
    const commit = stage.commit.bind(stage)
    stage.commit = async (...commitArgs) => {
      const raw = await f.state.getMeta('pull-write:' + base.fileId)
      plannedIdentity = raw ? JSON.parse(raw).sourceIdentity : undefined
      restrictedIdentity = (await reconciliationById(f.state, base.fileId))?.baselineIdentity
      return commit(...commitArgs)
    }
    return stage
  }
  const client = {
    ...f.client,
    state: async () => ({ head_seq: 2 }),
    manifest: async () => ({ items: [f.change], next: null, head_seq: 2 }),
    changes: async () => ({ items: [], next_since: 2, head_seq: 2 }),
  } as unknown as EngineClient
  await pull(client, fs, f.state, {
    expected: new ExpectedWrites(),
    dirty: new Set(),
    prefetchBytes: 0,
    filter: { excluded: () => false },
    peerPublications: {
      lookup: async () => ({ status: 'none' as const }),
      withEffectTurn: peerEffectQueue(),
      reconciliationOwner: 'local',
    },
  })
  expect(await fs.read(base.path)).toEqual(f.bytes)
  expect(plannedIdentity).toBe(identity)
  expect(restrictedIdentity).toBe(identity)
})

it('preserves a replaced object even when its bytes match the verified head', async () => {
  const f = await fixture()
  const path = f.change.path
  await f.fs.writeAtomic(path, f.bytes, 1)
  const identity = await f.fs.fileIdentity?.(path)
  expect(identity).toBeTruthy()
  const base = {
    fileId: f.change.file_id,
    versionId: 'old',
    path,
    wirePath: path,
    sha: f.sha,
    size: 1,
    mtime: 1,
  }
  await f.state.put(base)
  await f.state.setCursor(2)
  await seedCurrentHeadHandoff(f.state, { [base.fileId]: path })
  const record = (await reconciliationById(f.state, base.fileId))!
  await writeReconciliation(f.state, base.fileId, {
    ...record,
    baseline: base,
    baselineIdentity: identity!,
    incoming: { versionId: f.change.version_id, sha: f.sha, size: 1 },
  })
  await f.fs.writeAtomic(path, f.bytes, 1)
  expect(await f.fs.fileIdentity?.(path)).not.toBe(identity)
  Object.assign(f.client, {
    changes: async () => ({ items: [], next_since: 2, head_seq: 2 }),
    state: async () => ({ head_seq: 2 }),
    manifest: async () => ({ items: [f.change], next: null, head_seq: 2 }),
    getBlob: async () => f.bytes,
  })
  await pull(f.client, f.fs, f.state, {
    expected: new ExpectedWrites(),
    dirty: new Set(),
    filter: { excluded: () => false },
  })
  expect(await f.fs.read(path)).toEqual(f.bytes)
  expect(await f.fs.read(`file (Conflicted copy local ${f.sha.slice(0, 16)}).bin`)).toEqual(f.bytes)
})

it.each(['head', 'generation', 'revision'] as const)(
  'keeps streamed recovery pending when the %s changes before publication',
  async (change) => {
    const f = await fixture()
    const fs = new MemoryStreamingFS(new SimScheduler(1))
    await f.state.setCursor(5)
    await seedCurrentHeadHandoff(f.state, { [f.change.file_id]: f.change.path })
    let head = 5
    let inTurn = false
    let downloaded = false
    Object.assign(f.client, {
      changes: async () => ({ items: [], next_since: 5, head_seq: 5 }),
      state: async () => {
        expect(inTurn).toBe(false)
        return { head_seq: head }
      },
      manifest: async () => ({ items: [f.change], next: null, head_seq: 5 }),
      openVersion: async () => ({
        size: f.bytes.length,
        read: async () => {
          expect(inTurn).toBe(false)
          downloaded = true
          if (change === 'head') head = 6
          return f.bytes
        },
        assertUnchanged: async () => {},
        close: async () => {},
      }),
    })
    const withTurn = peerEffectQueue()
    const report = await pull(f.client, fs, f.state, {
      expected: new ExpectedWrites(),
      dirty: new Set(),
      prefetchBytes: 0,
      filter: { excluded: () => false },
      peerPublications: {
        lookup: async () => ({ status: 'none' as const }),
        withEffectTurn: (work, signal) =>
          withTurn(async () => {
            inTurn = true
            try {
              if (downloaded && change === 'generation')
                await f.state.setMeta(GENERATION_KEY, 'new-generation')
              if (downloaded && change === 'revision') {
                const record = (await reconciliationById(f.state, f.change.file_id))!
                await writeReconciliation(f.state, record.fileId, {
                  ...record,
                  revision: 'new-revision',
                })
                await saveCurrentHeadOwners(f.state, new Map([[record.fileId, 'new-revision']]))
              }
              return await work()
            } finally {
              inTurn = false
            }
          }, signal),
      },
    })
    expect(report.currentHeadUnavailable).toBe(true)
    expect(await fs.stat(f.change.path)).toBeNull()
    expect(await lookupReconciliation([f.state], { fileId: f.change.file_id })).toMatchObject({
      status: 'unresolved',
    })
  }
)

async function seedDisplacedAliases(
  paths = ['one.bin', 'three.bin'],
  intermediate = 'three.bin',
  destination = 'file.bin',
  storage?: { state?: DurableStateStore; fs: FileSystem },
  foreignPath = 'one.bin'
) {
  const f = { ...(await fixture()), ...storage }
  f.change.path = destination
  const old = new Uint8Array([1])
  const foreign = {
    path: foreignPath,
    wirePath: foreignPath,
    fileId: 'other',
    versionId: 'other-head',
    size: 1,
    sha: await sha256(old),
    mtime: 1,
  }
  await f.state.put(foreign)
  await f.fs.writeAtomic(foreign.path, old, 1)
  await f.fs.writeAtomic(intermediate, f.bytes, 2)
  const id = f.change.file_id
  await seedCurrentHeadHandoff(f.state, { [id]: paths[0]! }, true)
  const record = (await reconciliationById(f.state, id))!
  await writeReconciliation(f.state, id, {
    ...record,
    paths,
    baseline: { ...foreign, fileId: id, versionId: 'old' },
    incoming: { versionId: 'interrupted', sha: f.sha, size: 1 },
  })
  await f.state.setCursor(2)
  Object.assign(f.client, {
    getBlob: async () => f.bytes,
    changes: async () => ({ items: [], next_since: 2, head_seq: 2 }),
    state: async () => ({ head_seq: 2 }),
    manifest: async () => ({ items: [f.change], next: null, head_seq: 2 }),
  })
  const options = {
    expected: new ExpectedWrites(),
    dirty: new Set<string>(),
    filter: { excluded: () => false },
  }
  return { ...f, id, old, foreign, options }
}

it.each([
  ['three.bin', 'one.bin'],
  ['one.bin', 'three.bin'],
])('recovers the Seed 7 checkpoint with alias order %s, %s', async (first, second) => {
  const f = await seedDisplacedAliases([first, second])
  const intermediate = await f.fs.fileIdentity?.('three.bin')
  await pull(f.client, f.fs, f.state, f.options)
  expect(await f.state.byFileId(f.id)).toMatchObject({ versionId: f.change.version_id })
  expect(await f.fs.read(f.change.path)).toEqual(f.bytes)
  expect(await f.fs.read('three.bin')).toEqual(f.bytes)
  expect(await f.fs.fileIdentity?.('three.bin')).toBe(intermediate)
  expect(await f.fs.read('one.bin')).toEqual(f.old)
  expect(await f.state.byFileId(f.foreign.fileId)).toEqual(f.foreign)
  expect(await reconciliationById(f.state, f.id)).toBeNull()
  const names: string[] = []
  for await (const info of f.fs.list()) names.push(info.path)
  expect(names.sort()).toEqual(['file.bin', 'one.bin', 'three.bin'])
})

it.each([false, true])('holds a foreign destination row (present=%s)', async (present) => {
  const f = await seedDisplacedAliases()
  const path = f.change.path
  await f.state.put({
    ...f.foreign,
    fileId: 'destination-owner',
    path,
    wirePath: path,
    sha: f.sha,
  })
  if (present) await f.fs.writeAtomic(path, f.bytes, 2)
  const before = await f.fs.stat(path)
  await pull(f.client, f.fs, f.state, f.options)
  expect(await f.state.byFileId(f.id)).toBeNull()
  expect(await f.state.byFileId('destination-owner')).toMatchObject({ path })
  expect(await f.fs.stat(path)).toEqual(before)
  expect(await f.fs.read('three.bin')).toEqual(f.bytes)
})

it('adopts an exact selected NFC file beside a protected physical spelling', async () => {
  const decomposed = 'e\u0301.bin'
  const composed = 'é.bin'
  const f = await seedDisplacedAliases(['one.bin', decomposed], decomposed, composed)
  await f.fs.writeAtomic(composed, f.bytes, 2)
  const original = await f.fs.fileIdentity?.(decomposed)
  const selected = await f.fs.fileIdentity?.(composed)
  expect(original).not.toEqual(selected)
  await pull(f.client, f.fs, f.state, f.options)
  expect(await f.state.byFileId(f.id)).toMatchObject({ path: composed })
  expect(await f.fs.fileIdentity?.(decomposed)).toBe(original)
  expect(await f.fs.fileIdentity?.(composed)).toBe(selected)
  expect(await reconciliationById(f.state, f.id)).toBeNull()
})

it.each([
  { names: ['one.bin', 'ONE.bin', 'file.bin'], fold: false, edited: true },
  { names: ['one.bin', 'Image.bin', 'image.bin'], fold: false, equal: true },
  { names: ['owner/old.bin', 'intermediate/three.bin', 'file.bin'], fold: true, respell: true },
  {
    names: ['owner/old.bin', 'intermediate/three.bin', 'file.bin'],
    fold: true,
    installed: true,
    respell: true,
  },
  { names: ['one.bin', 'three.bin', 'file.bin'], fold: false, allForeign: true },
  { names: ['one.bin', 'three.bin', 'file.bin'], fold: false, replaced: true },
])('settles protected name variants %#', async (order) => {
  const [former, intermediate, destination] = order.names as [string, string, string]
  const fs = new MemoryFileSystem({ caseInsensitive: order.fold })
  const f = await seedDisplacedAliases(
    [former, intermediate],
    intermediate,
    destination,
    { fs },
    former
  )
  let actualFormer = former
  let actualIntermediate = intermediate
  if (order.edited) await fs.writeAtomic(former, new Uint8Array([5]), 3)
  if (order.respell) {
    actualFormer = 'owner/OLD.bin'
    actualIntermediate = 'intermediate/THREE.bin'
    await fs.move(former, actualFormer)
    await fs.move(intermediate, actualIntermediate)
    f.fs.listChildren = async (parent) => {
      if (parent) throw new Error('alias parent cannot be listed')
      return [...fs.snapshot().keys()]
        .filter((name) => !name.includes('/'))
        .map((path) => ({ kind: 'file' as const, path }))
    }
    f.fs.list = async function* () {
      throw new Error('global listing unavailable')
    }
    const stat = fs.stat.bind(fs)
    f.fs.stat = async (path) => {
      const info = await stat(path)
      return info && { ...info, path }
    }
  }
  if (order.replaced) {
    await fs.remove(intermediate)
    await fs.writeAtomic(intermediate, f.bytes, 3)
  }
  if (order.allForeign)
    await f.state.put({
      ...f.foreign,
      fileId: 'independent',
      path: intermediate,
      wirePath: intermediate,
      sha: f.sha,
    })
  if (order.equal || order.installed) await fs.writeAtomic(destination, f.bytes, 2)
  if (order.installed)
    await f.state.put({
      ...f.foreign,
      fileId: f.id,
      versionId: f.change.version_id,
      path: destination,
      wirePath: destination,
      sha: f.sha,
      mtime: 2,
    })
  const formerObject = await fs.fileIdentity(actualFormer)
  const intermediateObject = await fs.fileIdentity(actualIntermediate)
  const expected = fs.snapshot()
  expected.set(destination, f.bytes)
  await pull(f.client, fs, f.state, f.options)
  expect(fs.snapshot()).toEqual(expected)
  expect(await fs.fileIdentity(actualFormer)).toBe(formerObject)
  expect(await fs.fileIdentity(actualIntermediate)).toBe(intermediateObject)
  expect(await f.state.byFileId(f.id)).toMatchObject({ path: destination })
  expect(await f.state.byFileId(f.foreign.fileId)).toEqual(f.foreign)
  expect(await reconciliationById(f.state, f.id)).toBeNull()
})

it('holds exact NFC adoption while a third spelling is unexplained', async () => {
  const known = 'A\u030a\u0301.bin'
  const third = '\u00c5\u0301.bin'
  const destination = '\u01fa.bin'
  const f = await seedDisplacedAliases(['one.bin', known], known, destination)
  await f.fs.writeAtomic(destination, f.bytes, 2)
  await f.fs.writeAtomic(third, f.bytes, 2)
  await pull(f.client, f.fs, f.state, f.options)
  expect(await f.state.byFileId(f.id)).toBeNull()
  expect(await f.fs.read(known)).toEqual(f.bytes)
  expect(await f.fs.read(third)).toEqual(f.bytes)
  await f.fs.remove(third)
  await pull(f.client, f.fs, f.state, f.options)
  expect(await f.state.byFileId(f.id)).toMatchObject({ path: destination })
  expect(await reconciliationById(f.state, f.id)).toBeNull()
})

it('retains the passive retry after the former occupant departs', async () => {
  const f = await seedDisplacedAliases()
  const localSave = new Uint8Array([9])
  await f.fs.writeAtomic(f.change.path, localSave, 3)
  await pull(f.client, f.fs, f.state, f.options)
  expect(await reconciliationById(f.state, f.id)).toMatchObject({ schema: 2 })
  expect(await f.fs.read(f.change.path)).toEqual(localSave)

  await f.fs.move(f.foreign.path, 'departed.bin')
  await f.state.delete(f.foreign.path)
  await f.fs.remove(f.change.path)
  const original = await f.fs.fileIdentity?.('three.bin')
  const stat = f.fs.stat.bind(f.fs)
  f.fs.stat = async (path) => {
    if (path === f.foreign.path || path === 'three.bin') throw new Error('alias stat unavailable')
    return stat(path)
  }
  await pull(f.client, f.fs, f.state, f.options)
  expect(await f.fs.read(f.change.path)).toEqual(f.bytes)
  expect(await f.fs.fileIdentity?.('three.bin')).toBe(original)
  expect(await f.fs.read('departed.bin')).toEqual(f.old)
  expect(await reconciliationById(f.state, f.id)).toBeNull()
})

it.each(['generation', 'revision', 'capture'])(
  'holds an interrupted claim with conflicting %s',
  async (conflict) => {
    const f = await seedDisplacedAliases()
    const record = (await reconciliationById(f.state, f.id))!
    if (conflict === 'generation') await f.state.setMeta(GENERATION_KEY, 'different-generation')
    if (conflict === 'revision')
      await saveCurrentHeadOwners(f.state, new Map([[f.id, 'different-revision']]))
    if (conflict === 'capture')
      await writeReconciliation(f.state, f.id, {
        ...record,
        artifacts: [{ kind: 'capture', id: 'existing-capture' }],
      })
    await pull(f.client, f.fs, f.state, f.options)
    expect(await f.fs.stat(f.change.path)).toBeNull()
    expect(await f.fs.read(f.foreign.path)).toEqual(f.old)
    expect(await f.fs.read('three.bin')).toEqual(f.bytes)
    expect(await reconciliationById(f.state, f.id)).toMatchObject({ schema: 1 })
  }
)

it('honors a stopped peer claim at the destination and leaves its intermediate alone', async () => {
  const f = await seedDisplacedAliases()
  const stopped = new MemoryStateStore()
  const intermediate = {
    ...f.foreign,
    fileId: 'stopped-file',
    path: 'three.bin',
    wirePath: 'three.bin',
    sha: f.sha,
  }
  await stopped.put(intermediate)
  const claim = {
    schema: 1 as const,
    connection: 'stopped',
    revision: 'stopped-revision',
    generation: null,
    fileId: 'stopped-claim',
    paths: [f.change.path],
    baseline: null,
    incoming: null,
    artifacts: [],
  }
  await writeReconciliation(stopped, claim.fileId, claim)
  const options = {
    ...f.options,
    peerPublications: {
      lookup: async () => ({ status: 'none' as const }),
      lookupReconciliation: (key: Parameters<typeof lookupReconciliation>[1]) =>
        lookupReconciliation([stopped], key),
      withEffectTurn: peerEffectQueue(),
      reconciliationOwner: 'local',
    },
  }
  await pull(f.client, f.fs, f.state, options)
  expect(await f.state.byFileId(f.id)).toBeNull()
  expect(await f.fs.stat(f.change.path)).toBeNull()
  expect(await reconciliationById(f.state, f.id)).toMatchObject({ schema: 2 })
  await writeReconciliation(stopped, claim.fileId, null)
  const original = await f.fs.fileIdentity?.('three.bin')
  await pull(f.client, f.fs, f.state, options)
  expect(await f.state.byFileId(f.id)).toMatchObject({ path: f.change.path })
  expect(await stopped.byFileId(intermediate.fileId)).toEqual(intermediate)
  expect(await f.fs.fileIdentity?.('three.bin')).toBe(original)
  expect(await reconciliationById(f.state, f.id)).toBeNull()
})

it('holds a passive create when the destination becomes deferred during preparation', async () => {
  const f = await seedDisplacedAliases()
  let deferred = false
  const transaction = f.state.transaction.bind(f.state)
  f.state.transaction = async (work) => {
    const result = await transaction(work)
    if (await f.state.getMeta(`pull-write:${f.id}`)) deferred = true
    return result
  }
  await pull(f.client, f.fs, f.state, {
    ...f.options,
    defer: (path) => deferred && path === f.change.path,
  })
  expect(deferred).toBe(true)
  expect(await f.fs.stat(f.change.path)).toBeNull()
  expect(await f.fs.read('three.bin')).toEqual(f.bytes)
  expect(await f.state.byFileId(f.foreign.fileId)).toEqual(f.foreign)
  expect(await reconciliationById(f.state, f.id)).toMatchObject({ schema: 2 })
  f.state.transaction = transaction
  await recoverPendingPullWrites(f.fs, f.state, [f.id], f.client, f.options)
  await pull(f.client, f.fs, f.state, f.options)
  expect(await f.fs.read(f.change.path)).toEqual(f.bytes)
  expect(await reconciliationById(f.state, f.id)).toBeNull()
})

it('keeps the staged decision and aliases when the deferred destination has a local save', async () => {
  const f = await seedDisplacedAliases()
  const staged = new StagedChanges(f.state, f.fs)
  const save = new Uint8Array([9])
  await f.fs.writeAtomic(f.change.path, save, 3)
  await pull(f.client, f.fs, f.state, {
    ...f.options,
    defer: (path) => path === f.change.path,
    onDefer: (changes) => staged.stage(changes),
  })
  expect(await staged.list()).toMatchObject([{ change: { file_id: f.id } }])
  expect(await f.fs.read(f.change.path)).toEqual(save)
  const open = () =>
    new SyncEngine({
      fs: f.fs,
      state: f.state,
      client: f.client,
      selective: selectiveDefaults(),
    })
  expect((await open().applyDeferred()).skipped).toEqual([f.change.path])
  expect(await f.fs.read(f.change.path)).toEqual(save)
  await f.fs.remove(f.change.path)
  expect((await open().applyDeferred()).applied).toEqual([f.change.path])
  await pull(f.client, f.fs, f.state, f.options)
  expect(await f.fs.read(f.change.path)).toEqual(f.bytes)
  expect(await f.fs.read('three.bin')).toEqual(f.bytes)
  expect(await f.state.byFileId(f.foreign.fileId)).toEqual(f.foreign)
  expect(await reconciliationById(f.state, f.id)).toBeNull()
})

it.each([
  { peer: false, streamed: false },
  { peer: false, streamed: true },
  { peer: true, streamed: false },
  { peer: true, streamed: true },
])(
  'keeps a save after passive create preparation and startup ($peer, $streamed)',
  async ({ peer, streamed }) => {
    const disk = streamed ? new MemoryStreamingFS(new SimScheduler(1)) : new MemoryFileSystem()
    const f = await seedDisplacedAliases(undefined, undefined, undefined, { fs: disk })
    const options = {
      ...f.options,
      prefetchBytes: streamed ? 0 : undefined,
      peerPublications: peer
        ? {
            lookup: async () => ({ status: 'none' as const }),
            withEffectTurn: peerEffectQueue(),
            reconciliationOwner: 'local',
          }
        : undefined,
    }
    const conditional = f.fs.conditionalFile!.bind(f.fs)
    const begin = f.fs.beginAtomicWrite?.bind(f.fs)
    const save = new Uint8Array([9])
    const interrupt = async (path: string): Promise<never> => {
      expect(await f.state.getMeta(`pull-write:${f.id}`)).not.toBeNull()
      await f.fs.writeAtomic(path, save, 3)
      throw new Error('cut after create preparation')
    }
    if (streamed && begin) {
      f.fs.beginAtomicWrite = async (...args) => {
        const stage = await begin(...args)
        if (args[0] === f.change.path) stage.commit = () => interrupt(args[0])
        return stage
      }
    } else {
      f.fs.conditionalFile = async (operation) => {
        if (operation.path === f.change.path && operation.effect.kind === 'write')
          return interrupt(operation.path)
        return conditional(operation)
      }
    }
    await expect(pull(f.client, f.fs, f.state, options)).rejects.toThrow(
      'cut after create preparation'
    )
    f.fs.conditionalFile = conditional
    f.fs.beginAtomicWrite = begin
    Object.assign(f.client, {
      state: async () => ({ head_seq: 2, settings: { max_file_bytes: 10000, quota_bytes: null } }),
      commitRaw: async () => {
        throw new Error('a protected file reached push')
      },
    })
    await new SyncEngine({
      fs: f.fs,
      state: f.state,
      client: f.client,
      selective: selectiveDefaults(),
      peerPublications: options.peerPublications,
      prefetchBytes: options.prefetchBytes,
    }).sync()
    expect(await reconciliationById(f.state, f.id)).toMatchObject({
      schema: 2,
      paths: ['one.bin', 'three.bin', f.change.path],
      baseline: null,
      incoming: null,
    })
    expect(await f.fs.read(f.change.path)).toEqual(save)
    expect(await f.state.byFileId(f.id)).toBeNull()
    await f.fs.remove(f.change.path)
    await pull(f.client, f.fs, f.state, options)
    expect(await f.fs.read(f.change.path)).toEqual(f.bytes)
    expect(await f.fs.read('three.bin')).toEqual(f.bytes)
    expect(await reconciliationById(f.state, f.id)).toBeNull()
  }
)

const passiveReplayEdits = [
  'owner edit',
  'owner departure',
  'intermediate edit',
  'intermediate respell',
  'equal replacement',
  'destination deferred',
  'new head name',
  'head deleted',
] as const

const passiveReplayCases = [
  { peer: false, streamed: false },
  { peer: false, streamed: true },
  { peer: true, streamed: false },
  { peer: true, streamed: true },
].flatMap((topology) =>
  (['initial cuts', 'replay cuts', ...passiveReplayEdits] as const).map((phase) => ({
    ...topology,
    phase,
  }))
)

it.each(passiveReplayCases)('replays passive cuts ($peer, $streamed, $phase)', async (variant) => {
  const { peer, streamed, phase } = variant
  const publish = streamed ? 'fs.stage.commit#1' : 'fs.conditionalFile#1'
  const replay = async (
    firstCut = publish,
    secondCut?: string,
    edit?: (typeof passiveReplayEdits)[number]
  ) => {
    const scheduler = new SimScheduler(1)
    let state = new DurableStateStore(scheduler)
    let writer = new DurableStateStore(scheduler)
    let fs = new MemoryStreamingFS(scheduler)
    const f = await seedDisplacedAliases(undefined, undefined, undefined, { state, fs })
    await writer.put(f.foreign)
    let ownerPath = f.foreign.path
    let ownerBytes = f.old
    let intermediate = 'three.bin'
    let intermediateBytes = f.bytes
    let intermediateObject = await fs.fileIdentity(intermediate)
    let defer = false
    let deferredPresent = false
    let retainsDeletedHead = false
    let head: ChangeItem | null = f.change
    const changeLocalFiles = async () => {
      switch (edit) {
        case 'owner edit':
          ownerBytes = new Uint8Array([5])
          await fs.writeAtomic(ownerPath, ownerBytes, 3)
          break
        case 'owner departure':
          ownerPath = 'departed.bin'
          await fs.move(f.foreign.path, ownerPath)
          await state.delete(f.foreign.path)
          break
        case 'intermediate edit':
          intermediateBytes = new Uint8Array([6])
          await fs.writeAtomic(intermediate, intermediateBytes, 3)
          intermediateObject = await fs.fileIdentity(intermediate)
          break
        case 'intermediate respell':
          intermediate = 'THREE.bin'
          await fs.move('three.bin', intermediate)
          break
        case 'equal replacement':
          await fs.remove(intermediate)
          await fs.writeAtomic(intermediate, intermediateBytes, 3)
          intermediateObject = await fs.fileIdentity(intermediate)
          break
        case 'destination deferred':
          deferredPresent = (await fs.stat(f.change.path)) !== null
          defer = true
          break
        case 'new head name':
        case 'head deleted': {
          retainsDeletedHead = edit === 'head deleted' && (await fs.stat(f.change.path)) !== null
          const next: ChangeItem = {
            ...f.change,
            seq: 3,
            version_id: 'next',
            ...(edit === 'new head name'
              ? { op: 'move', path: 'next.bin', prev_path: f.change.path }
              : { op: 'delete', sha: null, size: null, mtime: null }),
          }
          head = edit === 'head deleted' ? null : next
          Object.assign(f.client, {
            state: async () => ({ head_seq: 3 }),
            manifest: async () => ({ items: head ? [head] : [], next: null, head_seq: 3 }),
            changes: async (cursor: number) => ({
              items: cursor < 3 ? [next] : [],
              head_seq: 3,
              next_since: 3,
            }),
          })
        }
      }
    }
    const options = {
      ...f.options,
      defer: (path: string) => defer && path === f.change.path,
      prefetchBytes: streamed ? 0 : undefined,
      peerPublications: peer
        ? {
            lookup: async () => ({ status: 'none' as const }),
            withEffectTurn: peerEffectQueue(),
            reconciliationOwner: 'local',
          }
        : undefined,
    }
    const traceDurableEffects = () => {
      const epoch = scheduler.epoch
      const transaction = state.transaction.bind(state)
      state.transaction = async (work) => {
        const result = await transaction(work)
        await scheduler.point('saved.transaction', epoch)
        return result
      }
      const conditional = fs.conditionalFile.bind(fs)
      fs.conditionalFile = async (operation) => {
        const result = await conditional(operation)
        if (result) await scheduler.point('saved.conditionalFile', epoch)
        return result
      }
      const traceStage = (stage: AtomicStage) => {
        const commit = stage.commit.bind(stage)
        const discard = stage.discard.bind(stage)
        stage.commit = async (signal) => {
          await commit(signal)
          await scheduler.point('saved.stage.commit', epoch)
        }
        stage.discard = async () => {
          await discard()
          await scheduler.point('saved.stage.discard', epoch)
        }
        return stage
      }
      const begin = fs.beginAtomicWrite.bind(fs)
      const reopen = fs.reopenStage.bind(fs)
      fs.beginAtomicWrite = async (...args) => traceStage(await begin(...args))
      fs.reopenStage = async (...args) => traceStage(await reopen(...args))
    }
    traceDurableEffects()
    scheduler.cut = firstCut
    const start = scheduler.points.length
    const run = async (work: () => Promise<unknown>) => {
      const epoch = scheduler.epoch
      try {
        await work()
      } catch (error) {
        if (scheduler.epoch === epoch) throw error
      }
    }
    await run(() => pull(f.client, fs, state, options))
    expect(scheduler.points).toContain(firstCut)
    const first = scheduler.points.length
    const restart = () => {
      scheduler.crash()
      fs = fs.reopen()
      state = state.reopen()
      writer = writer.reopen()
      traceDurableEffects()
    }
    const sync = async () => {
      await recoverPendingPullWrites(fs, state, [f.id], f.client, options)
      await recoverOrphanStages(fs, state, undefined, undefined, peer)
      await pull(f.client, fs, state, options)
    }
    restart()
    scheduler.cut = secondCut
    if (!secondCut) await changeLocalFiles()
    await run(sync)
    const checkpoints = scheduler.points.slice(first)
    if (secondCut) {
      expect(checkpoints).toContain(secondCut)
      scheduler.cut = undefined
      restart()
      await changeLocalFiles()
      await sync()
    }
    if (defer && !deferredPresent) {
      expect(await fs.stat(f.change.path)).toBeNull()
      expect(await reconciliationById(state, f.id)).toMatchObject({ schema: 2 })
      defer = false
      await sync()
    }
    if (head) expect(await state.byFileId(f.id)).toMatchObject({ versionId: head.version_id })
    else expect(await state.byFileId(f.id)).toBeNull()
    expect(await state.byFileId(f.foreign.fileId)).toEqual(
      edit === 'owner departure' ? null : f.foreign
    )
    expect(await fs.fileIdentity(intermediate)).toBe(intermediateObject)
    const expected = new Map([
      [ownerPath, ownerBytes],
      [intermediate, intermediateBytes],
    ])
    if (head) expected.set(head.path, f.bytes)
    const disk = fs.snapshot()
    if (retainsDeletedHead) {
      const retained = await retentionSnapshot(fs)
      expect(retained.map(({ path }) => path)).toEqual([f.change.path])
      expect(disk.get(retained[0]!.victim)).toEqual(f.bytes)
      disk.delete(retained[0]!.victim)
      expect(disk.delete('.abele-sync/retained-removals/summary.json')).toBe(true)
    }
    expect(disk, `${firstCut} / ${secondCut ?? 'no second cut'} / ${edit ?? 'no edit'}`).toEqual(
      expected
    )
    expect(await state.getMeta(`pull-write:${f.id}`)).toBeNull()
    expect(await state.metadataKeys('pull-cleanup:')).toEqual([])
    const boundary = `${firstCut} / ${secondCut ?? 'no second cut'}`
    expect(await state.metadataKeys('reconciliation:v1:'), boundary).toEqual([])
    expect(await state.getJournal()).toBeNull()
    expect(fs.stages.size, boundary).toBe(0)
    if (secondCut) {
      const current = head as ChangeItem | null
      const foreign = {
        ...f.change,
        file_id: f.foreign.fileId,
        version_id: edit === 'owner departure' ? 'departed-owner' : f.foreign.versionId,
        path: ownerPath,
        sha: f.foreign.sha,
        mtime: f.foreign.mtime,
      }
      const history: ChangeItem[] = []
      const outbound: CommitOp[] = []
      const commitRaw: EngineClient['commitRaw'] = async (ops) => {
        outbound.push(...ops)
        const results = ops.map((op) => {
          if (op.op !== 'create' && op.op !== 'modify')
            throw new Error(`unexpected outbound ${op.op}`)
          const row = {
            ...foreign,
            ...op,
            seq: 4 + history.length,
            version_id: `writer-${history.length}`,
            file_id: op.op === 'create' ? 'visible-duplicate' : op.file_id,
            path: op.op === 'create' ? op.path : ownerPath,
          }
          history.push(row)
          return { ...row, status: 'applied' as const }
        })
        return { body: { head_seq: history.at(-1)?.seq ?? 3, results }, replayed: false }
      }
      Object.assign(f.client, {
        commitRaw,
        hasBlob: async () => true,
        state: async () => ({
          head_seq: history.at(-1)?.seq ?? 3,
          settings: { max_file_bytes: 10000, quota_bytes: null },
        }),
        manifest: async () => ({
          items: current ? [foreign, current] : [foreign],
          next: null,
          head_seq: 3,
        }),
        changes: async (cursor: number) => ({
          items: history.filter(({ seq }) => seq > cursor),
          next_since: history.at(-1)?.seq ?? 3,
          head_seq: history.at(-1)?.seq ?? 3,
        }),
      })
      const engine = new SyncEngine({
        fs,
        state: writer,
        client: f.client,
        selective: selectiveDefaults(),
        peerPublications: {
          withEffectTurn: options.peerPublications?.withEffectTurn ?? peerEffectQueue(),
          lookup: async () => ({ status: 'none' }),
          lookupReconciliation: (key) => lookupReconciliation([state], key),
          reconciliationOwner: 'writer',
        },
      })
      await engine.sync()
      await engine.sync()
      const expectedOps = [
        ...(edit === 'owner edit'
          ? [expect.objectContaining({ op: 'modify', file_id: f.foreign.fileId })]
          : []),
        expect.objectContaining({
          op: 'create',
          path: intermediate,
          sha: await sha256(intermediateBytes),
        }),
      ]
      expect(outbound, boundary).toEqual(expectedOps)
      expect(history).toHaveLength(expectedOps.length)
      expect(history.some(({ op }) => op === 'delete')).toBe(false)
      expect(await writer.getJournal()).toBeNull()
      expect(await writer.metadataKeys('reconciliation:v1:')).toEqual([])
    }
    return { beforeRestart: scheduler.points.slice(start, first), afterRestart: checkpoints }
  }
  const { beforeRestart, afterRestart } = await replay()
  const isEffect = (point: string) =>
    /^(state\.(setMeta|setCursor|put|delete|commit)|fs\.(conditionalFile|stage\..+)|saved\..+)#/.test(
      point
    )
  if (phase === 'initial cuts') {
    for (const point of beforeRestart.filter(isEffect)) await replay(point)
  } else if (phase === 'replay cuts') {
    for (const point of afterRestart.filter(isEffect)) await replay(publish, point)
  } else {
    await replay(publish, undefined, phase)
    for (const point of afterRestart.filter((point) => point.startsWith('saved.')))
      await replay(publish, point, phase)
  }
})

it.each([false, true])(
  'releases the edited foreign row for ordinary push (restored=%s)',
  async (restored) => {
    const f = await seedDisplacedAliases()
    const edited = new Uint8Array([7])
    const intermediate = restored ? Uint8Array.of(8) : f.bytes
    await f.fs.writeAtomic('three.bin', intermediate, 2)
    const object = await f.fs.fileIdentity?.('three.bin')
    if (!restored) await f.fs.writeAtomic('one.bin', edited, 3)
    expect((await scan(f.fs, f.state, f.options.filter)).ops).toEqual([])
    expect(await f.state.byFileId(f.foreign.fileId)).toEqual(f.foreign)

    const foreignHead: ChangeItem = {
      ...f.change,
      file_id: f.foreign.fileId,
      version_id: f.foreign.versionId,
      path: f.foreign.path,
      sha: f.foreign.sha,
      mtime: f.foreign.mtime,
    }
    const history: ChangeItem[] = [restored ? foreignHead : f.change]
    const outbound: CommitOp[] = []
    const commitRaw: EngineClient['commitRaw'] = async (ops) => {
      outbound.push(...ops)
      const results = ops.map((op) => {
        if (op.op !== 'create' && op.op !== 'modify') throw new Error(`unexpected ${op.op}`)
        const seq = history.at(-1)!.seq + 1
        const row = {
          ...f.change,
          ...op,
          file_id: op.op === 'modify' ? op.file_id : 'duplicate',
          path: op.op === 'modify' ? f.foreign.path : op.path,
          version_id: `accepted-${seq}`,
          seq,
        }
        history.push(row)
        return { ...row, status: 'applied' as const }
      })
      return { body: { head_seq: history.at(-1)!.seq, results }, replayed: false }
    }
    Object.assign(f.client, {
      commitRaw,
      hasBlob: async () => false,
      putBlob: async () => {},
      state: async () => ({
        head_seq: history.at(-1)!.seq,
        settings: { max_file_bytes: 10000, quota_bytes: null },
      }),
      changes: async (cursor: number) => ({
        items: history.filter(({ seq }) => seq > cursor),
        head_seq: history.at(-1)!.seq,
        next_since: history.at(-1)!.seq,
      }),
    })
    const engine = new SyncEngine({
      fs: f.fs,
      state: f.state,
      client: f.client,
      selective: selectiveDefaults(),
    })
    if (restored) {
      const record = (await reconciliationById(f.state, f.id))!
      await f.state.setMeta(GENERATION_KEY, 'previous-generation')
      await writeReconciliation(f.state, f.id, { ...record, generation: 'previous-generation' })
      await reconcileGeneration(f.state, 'restored-generation')
      Object.assign(f.client, {
        manifest: async () => ({ items: [foreignHead], next: null, head_seq: 2 }),
      })
      await pull(f.client, f.fs, f.state, f.options)
      expect(await reconciliationById(f.state, f.id)).toBeNull()
      expect(await f.state.byFileId(f.foreign.fileId)).toEqual(f.foreign)
      expect(await f.fs.fileIdentity?.('three.bin')).toBe(object)
      await f.fs.writeAtomic('one.bin', edited, 3)
    }
    for (let cycle = 0; cycle < 3; cycle++) await engine.sync()
    expect(outbound).toEqual([
      expect.objectContaining({
        op: 'modify',
        file_id: f.foreign.fileId,
        sha: await sha256(edited),
      }),
      expect.objectContaining({ op: 'create', path: 'three.bin', sha: await sha256(intermediate) }),
    ])
    expect(history.slice(1).map(({ op, path }) => [op, path])).toEqual([
      ['modify', 'one.bin'],
      ['create', 'three.bin'],
    ])
    if (restored) expect(await f.fs.stat(f.change.path)).toBeNull()
    else expect(await f.fs.read(f.change.path)).toEqual(f.bytes)
    expect(await f.fs.read('one.bin')).toEqual(edited)
    expect(await f.fs.read('three.bin')).toEqual(intermediate)
    expect(await f.state.getJournal()).toBeNull()
  }
)

it('replays a second writer’s push cuts after the passive claim releases', async () => {
  const replay = async (cut?: string) => {
    const scheduler = new SimScheduler(1)
    let state = new DurableStateStore(scheduler)
    let writer = new DurableStateStore(scheduler)
    let fs = new MemoryStreamingFS(scheduler)
    const f = await seedDisplacedAliases(undefined, undefined, undefined, { state, fs })
    await writer.put(f.foreign)
    const edited = new Uint8Array([5])
    await fs.writeAtomic(f.foreign.path, edited, 3)
    await fs.writeAtomic(f.change.path, new Uint8Array([9]), 4)
    await pull(f.client, fs, state, f.options)
    expect(await reconciliationById(state, f.id)).toMatchObject({ schema: 2 })
    const receipts = new Map<string, Awaited<ReturnType<EngineClient['commitRaw']>>>()
    const commitRaw: EngineClient['commitRaw'] = async (ops, key) => {
      expect(ops).toEqual([
        expect.objectContaining({
          op: 'modify',
          file_id: f.foreign.fileId,
          sha: await sha256(edited),
        }),
      ])
      const previous = receipts.get(key)
      if (previous) return { ...previous, replayed: true }
      const op = ops[0]!
      if (op.op !== 'modify') throw new Error('expected modification')
      const result = {
        replayed: false,
        body: {
          head_seq: 3,
          results: [
            {
              ...op,
              status: 'applied' as const,
              seq: 3,
              path: f.foreign.path,
              version_id: 'accepted-edit',
            },
          ],
        },
      }
      receipts.set(key, result)
      await scheduler.point('remote.commit.accepted')
      return result
    }
    Object.assign(f.client, { commitRaw, hasBlob: async () => true })
    const writerOptions = {
      ...f.options,
      peerPublications: {
        lookup: async () => ({ status: 'none' as const }),
        lookupReconciliation: (key: Parameters<typeof lookupReconciliation>[1]) =>
          lookupReconciliation([state], key),
        withEffectTurn: peerEffectQueue(),
        reconciliationOwner: 'writer',
      },
    }
    const writerScan = () => scan(fs, writer, { excluded: (path) => path !== f.foreign.path })
    const queued = await writerScan()
    expect(queued.ops).toHaveLength(1)
    await push(f.client, fs, writer, queued, writerOptions)
    expect(receipts.size).toBe(0)
    expect(await writer.byFileId(f.foreign.fileId)).toEqual(f.foreign)
    await fs.remove(f.change.path)
    await pull(f.client, fs, state, f.options)
    expect(await reconciliationById(state, f.id)).toBeNull()
    const publish = async () => push(f.client, fs, writer, await writerScan(), writerOptions)
    const start = scheduler.points.length
    scheduler.cut = cut
    try {
      await publish()
    } catch (error) {
      if (scheduler.epoch === 0) throw error
    }
    const trace = scheduler.points.slice(start)
    if (cut) {
      expect(trace).toContain(cut)
      scheduler.cut = undefined
      state = state.reopen()
      writer = writer.reopen()
      fs = fs.reopen()
      await resumeJournal(f.client, fs, writer, writerOptions)
      await publish()
    }
    expect(receipts.size).toBe(1)
    expect(await writer.getJournal()).toBeNull()
    expect(await writer.byFileId(f.foreign.fileId)).toMatchObject({ versionId: 'accepted-edit' })
    expect(fs.snapshot()).toEqual(
      new Map([
        [f.foreign.path, edited],
        ['three.bin', f.bytes],
        [f.change.path, f.bytes],
      ])
    )
    return trace
  }
  const trace = await replay()
  for (const point of trace) {
    if (/^(state\.(setMeta|setJournal|put|commit)|remote\.commit\.accepted)#/.test(point))
      await replay(point)
  }
})

it.each([
  { receiptOnly: false, deleted: false },
  { receiptOnly: false, deleted: true },
  { receiptOnly: true, deleted: false },
  { receiptOnly: true, deleted: true },
  { receiptOnly: true, deleted: false, unproven: true },
  { receiptOnly: true, deleted: true, unproven: true },
  { receiptOnly: true, deleted: false, newerPeer: true },
  { receiptOnly: true, deleted: false, unproven: true, newBytes: true },
])(
  'processes the newer feed after a passive install cut (%#)',
  async ({ receiptOnly, deleted, unproven, newerPeer, newBytes }) => {
    const f = await seedDisplacedAliases()
    const transaction = f.state.transaction.bind(f.state)
    const conditional = f.fs.conditionalFile!.bind(f.fs)
    if (receiptOnly) {
      f.fs.conditionalFile = async (op) => {
        const applied = await conditional(op)
        if (applied && op.path === f.change.path) throw new Error('cut after installation')
        return applied
      }
    } else {
      f.state.transaction = async (work) => {
        const result = await transaction(work)
        if (await f.state.byFileId(f.id)) throw new Error('cut after ledger commit')
        return result
      }
    }
    await expect(pull(f.client, f.fs, f.state, f.options)).rejects.toThrow(
      receiptOnly ? 'cut after installation' : 'cut after ledger commit'
    )
    expect(await reconciliationById(f.state, f.id)).toMatchObject({ schema: 2 })
    f.state.transaction = transaction
    f.fs.conditionalFile = conditional
    if (unproven) f.fs.installedFile = async () => false
    const nextBytes = newBytes ? new Uint8Array([8]) : f.bytes
    const next: ChangeItem = {
      ...f.change,
      op: deleted ? 'delete' : 'move',
      seq: 3,
      path: deleted ? f.change.path : 'next.bin',
      prev_path: deleted ? null : f.change.path,
      version_id: 'next',
      ...(deleted ? { sha: null, size: null, mtime: null } : { sha: await sha256(nextBytes) }),
    }
    Object.assign(f.client, {
      getBlob: async (hash: string) => (hash === next.sha ? nextBytes : f.bytes),
      changes: async (cursor: number) => ({
        items: cursor < 3 ? [next] : [],
        next_since: 3,
        head_seq: 3,
      }),
      manifest: async () => ({ items: deleted ? [] : [next], next: null, head_seq: 3 }),
      state: async () => ({ head_seq: 3 }),
    })
    if (newerPeer) {
      await f.fs.writeAtomic(next.path, f.bytes, 2)
      const observed = await f.fs.stat(next.path)
      const options = {
        ...f.options,
        peerPublications: {
          withEffectTurn: peerEffectQueue(),
          reconciliationOwner: 'local',
          lookup: async (key: { fileId: string } | { path: string }) =>
            ('fileId' in key ? key.fileId === f.id : key.path === next.path)
              ? {
                  status: 'published' as const,
                  entry: {
                    ...f.foreign,
                    fileId: f.id,
                    path: next.path,
                    wirePath: next.path,
                    versionId: next.version_id,
                    sha: f.sha,
                    mtime: 2,
                  },
                  observed,
                  seq: next.seq,
                  generation: null,
                  revision: 'peer-publication',
                }
              : { status: 'none' as const },
        },
      }
      await recoverPendingPullWrites(f.fs, f.state, [f.id], f.client, options)
      expect(await f.state.byFileId(f.id)).toBeNull()
      await pull(f.client, f.fs, f.state, options)
      expect(await f.state.byFileId(f.id)).toMatchObject({
        path: next.path,
        versionId: next.version_id,
      })
      expect(await f.fs.read(f.change.path)).toEqual(f.bytes)
    } else await recoverPendingPullWrites(f.fs, f.state, [f.id], f.client, f.options)
    await pull(f.client, f.fs, f.state, f.options)
    expect(await reconciliationById(f.state, f.id)).toBeNull()
    if (unproven || newerPeer) expect(await f.fs.read(f.change.path)).toEqual(f.bytes)
    else expect(await f.fs.stat(f.change.path)).toBeNull()
    if (deleted) expect(await f.state.byFileId(f.id)).toBeNull()
    else {
      expect(await f.state.byFileId(f.id)).toMatchObject({ path: next.path, versionId: 'next' })
      expect(await f.fs.read(next.path)).toEqual(nextBytes)
    }
    expect(await f.fs.read('three.bin')).toEqual(f.bytes)
    expect(await f.state.byFileId(f.foreign.fileId)).toEqual(f.foreign)
  }
)

it('preserves an edited move destination before retiring an absent head without a tombstone', async () => {
  const f = await fixture()
  const original = {
    fileId: f.change.file_id,
    versionId: 'old',
    path: 'old.bin',
    wirePath: 'old.bin',
    sha: await sha256(new Uint8Array([1])),
    size: 1,
    mtime: 1,
  }
  await f.state.put(original)
  await f.state.setCursor(2)
  await f.fs.writeAtomic(f.change.path, f.bytes, 2)
  await seedCurrentHeadHandoff(f.state, { [original.fileId]: f.change.path }, true)
  const record = (await reconciliationById(f.state, original.fileId))!
  await writeReconciliation(f.state, original.fileId, {
    ...record,
    paths: [f.change.path, original.path],
    baseline: original,
  })
  Object.assign(f.client, {
    changes: async () => ({ items: [], next_since: 2, head_seq: 2 }),
    state: async () => ({ head_seq: 2 }),
    manifest: async () => ({ items: [], next: null, head_seq: 2 }),
  })
  await pull(f.client, f.fs, f.state, {
    expected: new ExpectedWrites(),
    dirty: new Set(),
    filter: { excluded: () => false },
  })
  expect(await f.state.byFileId(original.fileId)).toBeNull()
  expect(await lookupReconciliation([f.state], { fileId: original.fileId })).toEqual({
    status: 'none',
  })
  expect(await f.fs.read(`file (Conflicted copy local ${f.sha.slice(0, 16)}).bin`)).toEqual(f.bytes)
})

it('rechecks prepared removal authority inside the effect turn before capture', async () => {
  const f = await fixture()
  const base = {
    fileId: f.change.file_id,
    versionId: 'old',
    path: f.change.path,
    wirePath: f.change.path,
    sha: f.sha,
    size: f.bytes.length,
    mtime: 1,
  }
  await f.fs.writeAtomic(base.path, f.bytes, base.mtime)
  await f.state.put(base)
  let inTurn = false
  let checks = 0
  const withTurn = peerEffectQueue()
  const placer = new PullPlacer(
    f.client,
    f.fs,
    f.state,
    {
      expected: new ExpectedWrites(),
      dirty: new Set(),
      filter: { excluded: () => false },
      validatePreparedAuthority: async (id) => {
        expect(id).toBe(base.fileId)
        expect(inTurn).toBe(true)
        checks++
        return false
      },
      peerPublications: {
        lookup: async () => ({ status: 'none' as const }),
        withEffectTurn: (work, signal) =>
          withTurn(async () => {
            inTurn = true
            try {
              return await work()
            } finally {
              inTurn = false
            }
          }, signal),
      },
    },
    sha256
  )
  expect(await placer.drop(base, { ...f.change, op: 'delete', sha: null })).toBe(false)
  expect(checks).toBe(1)
  expect(await f.fs.read(base.path)).toEqual(f.bytes)
  expect(await f.state.byFileId(base.fileId)).toEqual(base)
  expect(await retentionSnapshot(f.fs)).toEqual([])
})

it.each([32, 256, 2048])(
  'adopts %i already-present bodies in one settlement transaction',
  async (count) => {
    const f = await fixture()
    const stat = f.fs.stat.bind(f.fs)
    f.fs.stat = async (path) => {
      const info = await stat(path)
      return info && { ...info, ctime: Number(await f.fs.fileIdentity?.(path)) }
    }
    let transactions = 0
    let cut = true
    const publications: string[] = []
    const transaction = f.state.transaction.bind(f.state)
    f.state.transaction = async (work) => {
      transactions++
      return transaction(async (tx) => {
        const result = await work(tx)
        if (cut) throw new Error('page cut')
        return result
      })
    }
    const peers = {
      withEffectTurn: peerEffectQueue(),
      lookup: async () => ({ status: 'none' as const }),
      lookupPage: async (keys: readonly unknown[]) => keys.map(() => ({ status: 'none' as const })),
      lookupReconciliationPage: async (keys: readonly unknown[]) =>
        keys.map(() => ({ status: 'none' as const })),
      record: async (
        tx: import('../../src/state.js').StateStore,
        publication: import('../../src/peerPublications.js').PeerPublicationRecord
      ) => {
        if (publication.status !== 'published') throw new Error('expected placement')
        const id = publication.entry.fileId
        await tx.setMeta?.(`test-publication:${id}`, publication.entry.versionId)
        tx.afterCommit?.(() => publications.push(id))
      },
    }
    const placer = new PullPlacer(
      f.client,
      f.fs,
      f.state,
      {
        expected: new ExpectedWrites(),
        dirty: new Set(),
        filter: { excluded: () => false },
        peerPublications: peers,
      },
      sha256
    )
    const changes = Array.from({ length: count }, (_, index): ChangeItem => ({
      ...f.change,
      op: 'create',
      file_id: String(index),
      path: `${index}.bin`,
      seq: index + 2,
    }))
    for (const change of changes) await f.fs.writeAtomic(change.path, f.bytes, 1)
    await expect(placer.adoptPage(changes)).rejects.toThrow('page cut')
    expect(await f.state.byFileId(changes[0]!.file_id)).toBeNull()
    expect(await f.state.getMeta('test-publication:0')).toBeNull()
    expect(publications).toHaveLength(0)
    cut = false
    expect(await placer.adoptPage(changes)).toBe(true)
    expect(transactions).toBe(2)
    expect(publications).toHaveLength(count)
    expect(await f.state.byFileId(changes.at(-1)!.file_id)).toMatchObject({ sha: f.sha })
    expect(await f.state.getMeta('test-publication:0')).toBe(f.change.version_id)
    expect(await f.state.getCursor()).toBe(0)
  }
)

it.each([
  'permission',
  'Unicode',
  'case',
  'rewind',
  'approval',
  'busy',
  'size',
  'lost',
  'pause',
] as const)('preflights equal-file pages safely across %s', async (scenario) => {
  const f = await fixture()
  const stat = f.fs.stat.bind(f.fs)
  const changes = ['café.bin', 'second.bin', 'third.bin'].map((path, index): ChangeItem => ({
    ...f.change,
    op: 'create',
    file_id: String(index),
    path,
    seq: index + 2,
  }))
  for (const change of changes) await f.fs.writeAtomic(change.path, f.bytes, 1)
  if (scenario === 'Unicode' || scenario === 'case')
    await f.fs.writeAtomic(
      scenario === 'Unicode' ? 'cafe\u0301.bin' : 'CAFÉ.bin',
      Uint8Array.of(9),
      1
    )
  const cancellation = new AbortController()
  let held = true
  if (scenario === 'approval')
    await f.state.setMeta('deferred-changes', JSON.stringify({ staged: [changes[0]] }))
  let listings = 0
  let reads = 0
  const list = f.fs.list.bind(f.fs)
  const read = f.fs.read.bind(f.fs)
  f.fs.list = () => {
    listings++
    if (scenario === 'lost') held = false
    if (scenario === 'pause') cancellation.abort()
    return list()
  }
  f.fs.read = (path) => {
    reads++
    return read(path)
  }
  f.fs.stat = async (path) => {
    if (scenario === 'permission' && path === changes[0]!.path)
      throw Object.assign(new Error('permission denied'), { code: 'EACCES' })
    const info = await stat(path)
    return info && { ...info, ctime: Number(await f.fs.fileIdentity?.(path)) }
  }
  const placer = new PullPlacer(
    f.client,
    f.fs,
    f.state,
    {
      expected: new ExpectedWrites(),
      dirty: new Set(scenario === 'busy' ? [changes[0]!.path] : []),
      filter: {
        excluded: (path, size) => scenario === 'size' && path === changes[0]!.path && size > 0,
      },
      signal: cancellation.signal,
    },
    sha256
  )
  if (scenario === 'lost' || scenario === 'pause') {
    await expect(
      placer.adoptPage(changes, {
        adopted: new Set(),
        unreadable: new Map(),
        assertClaim: () => {
          if (!held) throw new EngineError('lost', 'vault claim lost')
        },
      })
    ).rejects.toThrow()
    for (const change of changes) expect(await f.state.byFileId(change.file_id)).toBeNull()
    return
  }
  if (scenario === 'rewind') {
    expect(await placer.adoptPage(changes)).toBe(true)
    reads = 0
    listings = 0
    expect(await placer.adoptPage(changes)).toBe(false)
    expect({ reads, listings }).toEqual({ reads: 0, listings: 0 })
    // A cut after the page commit leaves the old cursor. Walk the manifest again.
    expect(await f.state.getCursor()).toBe(0)
    Object.assign(f.client, {
      changes: async () => ({ items: [], next_since: 4, head_seq: 4 }),
      state: async () => ({ head_seq: 4 }),
      manifest: async () => ({ items: changes, next: null, head_seq: 4 }),
    })
    await pull(f.client, f.fs, f.state, {
      filter: { excluded: () => false },
      expected: new ExpectedWrites(),
      dirty: new Set(),
    })
    expect({ reads, listings }).toEqual({ reads: 0, listings: 0 })
  } else {
    await placer.adoptPage(changes)
    expect(await f.state.byFileId(changes[0]!.file_id)).toBeNull()
    if (scenario === 'permission')
      expect(await f.state.byFileId(changes[1]!.file_id)).not.toBeNull()
  }
})

it.each(['errno', 'io'] as const)(
  'settles readable page members and retries its inaccessible member (%s)',
  async (failure) => {
    const f = await fixture()
    const changes = ['blocked.bin', 'second.bin', 'third.bin'].map((path, index): ChangeItem => ({
      ...f.change,
      op: 'create',
      file_id: String(index),
      path,
      seq: index + 2,
    }))
    for (const change of changes) await f.fs.writeAtomic(change.path, f.bytes, 1)
    const stat = f.fs.stat.bind(f.fs)
    f.fs.stat = async (path) => {
      if (path === 'blocked.bin' && failure === 'io') throw new EngineError('io', 'unreadable')
      if (path === 'blocked.bin')
        throw Object.assign(new Error('permission denied'), { code: 'EACCES' })
      const info = await stat(path)
      return info && { ...info, ctime: Number(await f.fs.fileIdentity?.(path)) }
    }
    Object.assign(f.client, {
      changes: async () => ({ items: [], next_since: 4, head_seq: 4 }),
      getBlob: async () => f.bytes,
      state: async () => ({ head_seq: 4 }),
      manifest: async () => ({ items: changes, next: null, head_seq: 4 }),
    })
    const retries = new FileRetries(
      f.state,
      () => 1,
      () => {}
    )
    const report = await pull(f.client, fileErrors(f.fs), f.state, {
      filter: { excluded: () => false },
      expected: new ExpectedWrites(),
      dirty: new Set(),
      retries,
    })
    expect(report.held.map(({ file_id }) => file_id)).toEqual(['0'])
    expect(report.cursor).toBeLessThan(changes[0]!.seq)
    expect(retries.ready('blocked.bin', 'pull')).toBe(false)
    expect(await f.state.byFileId('0')).toBeNull()
    expect(await f.state.byFileId('1')).toMatchObject({ versionId: f.change.version_id })
    expect(await f.state.byFileId('2')).toMatchObject({ versionId: f.change.version_id })
  }
)

it.each([
  'no ctime',
  'no identity',
  'empty',
  'unrelated directory',
  'incomplete portable',
  'portable budget',
] as const)('bounds manifest adoption evidence for %s', async (scenario) => {
  const f = await fixture()
  const changes = ['a.bin', 'b.bin', 'sealed/c.bin', 'd.bin'].map((path, index): ChangeItem => ({
    ...f.change,
    op: 'create',
    path,
    file_id: String(index),
  }))
  if (scenario !== 'empty')
    for (const change of changes) await f.fs.writeAtomic(change.path, f.bytes, 1)
  const stat = f.fs.stat.bind(f.fs)
  const identity = f.fs.fileIdentity!.bind(f.fs)
  let stats = 0,
    identities = 0,
    rows = 0,
    listings = 0,
    directories = 0
  const byId = f.state.byFileId.bind(f.state)
  f.state.byFileId = (id) => {
    rows++
    return byId(id)
  }
  f.fs.stat = async (path) => {
    stats++
    const info = await stat(path)
    return info && { ...info, ctime: scenario === 'no ctime' ? undefined : 1 }
  }
  f.fs.fileIdentity = async (path) => {
    identities++
    return scenario === 'no identity' ? null : identity(path)
  }
  const list = f.fs.list.bind(f.fs)
  f.fs.list = () => {
    listings++
    if (scenario === 'unrelated directory')
      throw Object.assign(new Error('unreadable directory'), { code: 'EACCES' })
    if (scenario === 'incomplete portable')
      return (async function* () {
        for await (const file of list()) {
          yield file
          break
        }
        throw Object.assign(new Error('incomplete inventory'), { code: 'EACCES' })
      })()
    return list()
  }
  if (scenario === 'unrelated directory')
    f.fs.listChildren = async (parent) => {
      directories++
      if (parent) throw new Error('unreadable directory')
      return [
        { path: 'sealed', kind: 'directory' },
        ...changes
          .filter(({ path }) => !path.includes('/'))
          .map(({ path }) => ({ path, kind: 'file' as const })),
      ]
    }
  const placer = new PullPlacer(
    f.client,
    f.fs,
    f.state,
    {
      expected: new ExpectedWrites(),
      dirty: new Set(),
      filter: { excluded: () => false },
    },
    sha256
  )
  if (scenario === 'unrelated directory') {
    expect(await placer.adoptPage(changes)).toBe(true)
    expect(await byId('0')).not.toBeNull()
    expect(await byId('2')).toBeNull()
    expect({ listings, directories }).toEqual({ listings: 0, directories: 2 })
  } else if (scenario === 'incomplete portable') {
    expect(await placer.adoptPage(changes)).toBe(false)
    expect(await byId('0')).toBeNull()
    expect(await placer.adoptPage(changes)).toBe(false)
    expect(listings).toBe(1)
  } else if (scenario === 'portable budget') {
    expect(await placer.adoptPage(changes.slice(0, 2))).toBe(true)
    expect(await placer.adoptPage(changes.slice(2))).toBe(true)
    expect(listings).toBe(1)
  } else {
    expect(await placer.adoptPage(changes)).toBe(false)
    expect(await placer.adoptPage(changes.slice(2))).toBe(false)
    expect({ stats, rows, identities, listings }).toEqual({
      stats: 1,
      rows: 0,
      identities: scenario === 'empty' ? 5 : scenario === 'no identity' ? 1 : 0,
      listings: 0,
    })
  }
})

it('adopts 2048 files in 16 folders across manifest pages with one listing per folder', async () => {
  const f = await fixture()
  const stat = f.fs.stat.bind(f.fs)
  f.fs.stat = async (path) => {
    const info = await stat(path)
    return info && { ...info, ctime: 1 }
  }
  const changes = Array.from({ length: 2048 }, (_, index): ChangeItem => ({
    ...f.change,
    op: 'create',
    path: `folder-${index % 16}/${index}.bin`,
    file_id: String(index),
  }))
  for (const change of changes) await f.fs.writeAtomic(change.path, f.bytes, 1)
  const later = [0, 1, 2, 3].map((folder): ChangeItem => ({
    ...changes[0]!,
    path: `folder-${folder}/later.bin`,
    file_id: `later-${folder}`,
  }))
  for (const change of later) await f.fs.writeAtomic(change.path, f.bytes, 1)
  const listings = new Map<string, number>()
  f.fs.listChildren = async (parent) => {
    listings.set(parent, (listings.get(parent) ?? 0) + 1)
    return parent
      ? [...changes, ...later]
          .filter(({ path }) => path.startsWith(parent + '/'))
          .map(({ path }) => ({ path, kind: 'file' }))
      : Array.from({ length: 16 }, (_, index) => ({ path: `folder-${index}`, kind: 'directory' }))
  }
  const transaction = f.state.transaction.bind(f.state)
  let transactions = 0
  f.state.transaction = (work) => {
    transactions++
    return transaction(work)
  }
  const placer = new PullPlacer(
    f.client,
    f.fs,
    f.state,
    {
      expected: new ExpectedWrites(),
      dirty: new Set(),
      filter: { excluded: () => false },
    },
    sha256
  )
  for (let offset = 0; offset < changes.length; offset += 256)
    expect(await placer.adoptPage(changes.slice(offset, offset + 256))).toBe(true)
  expect(transactions).toBe(8)
  expect(listings.size).toBe(17)
  expect([...listings.values()]).toEqual(Array(17).fill(1))
  expect(await f.state.byFileId('2047')).not.toBeNull()
  const read = f.fs.read.bind(f.fs)
  let touchedReads = 0
  f.fs.read = (path) => {
    if (path === later[0]!.path) touchedReads++
    return read(path)
  }
  expect(
    await placer.adoptPage(later.slice(0, 2), {
      adopted: new Set(),
      unreadable: new Map(),
      assertClaim: () => {},
      localChanges: async () => ['folder-0/new-alias.bin'],
    })
  ).toBe(true)
  expect(await f.state.byFileId('later-0')).toBeNull()
  expect(touchedReads).toBe(0)
  expect(await f.state.byFileId('later-1')).not.toBeNull()

  const identify = f.fs.fileIdentity!.bind(f.fs)
  let observations = 0
  f.fs.fileIdentity = async (path) => {
    if (path === later[2]!.path && ++observations === 2) return 'replacement'
    return identify(path)
  }
  expect(await placer.adoptPage(later.slice(2))).toBe(true)
  expect(await f.state.byFileId('later-2')).toBeNull()
  expect(await f.state.byFileId('later-3')).not.toBeNull()
  expect([...listings.values()]).toEqual(Array(17).fill(1))
})

it('batches a mostly filled 2048-file manifest without rereading its existing bodies', async () => {
  const f = await fixture()
  const downloaded: string[] = []
  const data = new Map<string, Uint8Array>()
  const existing = new Set<string>()
  const reads = new Map<string, number>()
  const changes: ChangeItem[] = []
  for (let index = 0; index < 2048; index++) {
    const bytes = new TextEncoder().encode(String(index))
    const sha = await sha256(bytes)
    const path = `filled/${index}.bin`
    data.set(sha, bytes)
    changes.push({
      ...f.change,
      path,
      sha,
      seq: index + 1,
      size: bytes.length,
      file_id: String(index),
      op: 'create',
    })
    if (index % 10 !== 0) {
      await f.fs.writeAtomic(path, bytes, 1)
      existing.add(path)
    }
  }
  const stat = f.fs.stat.bind(f.fs)
  f.fs.stat = async (path) => {
    const info = await stat(path)
    return info && { ...info, ctime: 1 }
  }
  const read = f.fs.read.bind(f.fs)
  f.fs.read = async (path) => {
    reads.set(path, (reads.get(path) ?? 0) + 1)
    return read(path)
  }
  const transaction = f.state.transaction.bind(f.state)
  const batches: number[] = []
  f.state.transaction = (work) =>
    transaction(async (tx) => {
      let count = 0
      const put = tx.put.bind(tx)
      tx.put = async (entry) => {
        count++
        await put(entry)
      }
      const result = await work(tx)
      if (count > 1) batches.push(count)
      return result
    })
  Object.assign(f.client, {
    changes: async () => ({ items: [], next_since: 2048, head_seq: 2048 }),
    state: async () => ({ head_seq: 2048 }),
    manifest: async (cursor: string | null) => {
      const start = Number(cursor ?? 0)
      return {
        items: changes.slice(start, start + 256),
        next: start + 256 < 2048 ? String(start + 256) : null,
        head_seq: 2048,
      }
    },
    getBlob: async (sha: string) => {
      downloaded.push(sha)
      return data.get(sha)!
    },
  })
  await pull(f.client, f.fs, f.state, {
    expected: new ExpectedWrites(),
    dirty: new Set(),
    filter: { excluded: () => false },
  })
  expect(downloaded).toHaveLength(changes.length - existing.size)
  expect(new Set(downloaded).size).toBe(downloaded.length)
  expect(batches).toHaveLength(8)
  expect(batches.reduce((total, count) => total + count, 0)).toBe(existing.size)
  for (const path of existing) expect(reads.get(path), path).toBe(1)
  expect(await f.state.getCursor()).toBe(2048)
})

it('skips identity probes for a settled version on a replayed manifest page', async () => {
  const f = await fixture()
  const settled = { ...f.change, op: 'create' as const }
  await f.fs.writeAtomic(settled.path, f.bytes, 1)
  await f.state.put({
    path: settled.path,
    wirePath: settled.path,
    fileId: settled.file_id,
    versionId: settled.version_id,
    sha: f.sha,
    size: 1,
    mtime: 1,
  })
  const stat = f.fs.stat.bind(f.fs)
  f.fs.stat = async (path) => {
    const info = await stat(path)
    return info && { ...info, ctime: 1 }
  }
  const identity = f.fs.fileIdentity!.bind(f.fs)
  let settledProbes = 0
  f.fs.fileIdentity = (path) => {
    if (path === settled.path) {
      settledProbes++
      throw Object.assign(new Error('identity inaccessible'), { code: 'EACCES' })
    }
    return identity(path)
  }
  const newFile = { ...settled, path: 'new.bin', file_id: 'new-file', seq: 3 }
  await f.fs.writeAtomic(newFile.path, f.bytes, 1)
  const placer = new PullPlacer(
    f.client,
    f.fs,
    f.state,
    {
      expected: new ExpectedWrites(),
      dirty: new Set(),
      filter: { excluded: () => false },
    },
    sha256
  )
  const page = { adopted: new Set<string>(), unreadable: new Map(), assertClaim: () => {} }
  expect(await placer.adoptPage([settled, newFile], page)).toBe(true)
  expect(settledProbes).toBe(0)
  expect(page.unreadable.size).toBe(0)
  expect(page.adopted).toEqual(new Set([newFile.file_id]))
})

it('does not prefetch a file that arrived while another page member was hashed', async () => {
  const f = await fixture()
  const arriving = { ...f.change, op: 'create' as const }
  const otherBytes = new Uint8Array([3])
  const neighbor = {
    ...arriving,
    path: 'neighbor.bin',
    file_id: 'neighbor',
    seq: 3,
    sha: await sha256(otherBytes),
  }
  await f.fs.writeAtomic(neighbor.path, otherBytes, 1)
  const stat = f.fs.stat.bind(f.fs)
  f.fs.stat = async (path) => {
    const info = await stat(path)
    return info && { ...info, ctime: 1 }
  }
  const read = f.fs.read.bind(f.fs)
  let arrived = false
  f.fs.read = async (path) => {
    if (path === neighbor.path && !arrived) {
      arrived = true
      await f.fs.writeAtomic(arriving.path, f.bytes, 1)
    }
    return read(path)
  }
  const downloaded: string[] = []
  Object.assign(f.client, {
    changes: async () => ({ items: [], next_since: 3, head_seq: 3 }),
    state: async () => ({ head_seq: 3 }),
    manifest: async () => ({ items: [arriving, neighbor], next: null, head_seq: 3 }),
    getBlob: async (sha: string) => {
      downloaded.push(sha)
      return f.bytes
    },
  })
  await pull(f.client, f.fs, f.state, {
    expected: new ExpectedWrites(),
    dirty: new Set(),
    filter: { excluded: () => false },
  })
  expect(arrived).toBe(true)
  expect(downloaded).toEqual([])
  expect(await f.state.byFileId(arriving.file_id)).toMatchObject({ versionId: arriving.version_id })
  expect(await f.state.getCursor()).toBe(3)
})

it('does not inventory an existing vault for a page with no eligible local file', async () => {
  const f = await fixture()
  await f.fs.writeAtomic('unrelated.bin', f.bytes, 1)
  const list = f.fs.list.bind(f.fs)
  let listings = 0
  f.fs.list = () => {
    listings++
    return list()
  }
  const placer = new PullPlacer(
    f.client,
    f.fs,
    f.state,
    {
      expected: new ExpectedWrites(),
      dirty: new Set(),
      filter: { excluded: () => false },
    },
    sha256
  )
  expect(
    await placer.adoptPage([
      { ...f.change, op: 'create' },
      { ...f.change, op: 'create', path: 'also-missing.bin', file_id: 'other', seq: 3 },
    ])
  ).toBe(false)
  expect(listings).toBe(0)
})

it('uses one point snapshot and flush for an authoritative equal create', async () => {
  const f = await fixture()
  const change = { ...f.change, op: 'create' as const }
  await f.fs.writeAtomic(change.path, f.bytes, 1)
  let snapshots = 0
  let flushes = 0
  Object.defineProperty(f.state, Symbol.for('abele.sync.point-settlement-v1'), {
    value: async (_plan: unknown, publish: (tx: typeof f.state) => Promise<unknown>) => {
      snapshots++
      const value = await f.state.transaction((tx) => publish(tx as typeof f.state))
      flushes++
      return { committed: true, value }
    },
  })
  const placer = new PullPlacer(
    f.client,
    f.fs,
    f.state,
    { expected: new ExpectedWrites(), dirty: new Set(), filter: { excluded: () => false } },
    sha256
  )
  expect(await placer.adoptExisting(change, null, true)).toBe(true)
  expect({ snapshots, flushes }).toEqual({ snapshots: 1, flushes: 1 })
  expect(await f.state.byFileId(change.file_id)).toMatchObject({ versionId: change.version_id })
})

it.each([
  ['beforeFlush', 0],
  ['afterFlush', 0],
  ['beforeFlush', 1],
  ['afterFlush', 1],
] as const)('replays point settlement cut at %s on connection %i', async (cut, owner) => {
  const f = await fixture()
  const clock = new SimScheduler(1)
  const open = () => new DurableStateStore(clock, undefined, undefined, true)
  let ledgers = [open(), open()]
  const turns = peerEffectQueue()
  const change = { ...f.change, op: 'create' as const }
  await f.fs.writeAtomic(change.path, f.bytes, 1)
  const publication = 'test-point-publication'
  const settle = (ledger: StateStore) =>
    new PullPlacer(
      f.client,
      f.fs,
      ledger,
      {
        expected: new ExpectedWrites(),
        dirty: new Set(),
        filter: { excluded: () => false },
        peerPublications: {
          withEffectTurn: turns,
          lookup: async () => ({ status: 'none' }),
          pointSettlementKeys: async () => ({ absentMetadata: [publication], metadata: [] }),
          record: async (tx) => {
            expect(await tx.getMeta?.(publication)).toBeNull()
            await tx.setMeta?.(publication, change.version_id)
          },
        },
      },
      sha256
    ).adoptExisting(change, null, true)
  if (owner === 1) expect(await settle(ledgers[0]!)).toBe(true)
  clock.cut = `state.point.${cut}#${owner + 1}`
  await expect(settle(ledgers[owner]!)).rejects.toThrow('abandoned epoch')
  ledgers = ledgers.map((ledger) => ledger.reopen())
  const committed = cut === 'afterFlush'
  expect(await ledgers[owner]!.getMeta(publication)).toBe(committed ? change.version_id : null)
  expect((await ledgers[owner]!.byFileId(change.file_id)) !== null).toBe(committed)
  const applied = await ledgers[owner]!.getMeta(pullHistoryKey(change.file_id))
  if (committed)
    expect(JSON.parse(applied!)).toMatchObject({ seq: change.seq, version: change.version_id })
  else expect(applied).toBeNull()
  expect(await ledgers[owner]!.getCursor()).toBe(0)
  if (!committed) expect(await settle(ledgers[owner]!)).toBe(true)
  if (owner === 0) expect(await settle(ledgers[1]!)).toBe(true)
  for (const ledger of ledgers) {
    expect(await ledger.byFileId(change.file_id)).toMatchObject({ versionId: change.version_id })
    expect(await ledger.getMeta(publication)).toBe(change.version_id)
  }
  expect(await f.fs.read(change.path)).toEqual(f.bytes)
})

it.each(['row appears', 'unplanned metadata', 'positive evidence'] as const)(
  'declines the point snapshot without acknowledging it when %s',
  async (event) => {
    const f = await fixture()
    const state = new MemoryStateStore(true)
    const entry = {
      path: f.change.path,
      wirePath: f.change.path,
      fileId: f.change.file_id,
      versionId: f.change.version_id,
      sha: f.sha,
      size: 1,
      mtime: 1,
    }
    const rival = { ...entry, versionId: 'other-version' }
    let acknowledged = false
    let published = false
    if (event === 'positive evidence') await state.setMeta('required-miss', 'present')
    const result = await state[POINT_SETTLEMENT]!(
      {
        entry,
        absentMetadata: ['required-miss'],
        metadata: [],
      },
      async (tx) => {
        published = true
        expect(await tx.byFileId(entry.fileId)).toBeNull()
        await tx.put(entry)
        tx.afterCommit?.(() => {
          acknowledged = true
        })
        if (event === 'row appears') await state.put(rival)
        if (event === 'unplanned metadata') await tx.getMeta?.('unknown')
      }
    )
    expect(result).toEqual({ committed: false })
    expect(published).toBe(event !== 'positive evidence')
    expect(acknowledged).toBe(false)
    expect(await state.byFileId(entry.fileId)).toEqual(event === 'row appears' ? rival : null)
  }
)

it('re-proves equal content after an aborted point snapshot and suppresses its notification', async () => {
  const f = await fixture()
  const change = { ...f.change, op: 'create' as const }
  await f.fs.writeAtomic(change.path, f.bytes, 1)
  let notices = 0
  Object.defineProperty(f.state, POINT_SETTLEMENT, {
    value: async () => {
      await f.fs.writeAtomic(change.path, new Uint8Array([9]), 1)
      return { committed: false }
    },
  })
  const placer = new PullPlacer(
    f.client,
    f.fs,
    f.state,
    {
      expected: new ExpectedWrites(),
      dirty: new Set(),
      filter: { excluded: () => false },
      onApplied: () => {
        notices++
      },
    },
    sha256
  )
  expect(await adoptExistingWithFallback(placer, f.state, change, null, true)).toBe(false)
  expect(notices).toBe(0)
  expect(await f.state.byFileId(change.file_id)).toBeNull()
  expect(await f.fs.read(change.path)).toEqual(new Uint8Array([9]))
})

it.each(['peer claim changes', 'cancelled publication'] as const)(
  'keeps a plain adoption unrecorded when %s',
  async (event) => {
    const f = await fixture()
    const state = new MemoryStateStore(true)
    const controller = new AbortController()
    const change = { ...f.change, op: 'create' as const }
    await f.fs.writeAtomic(change.path, f.bytes, 1)
    let unavailable = false
    const publication = 'test-point-publication'
    const placer = new PullPlacer(
      f.client,
      f.fs,
      state,
      {
        expected: new ExpectedWrites(),
        dirty: new Set(),
        filter: { excluded: () => false },
        signal: controller.signal,
        peerPublications: {
          withEffectTurn: peerEffectQueue(),
          lookup: async () => ({ status: unavailable ? 'unavailable' : 'none' }),
          pointSettlementKeys: async () => {
            if (event === 'peer claim changes') {
              unavailable = true
              await state.setMeta(GENERATION_KEY, 'next')
            }
            return { absentMetadata: [publication], metadata: [] }
          },
          record: async (tx) => {
            await tx.setMeta?.(publication, change.version_id)
            if (event === 'cancelled publication') controller.abort()
          },
        },
      },
      sha256
    )
    const settlement = adoptExistingWithFallback(placer, state, change, null, true)
    if (event === 'cancelled publication') await expect(settlement).rejects.toThrow()
    else expect(await settlement).toBe('held')
    expect(await state.byFileId(change.file_id)).toBeNull()
    expect(await state.getMeta(publication)).toBeNull()
    expect(await state.getCursor()).toBe(0)
  }
)

it.each(['directory document', 'concurrent writer'] as const)(
  'settles a plain equal file through a non-reentrant placement lease with %s',
  async (event) => {
    const f = await fixture()
    const state = new MemoryStateStore(true)
    const change = { ...f.change, op: 'create' as const }
    await f.fs.writeAtomic(change.path, f.bytes, 1)
    if (event === 'directory document')
      await state.setMeta('v2-directories', '{"directories":[],"removals":[]}')
    const point = state[POINT_SETTLEMENT]!
    const flushes: boolean[] = []
    const leased = new Set<string>()
    const waiting = new Set<string>()
    const adopt = PullPlacer.prototype.adoptExisting
    PullPlacer.prototype.adoptExisting = async function (...args) {
      const path = args[0].path
      if (leased.has(path)) {
        waiting.add(path)
        throw new Error('placement waited on its own lease')
      }
      leased.add(path)
      try {
        return await adopt.apply(this, args)
      } finally {
        leased.delete(path)
      }
    }
    Object.defineProperty(state, POINT_SETTLEMENT, {
      value: async (plan: PointSettlementPlan, publish: (tx: StateStore) => Promise<unknown>) => {
        const result = await point(plan, async (tx) => {
          const value = await publish(tx)
          if (event === 'concurrent writer') await state.setMeta('unrelated', 'new')
          return value
        })
        flushes.push(result.committed)
        return result
      },
    })
    let notices = 0
    let transfers = 0
    Object.assign(f.client, {
      changes: async () => ({ items: [], next_since: 2, head_seq: 2 }),
      state: async () => ({ head_seq: 2 }),
      manifest: async () => ({ items: [change], next: null, head_seq: 2 }),
      getBlob: async () => {
        transfers++
        return f.bytes
      },
    })
    try {
      await pull(f.client, f.fs, state, {
        expected: new ExpectedWrites(),
        dirty: new Set(),
        filter: { excluded: () => false },
        onApplied: async () => {
          if ((await state.byFileId(change.file_id))?.versionId === change.version_id) notices++
        },
      })
    } finally {
      PullPlacer.prototype.adoptExisting = adopt
    }
    expect(flushes).toEqual([event === 'directory document'])
    expect({ notices, transfers, active: leased.size, waiting: waiting.size }).toEqual({
      notices: 1,
      transfers: 0,
      active: 0,
      waiting: 0,
    })
  }
)

it.each([false, true])(
  'reuses the manifest peer screen only for the preliminary equal-file check (claim=%s)',
  async (claim) => {
    const f = await fixture()
    const state = new MemoryStateStore(true)
    const change = { ...f.change, op: 'create' as const }
    await f.fs.writeAtomic(change.path, f.bytes, 1)
    let hashed = false
    let insideTurn = false
    let preliminary = 0
    let final = 0
    let claimed = false
    const read = f.fs.read.bind(f.fs)
    f.fs.read = async (path) => {
      hashed = true
      return read(path)
    }
    Object.assign(f.client, {
      changes: async () => ({ items: [], next_since: 2, head_seq: 2 }),
      state: async () => ({ head_seq: 2 }),
      manifest: async () => ({ items: [change], next: null, head_seq: 2 }),
      getBlob: async () => {
        throw new Error('equal file was fetched')
      },
    })
    let notices = 0
    const report = await pull(f.client, f.fs, state, {
      expected: new ExpectedWrites(),
      dirty: new Set(),
      filter: { excluded: () => false },
      onApplied: () => {
        notices++
      },
      peerPublications: {
        lookup: async () => ({ status: 'none' }),
        lookupPage: async (keys) => {
          if (hashed) {
            if (insideTurn) {
              final++
              claimed ||= claim
            } else preliminary++
          }
          return keys.map(() => ({ status: claimed ? 'unavailable' : 'none' }))
        },
        lookupReconciliationPage: async (keys) => keys.map(() => ({ status: 'none' })),
        pointSettlementKeys: async () => ({ absentMetadata: [], metadata: [] }),
        withEffectTurn: async (work) => {
          insideTurn = true
          try {
            return await work()
          } finally {
            insideTurn = false
          }
        },
      },
    })
    if (claim) {
      expect(final).toBe(1)
      // Ordinary adoption checks again, and the held manifest member is reconciled.
      expect(preliminary).toBe(2)
      expect(notices).toBe(0)
      expect(report.held.map((item) => item.file_id)).toEqual([change.file_id])
      expect(await state.byFileId(change.file_id)).toBeNull()
    } else {
      expect({ preliminary, final, notices }).toEqual({ preliminary: 0, final: 1, notices: 1 })
      expect(report.cursor).toBe(2)
    }
  }
)

it('keeps a live or cleanup owner for receipts and stages across each refresh write and commit cut', async () => {
  const change = (await fixture()).change
  async function replay(cut?: string) {
    const clock = new SimScheduler(1)
    let state = new DurableStateStore(clock)
    const fs: FileSystem = new MemoryFileSystem()
    const discardedStages: string[] = []
    fs.discardStage = async (id) => {
      discardedStages.push(id)
    }
    await fs.conditionalFile!({
      path: change.path,
      expected: null,
      effect: { kind: 'write', bytes: new Uint8Array([2]), mtime: 2, receipt: 'old-receipt' },
    })
    await new PendingPullWrites(state, fs).prepare(
      change,
      null,
      change.path,
      null,
      'old-stage',
      'old-receipt'
    )
    const refresh = () =>
      new PendingPullWrites(state, fs).prepare(
        change,
        null,
        change.path,
        null,
        'new-stage',
        'new-receipt'
      )
    const start = clock.points.length
    clock.cut = cut
    if (cut) {
      await expect(refresh()).rejects.toThrow('abandoned epoch')
      state = state.reopen()
      const current = new PendingPullWrites(state, fs)
      expect(await current.receiptId(change)).toBe('old-receipt')
      expect(await current.stageId(change)).toBe('old-stage')
      expect(await state.getMeta('pull-cleanup-head')).toBeNull()
      clock.cut = undefined
    }
    await refresh()
    const points = clock.points.slice(start)
    state = state.reopen()
    const reopened = new PendingPullWrites(state, fs)
    expect(await reopened.receiptId(change)).toBe('new-receipt')
    expect(await reopened.stageId(change)).toBe('new-stage')
    const head = await state.getMeta('pull-cleanup-head')
    expect(JSON.parse((await state.getMeta(head!))!).pending).toMatchObject({
      receiptId: 'old-receipt',
      stageId: 'old-stage',
    })
    await reopened.recoverCleanup()
    await reopened.flushCleanup()
    expect(await state.getMeta('pull-cleanup-head')).toBeNull()
    expect(await fs.installedFile!('old-receipt', change.path, change.sha!)).toBe(false)
    expect(await fs.read(change.path)).toEqual(new Uint8Array([2]))

    // The host can drain a completed installation before disconnecting.
    const expected = { sha: change.sha!, size: 1, mtime: 2 }
    expect(
      await fs.conditionalFile!({
        path: change.path,
        expected,
        effect: { kind: 'write', bytes: new Uint8Array([2]), mtime: 2, receipt: 'new-receipt' },
      })
    ).toBe(true)
    expect(await fs.installedFile!('new-receipt', change.path, change.sha!)).toBe(true)
    await reopened.clear(change.file_id)
    await reopened.recoverCleanup()
    await reopened.flushCleanup()
    expect(discardedStages).toEqual(['old-stage', 'new-stage'])
    expect(await state.metadataKeys('pull-write:')).toEqual([])
    expect(await state.getMeta('pull-cleanup-head')).toBeNull()
    expect(await fs.installedFile!('new-receipt', change.path, change.sha!)).toBe(false)
    expect(await fs.read(change.path)).toEqual(new Uint8Array([2]))
    return points.filter((point) => /^state\.(setMeta|commit)#/.test(point))
  }
  const cuts = await replay()
  expect(cuts).toHaveLength(4)
  for (const cut of cuts) await replay(cut)
})

it('explicitly drops a stage on refresh and gives cleanup one durable owner', async () => {
  const f = await fixture()
  const pending = new PendingPullWrites(f.state, f.fs)
  await pending.prepare(f.change, null, f.change.path, null, 'obsolete', 'receipt')
  await pending.prepare(f.change, null, f.change.path, null, null)
  expect(await pending.stageId(f.change)).toBeUndefined()
  expect(await pending.receiptId(f.change)).toBe('receipt')
  const head = await f.state.getMeta('pull-cleanup-head')
  expect(JSON.parse((await f.state.getMeta(head!))!)).toEqual({
    pending: expect.objectContaining({ stageId: 'obsolete' }),
    next: null,
  })
  expect(JSON.parse((await f.state.getMeta(head!))!).pending.receiptId).toBeUndefined()
  const discarded: string[] = []
  f.fs.discardStage = async (id) => {
    discarded.push(id)
  }
  const restart = new PendingPullWrites(f.state, f.fs)
  await restart.recoverCleanup()
  await restart.flushCleanup()
  await restart.recoverCleanup()
  expect(discarded).toEqual(['obsolete'])
  expect(await restart.receiptId(f.change)).toBe('receipt')
})

it('hands a refused claimed private stage to just one cleanup owner', async () => {
  const f = await fixture()
  const fs = new MemoryStreamingFS(new SimScheduler(1))
  const old = new Uint8Array([1])
  const base = {
    path: 'old.bin',
    wirePath: 'old.bin',
    fileId: f.change.file_id,
    versionId: 'old',
    sha: await sha256(old),
    size: 1,
    mtime: 1,
  }
  await f.state.put(base)
  await fs.writeAtomic(base.path, old, 1)
  const move = fs.conditionalFile.bind(fs)
  let refused = false
  fs.conditionalFile = async (op) => {
    if (op.effect.kind === 'move' && op.path === base.path) {
      refused = true
      await fs.writeAtomic(base.path, new Uint8Array([7]), 1)
    }
    return move(op)
  }
  const discarded: string[] = []
  const discard = fs.discardStage.bind(fs)
  fs.discardStage = async (id) => {
    discarded.push(id)
    await discard(id)
  }
  const placer = new PullPlacer(
    f.client,
    fs,
    f.state,
    {
      expected: new ExpectedWrites(),
      dirty: new Set(),
      prefetchBytes: 0,
      filter: { excluded: () => false },
      peerPublications: {
        lookup: async () => ({ status: 'none' }),
        withEffectTurn: peerEffectQueue(),
        reconciliationOwner: 'local',
      },
    },
    sha256
  )
  const change = { ...f.change, op: 'move' as const, prev_path: base.path }
  expect(await placer.place(change, f.sha, base, new Map(), new Map())).toBe(false)
  expect(refused).toBe(true)
  expect(await fs.read(base.path)).toEqual(new Uint8Array([7]))
  expect(discarded).toHaveLength(1)
  expect(await f.state.metadataKeys('pull-private:')).toEqual([])
  expect(await f.state.getMeta('pull-cleanup-head')).toBeNull()
  expect(await f.state.metadataKeys('pull-cleanup:')).toEqual([])
  expect(fs.stages.size).toBe(0)
})

it('reuses the live stage after an ordinary refresh omits its ID', async () => {
  const f = await fixture()
  const fs = new MemoryStreamingFS(new SimScheduler(1))
  const change = { ...f.change, op: 'create' as const }
  const stage = await fs.beginAtomicWrite(change.path, 2, null)
  await stage.append(0, f.bytes)
  await stage.seal({ sha: f.sha, size: f.bytes.length })
  const pending = new PendingPullWrites(f.state, fs)
  await pending.prepare(change, null, change.path, null, stage.id)
  await pending.prepare(change, null, change.path, null)
  f.client.openVersion = async () => {
    throw new Error('an existing stage was downloaded again')
  }
  fs.beginAtomicWrite = async () => {
    throw new Error('an existing stage was allocated again')
  }
  const placer = new PullPlacer(
    f.client,
    fs,
    f.state,
    {
      expected: new ExpectedWrites(),
      dirty: new Set(),
      prefetchBytes: 0,
      filter: { excluded: () => false },
    },
    sha256
  )
  expect(await placer.place(change, f.sha, null, new Map(), new Map())).toBe(true)
  expect(await fs.read(change.path)).toEqual(f.bytes)
  expect(await f.state.byFileId(change.file_id)).toMatchObject({ versionId: change.version_id })
})

it('hands a failed seal to the durable stage cleanup owner', async () => {
  const f = await fixture()
  const fs = new MemoryStreamingFS(new SimScheduler(1))
  const begin = fs.beginAtomicWrite.bind(fs)
  fs.beginAtomicWrite = async (...args) => {
    const stage = await begin(...args)
    stage.seal = async () => {
      throw new EngineError('conflict', 'invalid stage digest')
    }
    return stage
  }
  const discarded: string[] = []
  const discard = fs.discardStage.bind(fs)
  fs.discardStage = async (id) => {
    discarded.push(id)
    await discard(id)
  }
  const placer = new PullPlacer(
    f.client,
    fs,
    f.state,
    {
      expected: new ExpectedWrites(),
      dirty: new Set(),
      prefetchBytes: 0,
      filter: { excluded: () => false },
    },
    sha256
  )
  expect(await placer.place({ ...f.change, op: 'create' }, f.sha, null, new Map(), new Map())).toBe(
    false
  )
  expect(discarded).toHaveLength(1)
  expect(fs.stages.size).toBe(0)
  expect(await f.state.getMeta('pull-cleanup-head')).toBeNull()
  expect(await f.state.metadataKeys('pull-cleanup:')).toEqual([])
})
it('does not open a second transaction when the host re-reports its allocated stage', async () => {
  const f = await fixture()
  const pending = new PendingPullWrites(f.state, f.fs)
  await pending.prepare(f.change, null, f.change.path, null, 'allocated-stage')
  f.state.transaction = async () => {
    throw new Error('an identical stage intent opened a transaction')
  }
  await pending.prepare(f.change, null, f.change.path, null, 'allocated-stage')
  expect(await pending.stageId(f.change)).toBe('allocated-stage')
})

it('disposes a cleared stage only after its outer handover commits', async () => {
  const f = await fixture()
  const pending = new PendingPullWrites(f.state, f.fs)
  await pending.prepare(f.change, null, f.change.path, null, 'old-stage')
  const discarded: string[] = []
  f.fs.discardStage = async (id) => {
    expect(await f.state.getMeta('pull-write:file')).toBeNull()
    const owner = await f.state.getMeta('pull-cleanup-head')
    expect(JSON.parse((await f.state.getMeta(owner!))!).pending.stageId).toBe(id)
    discarded.push(id)
  }
  await expect(
    f.state.transaction(async (tx) => {
      const scoped = pending.inTransaction(tx)
      await scoped.clear(f.change.file_id)
      await scoped.flushCleanup()
      expect(discarded).toEqual([])
      throw new Error('cut before commit')
    })
  ).rejects.toThrow('cut before commit')
  expect(await pending.stageId(f.change)).toBe('old-stage')
  expect(await f.state.getMeta('pull-cleanup-head')).toBeNull()
  await pending.clear(f.change.file_id)
  await pending.flushCleanup()
  expect(discarded).toEqual(['old-stage'])
  expect(await f.state.metadataKeys('pull-cleanup:')).toEqual([])
  expect(await f.state.getMeta('pull-cleanup-head')).toBeNull()
})

it('finishes a pull with neither its replaced receipt nor its staging records', async () => {
  const f = await fixture()
  const fs = new MemoryStreamingFS(new SimScheduler(1))
  const previous = { ...f.change, version_id: 'previous' }
  const discarded: string[] = []
  fs.discardInstallation = async (id) => {
    discarded.push(id)
  }
  await new PendingPullWrites(f.state, fs).prepare(
    previous,
    null,
    previous.path,
    null,
    undefined,
    'superseded-receipt'
  )
  const placer = new PullPlacer(
    f.client,
    fs,
    f.state,
    {
      expected: new ExpectedWrites(),
      dirty: new Set(),
      prefetchBytes: 0,
      filter: { excluded: () => false },
    },
    sha256
  )
  expect(await placer.place(f.change, f.sha, null, new Map(), new Map())).toBe(true)
  expect(discarded).toEqual(['superseded-receipt'])
  expect(fs.stages.size).toBe(0)
  expect(await f.state.metadataKeys('pull-write:')).toEqual([])
  expect(await f.state.metadataKeys('pull-cleanup:')).toEqual([])
  expect(await f.state.getMeta('pull-cleanup-head')).toBeNull()
})

it.each([false, true])('batches cleanup across excluded moves (failed feed=%s)', async (failed) => {
  const { fs, state, bytes, sha, change } = await fixture()
  await state.setCursor(1)
  const items: ChangeItem[] = []
  const downloads = new Map<string, Uint8Array>()
  for (let pair = 0; pair < 3; pair++) {
    const source = `source-${pair}.bin`
    const fileId = `move-${pair}`
    await fs.writeAtomic(source, bytes, 2)
    await state.put({
      path: source,
      wirePath: source,
      fileId,
      versionId: 'old',
      sha,
      size: bytes.length,
      mtime: 2,
    })
    const body = Uint8Array.of(pair + 3)
    const digest = await sha256(body)
    downloads.set(digest, body)
    items.push(
      {
        ...change,
        seq: 2 + pair * 2,
        file_id: `download-${pair}`,
        path: `download-${pair}.bin`,
        sha: digest,
        op: 'create',
      },
      {
        ...change,
        seq: 3 + pair * 2,
        file_id: fileId,
        path: `excluded/${source}`,
        prev_path: source,
        op: 'move',
      }
    )
  }
  const cleanups: number[] = []
  const transaction = state.transaction.bind(state)
  state.transaction = async (work) => {
    let removed = 0
    const result = await transaction(async (tx) => {
      const setMeta = tx.setMeta!.bind(tx)
      tx.setMeta = async (key, value) => {
        if (key.startsWith('pull-cleanup:') && value === null) removed++
        await setMeta(key, value)
      }
      return work(tx)
    })
    if (removed) cleanups.push(removed)
    return result
  }
  const feedFailure = new Error('next feed page failed')
  const requested: string[] = []
  const run = pull(
    {
      changes: async (cursor: number) => {
        if (cursor === 1) return { items, next_since: 7, head_seq: failed ? 8 : 7 }
        throw feedFailure
      },
      getBlob: async (digest: string) => {
        requested.push(digest)
        const body = downloads.get(digest)
        if (!body) throw new Error('unexpected download')
        return body
      },
    } as unknown as EngineClient,
    fs,
    state,
    {
      expected: new ExpectedWrites(),
      dirty: new Set(),
      filter: { excluded: (path) => path.startsWith('excluded/') },
    }
  )
  if (failed) await expect(run).rejects.toBe(feedFailure)
  else expect((await run).applied).toBe(6)
  expect(requested.sort()).toEqual([...downloads.keys()].sort())
  expect(cleanups).toEqual([3])
  expect(await state.getMeta('pull-cleanup-head')).toBeNull()
})

it('drains the installation receipt after restarting between intent writes', async () => {
  const f = await fixture()
  const state = new DurableStateStore(new SimScheduler(3))
  const base = {
    path: f.change.path,
    wirePath: f.change.path,
    fileId: f.change.file_id,
    versionId: 'old',
    sha: await sha256(new Uint8Array([1])),
    size: 1,
    mtime: 1,
  }
  await state.put(base)
  await state.setCursor(1)
  await f.fs.writeAtomic(base.path, new Uint8Array([1]), 1)
  const pending = new PendingPullWrites(state, f.fs)
  await pending.prepare(f.change, base, base.path, null, undefined, 'installed-receipt')
  expect(
    await f.fs.conditionalFile!({
      path: base.path,
      expected: base,
      effect: { kind: 'write', bytes: f.bytes, mtime: 2, receipt: 'installed-receipt' },
    })
  ).toBe(true)
  await pending.prepare(f.change, base, base.path, null)
  // Restart after the refresh is durable, before the next write records its receipt.
  const reopened = state.reopen()
  const client = {
    state: async () => ({ head_seq: 2, settings: { max_file_bytes: 10000, quota_bytes: null } }),
    changes: async () => ({ items: [], next_since: 2, head_seq: 2 }),
  } as unknown as EngineClient
  const engine = new SyncEngine({
    fs: f.fs,
    state: reopened,
    client,
    selective: selectiveDefaults(),
  })
  try {
    await engine.sync()
    expect(await reopened.get(base.path)).toMatchObject({ versionId: f.change.version_id })
    expect(await reopened.getMeta('pull-write:file')).toBeNull()
    expect(await f.fs.installedFile!('installed-receipt', base.path, f.sha)).toBe(false)
    expect(await f.fs.read(base.path)).toEqual(f.bytes)
  } finally {
    await engine.stop()
  }
})
