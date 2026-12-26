import { describe, expect, it } from 'vitest'
import { captureRemoval } from '../../src/removalRetention.js'
import { lookupReconciliation } from '../../src/pullReconciliation.js'
import type { ChangeItem } from '@abele/sync-protocol'
import { PendingPullWrites } from '../../src/pullWrite.js'
import { MemoryStateStore, type StateEntry, type StateStore } from '../../src/state.js'
import { StateTransaction } from '../../src/stateTransaction.js'
import { MemoryFileSystem } from '../../src/fs.js'
import { sha256 } from '../../src/hash.js'
import { SimScheduler } from '../sim/scheduler.js'
import { MemoryStreamingFS } from '../sim/streamingMemoryFs.js'

const base: StateEntry = {
  path: 'note.md',
  wirePath: 'note.md',
  fileId: 'file',
  versionId: 'base',
  sha: 'base-sha',
  size: 2,
  mtime: 1,
}
const change: ChangeItem = {
  file_id: 'file',
  version_id: 'pulled',
  path: 'note.md',
  prev_path: null,
  sha: 'pulled-sha',
  size: 2,
  mtime: 2,
  seq: 2,
  op: 'modify',
  kind: 'note',
  actor: { kind: 'device', id: 'remote', name: 'remote' },
  at: '',
}

describe('pending pull write authority', () => {
  it.each(['receipt', 'stage'] as const)(
    'retires an uninstalled %s when a newer tombstone still verifies',
    async (mode) => {
      const state = new MemoryStateStore()
      const fs = new MemoryStreamingFS(new SimScheduler(9))
      const stage = mode === 'stage' ? await fs.beginAtomicWrite(base.path, 2, base) : undefined
      const receipt = mode === 'receipt' ? 'installation' : undefined
      if (stage) {
        const bytes = new Uint8Array([1, 2])
        await stage.append(0, bytes)
        await stage.seal({ sha: await sha256(bytes), size: bytes.length })
      }
      fs.installedFile = async () => false
      const writes = new PendingPullWrites(state, fs)
      await writes.prepare(change, base, base.path, null, stage?.id, receipt)
      await writes.retireUnwrittenUpdate(base.fileId, 'deleted', 3, async () => false)
      expect(await state.getMeta('pull-write:file')).not.toBeNull()
      await writes.retireUnwrittenUpdate(base.fileId, 'deleted', 3, async () => true)
      expect(await state.getMeta('pull-write:file')).toBeNull()
      expect(fs.stages.size).toBe(0)
    }
  )
  it('retires the receipt with its superseded intent and never leaves unowned evidence', async () => {
    const state = new MemoryStateStore(),
      fs = new MemoryFileSystem()
    const discarded: string[] = []
    fs.discardInstallation = async (id) => {
      discarded.push(id)
    }
    const writes = new PendingPullWrites(state, fs)
    await writes.prepare(change, base, 'note.md', null, undefined, 'receipt')
    await writes.superseded({ ...change, seq: 3, version_id: 'newer' })
    expect(discarded).toEqual(['receipt'])
    expect(await state.getMeta('pull-write:file')).toBeNull()
    await writes.superseded({ ...change, seq: 3, version_id: 'newer' })
    expect(discarded).toEqual(['receipt'])
  })
  it('records the preparing host claim and does not retroactively reattribute an existing intent', async () => {
    let owner = 'original-claim'
    const state = Object.assign(new MemoryStateStore(), { effectOwner: () => owner })
    const writes = new PendingPullWrites(state)
    await writes.prepare(change, base, 'note.md', null)
    owner = 'successor-claim'
    expect(JSON.parse((await state.getMeta('pull-write:file'))!).owner).toBe('original-claim')
    expect(await writes.matching(change, base)).not.toBeNull()
  })
  it('matches only the exact recorded version, even when another version has identical bytes', async () => {
    const writes = new PendingPullWrites(new MemoryStateStore())
    await writes.prepare(change, base, 'note.md', null)
    expect(await writes.matching(change, base)).not.toBeNull()
    expect(await writes.matching({ ...change, version_id: 'another-version' }, base)).toBeNull()
    expect(await writes.matching({ ...change, path: 'moved.md' }, base)).toBeNull()
    expect(await writes.matching({ ...change, sha: 'other-bytes' }, base)).toBeNull()
  })

  it('cannot reuse an intent after the pre-write ledger entry changes', async () => {
    const writes = new PendingPullWrites(new MemoryStateStore())
    await writes.prepare(change, base, 'note.md', null)
    expect(await writes.matching(change, null)).toBeNull()
    expect(await writes.matching(change, { ...base, versionId: 'new-baseline' })).toBeNull()
    expect(await writes.matching(change, { ...base, mtime: 3 })).toBeNull()
  })

  it('does not recover when the host cannot persist metadata', async () => {
    const state = new MemoryStateStore()
    Object.defineProperty(state, 'getMeta', { value: undefined })
    Object.defineProperty(state, 'setMeta', { value: undefined })
    const writes = new PendingPullWrites(state)
    await writes.prepare(change, base, 'note.md', null)
    expect(await writes.matching(change, base)).toBeNull()
  })

  it('keeps a future intent while skipping an older already-recorded feed version', async () => {
    const state = new MemoryStateStore()
    const writes = new PendingPullWrites(state)
    await writes.prepare(change, base, 'note.md', null)
    await writes.settled({ ...change, version_id: base.versionId })
    expect(await writes.matching(change, base)).not.toBeNull()
    await writes.settled(change)
    expect(await writes.matching(change, base)).toBeNull()
  })
})

class MeasuredState extends MemoryStateStore {
  metadataWrites = 0

  override async setMeta(key: string, value: string | null): Promise<void> {
    await super.setMeta(key, value)
    this.metadataWrites++
  }

  override async transaction<T>(work: (tx: StateStore) => Promise<T>): Promise<T> {
    let count = 0
    const result = await super.transaction(async (tx) => {
      const result = await work(tx)
      if (tx instanceof StateTransaction)
        count = tx.mutations.filter((mutation) => mutation.kind === 'meta').length
      return result
    })
    this.metadataWrites += count
    return result
  }
}

it('adds zero metadata writes for an unprotected create', async () => {
  const ordinary = new MeasuredState()
  const enabled = new MeasuredState()
  const create = { ...change, op: 'create' as const }
  await new PendingPullWrites(ordinary).prepare(create, null, change.path, null)
  await new PendingPullWrites(enabled).prepare(
    create,
    null,
    change.path,
    null,
    undefined,
    undefined,
    undefined,
    undefined,
    'connection'
  )
  expect(enabled.metadataWrites - ordinary.metadataWrites).toBe(0)
  expect(enabled.metadataKeys('')).toEqual(ordinary.metadataKeys(''))
  expect(await enabled.getMeta('pull-write:file')).toEqual(
    await ordinary.getMeta('pull-write:file')
  )
})

it('publishes the namespace restriction in the same commit as the intent', async () => {
  const state = new MeasuredState()
  await expect(
    state.transaction(async (tx) => {
      await new PendingPullWrites(tx).prepare(
        change,
        base,
        'new.md',
        base.path,
        undefined,
        undefined,
        undefined,
        undefined,
        'connection'
      )
      expect(await lookupReconciliation([tx], { path: base.path })).toMatchObject({
        status: 'unresolved',
      })
      expect(await state.getMeta('pull-write:file')).toBeNull()
      throw new Error('interrupted')
    })
  ).rejects.toThrow('interrupted')
  expect(state.metadataKeys('')).toEqual([])
  const writes = new PendingPullWrites(state)
  await writes.prepare(
    change,
    base,
    'new.md',
    base.path,
    undefined,
    undefined,
    undefined,
    undefined,
    'connection'
  )
  expect(state.metadataKeys('')).toHaveLength(4)
  expect(state.metadataWrites).toBe(4)
  expect(await lookupReconciliation([state], { path: 'new.md' })).toMatchObject({
    status: 'unresolved',
  })
  await writes.clear(base.fileId, true)
  expect(state.metadataKeys('')).toEqual([])
})

it('clears the intent and its restriction together after the last peer is removed', async () => {
  const state = new MeasuredState()
  await new PendingPullWrites(state).prepare(
    change,
    base,
    'new.md',
    base.path,
    undefined,
    undefined,
    undefined,
    undefined,
    'connection'
  )

  await new PendingPullWrites(state).clear(base.fileId)

  expect(state.metadataKeys('')).toEqual([])
})

it('refuses protected preparation when durable metadata is unavailable', async () => {
  const store = new MemoryStateStore()
  Object.defineProperty(store, 'setMeta', { value: undefined })
  await expect(
    new PendingPullWrites(store).prepare(
      change,
      base,
      'new.md',
      base.path,
      undefined,
      undefined,
      undefined,
      undefined,
      'owner'
    )
  ).rejects.toThrow('reconciliation storage unavailable')
})

it('refuses protected capture before changing the filesystem without durable metadata', async () => {
  const store = new MemoryStateStore()
  Object.defineProperty(store, 'setMeta', { value: undefined })
  const fs = new MemoryFileSystem()
  const bytes = new Uint8Array([1, 2])
  const entry = { ...base, sha: await sha256(bytes) }
  await fs.writeAtomic(entry.path, bytes, entry.mtime)
  await expect(
    captureRemoval(
      fs,
      store,
      entry,
      async () => true,
      undefined,
      undefined,
      undefined,
      undefined,
      undefined,
      {
        lookup: async () => ({ status: 'none' }),
        reconciliationOwner: 'owner',
      }
    )
  ).rejects.toThrow('reconciliation storage unavailable')
  expect(await fs.read(entry.path)).toEqual(bytes)
})

it('revokes an in-place receipt atomically with an acknowledged departure', async () => {
  const state = new MemoryStateStore()
  const fs = new MemoryFileSystem()
  const bytes = new Uint8Array([5, 6])
  const incoming = { ...change, sha: await sha256(bytes) }
  const writes = new PendingPullWrites(state, fs)
  await writes.prepare(incoming, null, incoming.path, null, undefined, 'departure-receipt')
  expect(
    await state.transaction((tx) =>
      writes.revokeDeparted(tx, incoming.file_id, incoming.seq - 1, null)
    )
  ).toBe(false)
  const key = `pull-write:${incoming.file_id}`
  const before = await state.getMeta(key)
  await expect(
    state.transaction(async (tx) => {
      expect(await writes.revokeDeparted(tx, incoming.file_id, incoming.seq, null)).toBe(true)
      expect(await tx.getMeta?.(key)).toBeNull()
      throw new Error('transaction interrupted')
    })
  ).rejects.toThrow('transaction interrupted')
  expect(await state.getMeta(key)).toBe(before)
  expect(await state.getMeta('pull-cleanup-head')).toBeNull()

  expect(
    await state.transaction((tx) => writes.revokeDeparted(tx, incoming.file_id, incoming.seq, null))
  ).toBe(true)
  expect(await state.getMeta(key)).toBeNull()
  expect(await state.getMeta('pull-cleanup-head')).not.toBeNull()
  const discarded: string[] = []
  fs.discardInstallation = async (id) => {
    discarded.push(id)
  }
  const reopened = new PendingPullWrites(state, fs)
  await reopened.recoverCleanup()
  await reopened.flushCleanup()
  expect(discarded).toEqual(['departure-receipt'])
  expect(await state.getMeta('pull-cleanup-head')).toBeNull()
})
