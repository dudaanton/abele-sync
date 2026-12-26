import {
  reconciliationById,
  releaseReconciliation,
  writeReconciliation,
} from '../../src/pullReconciliation.js'
import { captureRemoval } from '../../src/removalRetention.js'
import { expect, it, vi } from 'vitest'
import { MemoryFileSystem, MemoryStateStore, ExpectedWrites, sha256 } from '../../src/index.js'
import { evictionKey, recoverPullEvictions } from '../../src/pullEvictions.js'
import { FileRetries } from '../../src/fileRetry.js'
import { PullPlacer } from '../../src/pullPlace.js'
import type { ChangeItem } from '@abele/sync-protocol'
import type { StateStore } from '../../src/state.js'

function withoutMetadata(state: StateStore): StateStore {
  return new Proxy(state, {
    get(target, key) {
      if (key === 'getMeta' || key === 'setMeta' || key === 'metadataKeys') return undefined
      if (key === 'transaction')
        return <T>(fn: (tx: StateStore) => Promise<T>) =>
          target.transaction((tx) => fn(withoutMetadata(tx)))
      const value = Reflect.get(target, key)
      return typeof value === 'function' ? value.bind(target) : value
    },
  })
}

async function fixture() {
  const fs = new MemoryFileSystem({ caseInsensitive: true, normalizing: true })
  const state = new MemoryStateStore()
  const base = {
    path: 'Café.md',
    wirePath: 'Café.md',
    fileId: 'victim',
    versionId: 'v1',
    sha: await sha256(new Uint8Array([1])),
    size: 1,
    mtime: 1,
  }
  await state.put(base)
  await state.setCursor(1)
  const key = evictionKey(base.fileId)
  const raw = JSON.stringify(base)
  await state.setMeta(key, raw)
  let now = 0
  const retries = new FileRetries(
    state,
    () => now,
    () => {}
  )
  await retries.failed(base.wirePath, 'recovery', new Error('pending'), false, state, key)
  await retries.failed(key, 'recovery', new Error('pending'), false, state, key)
  now = 10000
  return { fs, state, base, key, raw, retries }
}

async function liveFixture(metadata = true) {
  const f = await fixture()
  await f.fs.writeAtomic(f.base.path, new Uint8Array([1]), 1)
  const bytes = new Uint8Array([2])
  const change: ChangeItem = {
    seq: 2,
    file_id: 'incoming',
    version_id: 'v2',
    path: f.base.path,
    prev_path: null,
    op: 'create',
    sha: await sha256(bytes),
    size: 1,
    mtime: 1,
    kind: 'attachment',
    actor: { kind: 'system', id: 'server', name: 'server' },
    at: '',
  }
  const expected = new ExpectedWrites()
  const clear = vi.spyOn(expected, 'clear')
  let held = false
  const placer = new PullPlacer(
    {
      getBlob: async () => bytes,
      pathRefusal: () =>
        held
          ? {
              path: f.base.path,
              code: 'conflict',
              message: 'held',
              direction: 'pull',
              evidence: true,
            }
          : undefined,
    },
    f.fs,
    metadata ? f.state : withoutMetadata(f.state),
    { dirty: new Set(), expected, filter: { excluded: () => false } },
    sha256
  )
  const place = () => placer.place(change, change.sha!, null, new Map(), new Map())
  return {
    ...f,
    clear,
    place,
    hold: () => {
      held = true
    },
  }
}

it('settles live eviction on a store without optional metadata ports', async () => {
  const f = await liveFixture(false)
  expect(await f.place()).toBe(true)
  expect(await f.state.byFileId(f.base.fileId)).toBeNull()
  expect(await f.state.get(f.base.path)).toMatchObject({ fileId: 'incoming', versionId: 'v2' })
  expect(await f.fs.read(f.base.path)).toEqual(new Uint8Array([2]))
})

it('does not remove the old path after its owner moved before conditional capture', async () => {
  const f = await liveFixture()
  const moved = { ...f.base, path: 'moved.md', wirePath: 'moved.md' }
  const conditional = f.fs.conditionalFile.bind(f.fs)
  f.fs.conditionalFile = async (operation) => {
    if (
      (operation.effect.kind === 'move' &&
        operation.effect.to.startsWith('.abele-sync/retained-removals/')) ||
      (operation.effect.kind === 'remove' &&
        operation.effect.retainAt?.startsWith('.abele-sync/retained-removals/'))
    ) {
      await f.state.delete(f.base.path)
      await f.state.put(moved)
    }
    return conditional(operation)
  }
  expect(await f.place()).toBe(false)
  expect(await f.state.get(moved.path)).toEqual(moved)
  expect(await f.fs.read(f.base.path)).toEqual(new Uint8Array([1]))
  expect(await f.state.getMeta(f.key)).toBe(f.raw)
  expect(f.clear).not.toHaveBeenCalled()
})

it.each(['owner', 'bytes', 'refused', 'hold', 'intent'] as const)(
  'retains live eviction ownership when %s changes around conditional removal',
  async (mode) => {
    const f = await liveFixture()
    const replacement = { ...f.base, fileId: 'replacement', versionId: 'new' }
    const replacementIntent = JSON.stringify({ ...f.base, versionId: 'new' })
    const conditional = f.fs.conditionalFile.bind(f.fs)
    f.fs.conditionalFile = async (operation) => {
      if (!(
        (operation.effect.kind === 'move' &&
          operation.effect.to.startsWith('.abele-sync/retained-removals/')) ||
        (operation.effect.kind === 'remove' &&
          operation.effect.retainAt?.startsWith('.abele-sync/retained-removals/'))
      ))
        return conditional(operation)
      if (mode === 'refused') return false
      const result = await conditional(operation)
      if (mode === 'owner') await f.state.put(replacement)
      else if (mode === 'hold') f.hold()
      else if (mode === 'intent') await f.state.setMeta(f.key, replacementIntent)
      else await f.fs.writeAtomic(f.base.path, new Uint8Array([9]), 1)
      return result
    }
    expect(await f.place()).toBe(false)
    expect(await f.state.get(f.base.path)).toEqual(mode === 'owner' ? replacement : f.base)
    expect(await f.state.getMeta(f.key)).toBe(mode === 'intent' ? replacementIntent : f.raw)
    expect(f.clear).not.toHaveBeenCalled()
    if (mode === 'bytes') expect(await f.fs.read(f.base.path)).toEqual(new Uint8Array([9]))
  }
)

it('rolls live eviction ledger and evidence back with its frontier without acknowledging memory', async () => {
  const f = await liveFixture()
  const transaction = f.state.transaction.bind(f.state)
  f.state.transaction = (work) =>
    transaction(async (tx) => {
      tx.setCursor = async () => {
        throw new Error('frontier failed')
      }
      return work(tx)
    })
  await expect(f.place()).rejects.toThrow('frontier failed')
  expect(await f.state.get(f.base.path)).toEqual(f.base)
  expect(await f.state.getMeta(f.key)).toBe(f.raw)
  expect(await f.state.getCursor()).toBe(1)
  expect(f.clear).not.toHaveBeenCalled()
})

it.each(['identity', 'version', 'case', 'unicode'])(
  'retains eviction evidence and retries when the %s owner changes before settlement',
  async (kind) => {
    const f = await fixture()
    const newer = {
      ...f.base,
      fileId: kind === 'version' ? f.base.fileId : 'other',
      versionId: 'v2',
      path: kind === 'case' ? 'CAFÉ.md' : kind === 'unicode' ? 'Café.md' : f.base.path,
    }
    const transaction = f.state.transaction.bind(f.state)
    f.state.transaction = async (work) => {
      await f.state.put(newer)
      return transaction(work)
    }
    await recoverPullEvictions(f.fs, f.state, undefined, f.retries)
    expect(await f.state.get(newer.path)).toEqual(newer)
    expect(await f.state.getMeta(f.key)).toBe(f.raw)
    expect(f.retries.list()).toHaveLength(2)
  }
)

it('does not consume a replacement eviction intent under the same metadata key', async () => {
  const f = await fixture()
  const newer = JSON.stringify({ ...f.base, versionId: 'v2' })
  const transaction = f.state.transaction.bind(f.state)
  f.state.transaction = async (work) => {
    await f.state.setMeta(f.key, newer)
    return transaction(work)
  }
  await recoverPullEvictions(f.fs, f.state, undefined, f.retries)
  expect(await f.state.getMeta(f.key)).toBe(newer)
  expect(await f.state.get(f.base.path)).toEqual(f.base)
  expect(f.retries.list()).toHaveLength(2)
})

it('rechecks absence after entering eviction publication', async () => {
  const f = await fixture()
  const bytes = new Uint8Array([9])
  const transaction = f.state.transaction.bind(f.state)
  f.state.transaction = async (work) => {
    await f.fs.writeAtomic(f.base.path, bytes, 1)
    return transaction(work)
  }
  await recoverPullEvictions(f.fs, f.state, undefined, f.retries)
  expect(await f.state.get(f.base.path)).toEqual(f.base)
  expect(await f.state.getMeta(f.key)).toBe(f.raw)
  expect(await f.fs.read(f.base.path)).toEqual(bytes)
  expect(f.retries.list()).toHaveLength(2)
})

it('keeps the eviction pending when the path is recreated during peer validation', async () => {
  const f = await fixture()
  const bytes = new Uint8Array([9])
  await recoverPullEvictions(
    f.fs,
    f.state,
    undefined,
    f.retries,
    {},
    {
      lookup: async () => {
        await f.fs.writeAtomic(f.base.path, bytes, 2)
        return { status: 'none' }
      },
    }
  )
  expect(await f.state.get(f.base.path)).toEqual(f.base)
  expect(await f.state.getMeta(f.key)).toBe(f.raw)
  expect(await f.fs.read(f.base.path)).toEqual(bytes)
  expect(f.retries.list()).toHaveLength(2)
})

it('rechecks a directory refusal at eviction publication', async () => {
  const f = await fixture()
  let blocked = false
  const transaction = f.state.transaction.bind(f.state)
  f.state.transaction = async (work) => {
    blocked = true
    return transaction(work)
  }
  await recoverPullEvictions(f.fs, f.state, undefined, f.retries, {
    pathRefusal: () =>
      blocked
        ? {
            path: f.base.path,
            code: 'conflict',
            message: 'held',
            direction: 'pull',
            evidence: true,
          }
        : undefined,
  })
  expect(await f.state.get(f.base.path)).toEqual(f.base)
  expect(await f.state.getMeta(f.key)).toBe(f.raw)
  expect(f.retries.list()).toHaveLength(2)
})

it('commits eviction evidence, ledger, retry retirement and frontier together', async () => {
  const f = await fixture()
  const waiting = f.retries.list()
  const transaction = f.state.transaction.bind(f.state)
  f.state.transaction = (work) =>
    transaction(async (tx) => {
      tx.setCursor = async () => {
        throw new Error('frontier failed')
      }
      return work(tx)
    })
  await expect(recoverPullEvictions(f.fs, f.state, undefined, f.retries)).rejects.toThrow(
    'frontier failed'
  )
  expect(await f.state.get(f.base.path)).toEqual(f.base)
  expect(await f.state.getMeta(f.key)).toBe(f.raw)
  expect(f.retries.list()).toEqual(waiting)
  const reopened = new FileRetries(
    f.state,
    () => 10000,
    () => {}
  )
  await reopened.load()
  expect(reopened.list()).toEqual(waiting)
  f.state.transaction = transaction
  await recoverPullEvictions(f.fs, f.state, undefined, f.retries)
  expect(await f.state.get(f.base.path)).toBeNull()
  expect(await f.state.getMeta(f.key)).toBeNull()
  expect(f.retries.list()).toEqual([])
  expect(await f.state.getCursor()).toBe(1)
})

it('does not retire a recovery retry owned by another operation at the victim path', async () => {
  const f = await fixture()
  const other = {
    ...f.retries.list().find((row) => row.path === f.base.wirePath)!,
    owner: 'pull-write:other',
    nextAt: 0,
  }
  await f.state.setMeta(other.owner, JSON.stringify({ base: f.base }))
  const retryKey = 'file-retry:' + encodeURIComponent(f.base.wirePath)
  await f.state.setMeta(retryKey, JSON.stringify(other))
  await f.retries.load()
  await recoverPullEvictions(f.fs, f.state, undefined, f.retries)
  expect(await f.state.getMeta(f.key)).toBeNull()
  expect(await f.state.getMeta(other.owner)).not.toBeNull()
  expect(await f.state.getMeta(retryKey)).toBe(JSON.stringify(other))
  expect(f.retries.list()).toEqual([other])
})

it.each(['claim', 'journal'] as const)(
  'leaves eviction pending behind an overlapping %s',
  async (owner) => {
    const f = await fixture()
    if (owner === 'claim') {
      await writeReconciliation(f.state, 'other', {
        schema: 1,
        connection: 'local',
        generation: null,
        revision: 'move',
        fileId: 'other',
        paths: [f.base.path],
        baseline: null,
        incoming: null,
        artifacts: [],
      })
    } else {
      await f.state.setJournal({
        batchId: 'batch',
        idempotencyKey: 'key',
        startedAt: '',
        ops: [{ op: 'move', file_id: 'other', base_version_id: 'v1', to_path: f.base.wirePath }],
      })
    }
    await recoverPullEvictions(f.fs, f.state, undefined, f.retries)
    expect(await f.state.byFileId(f.base.fileId)).toEqual(f.base)
    expect(await f.state.getMeta(f.key)).toBe(f.raw)
    await releaseReconciliation(f.state, 'other', 'move')
    await f.state.setJournal(null)
    await recoverPullEvictions(f.fs, f.state, undefined, f.retries)
    expect(await f.state.byFileId(f.base.fileId)).toBeNull()
  }
)

it('settles an eviction with its own restricted removal capture', async () => {
  const f = await fixture()
  await f.fs.writeAtomic(f.base.path, new Uint8Array([1]), f.base.mtime)
  const peers = { reconciliationOwner: 'local', lookup: async () => ({ status: 'none' as const }) }
  expect(
    await captureRemoval(
      f.fs,
      f.state,
      f.base,
      async () => true,
      undefined,
      undefined,
      f.base,
      undefined,
      undefined,
      peers
    )
  ).toBe(true)
  expect(await reconciliationById(f.state, f.base.fileId)).not.toBeNull()
  await recoverPullEvictions(f.fs, f.state, undefined, f.retries, {}, peers)
  expect(await f.state.byFileId(f.base.fileId)).toBeNull()
  expect(await reconciliationById(f.state, f.base.fileId)).toBeNull()
})
