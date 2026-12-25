import { decorateStateTransactions } from '../helpers/stateTransactions.js'
import { expect, it } from 'vitest'
import type { ChangeItem } from '@abele/sync-protocol'
import { MemoryFileSystem, MemoryStateStore, sha256, ExpectedWrites } from '../../src/index.js'
import { PullPlacer } from '../../src/pullPlace.js'
import { ScopeMarks } from '../../src/scope.js'
import { recoverPendingPullWrites, recoverPullIntents } from '../../src/pullRecovery.js'
import { lookupReconciliation } from '../../src/pullReconciliation.js'
import { reconcileGeneration } from '../../src/restoreGeneration.js'
import { pull } from '../../src/puller.js'
import { StagedChanges } from '../../src/defer.js'
import { EngineError } from '../../src/errors.js'
import type { FileSystem } from '../../src/fs.js'
import type { EngineClient } from '../../src/engineClient.js'

async function fixture() {
  const fs = new MemoryFileSystem(),
    state = new MemoryStateStore()
  const a = new Uint8Array([1]),
    b = new Uint8Array([2]),
    edit = new Uint8Array([3])
  const base = {
    path: 'old.bin',
    wirePath: 'old.bin',
    fileId: 'file',
    versionId: 'a',
    sha: await sha256(a),
    size: 1,
    mtime: 1,
  }
  await state.put(base)
  await fs.writeAtomic(base.path, a, 1)
  const change: ChangeItem = {
    seq: 2,
    file_id: 'file',
    version_id: 'b',
    path: 'old.bin',
    prev_path: null,
    op: 'modify',
    sha: await sha256(b),
    size: 1,
    mtime: 1,
    kind: 'attachment',
    actor: { kind: 'system', id: 'server', name: 'server' },
    at: '',
  }
  const placer = new PullPlacer(
    { getBlob: async () => b },
    fs,
    state,
    { dirty: new Set(), expected: new ExpectedWrites(), filter: { excluded: () => false } },
    sha256
  )
  return { fs, state, a, b, edit, base, change, placer }
}

it('rolls incoming publication back with its frontier and replays the durable installation', async () => {
  const f = await fixture()
  await f.state.setCursor(1)
  const transaction = f.state.transaction.bind(f.state)
  f.state.transaction = (work) =>
    transaction(async (tx) => {
      tx.setCursor = async () => {
        throw new Error('frontier publication failed')
      }
      return work(tx)
    })
  const place = () => f.placer.place(f.change, f.change.sha!, f.base, new Map(), new Map())
  await expect(place()).rejects.toThrow('frontier publication failed')
  expect(await f.state.get(f.base.path)).toEqual(f.base)
  expect(await f.state.getCursor()).toBe(1)
  expect(await f.state.getMeta('pull-write:file')).not.toBeNull()
  expect(await f.fs.read(f.base.path)).toEqual(f.b)
  f.state.transaction = transaction
  expect(await f.placer.adopt(f.change, f.base)).toBe(true)
  expect((await f.state.get(f.base.path))?.versionId).toBe(f.change.version_id)
  expect(await f.state.getMeta('pull-write:file')).toBeNull()
})

it('scope widening retains the missing source base protecting an offline rename/edit', async () => {
  const f = await fixture(),
    marks = new ScopeMarks(f.state)
  await marks.review(f.fs, { excluded: () => true })
  await f.fs.move('old.bin', 'new.bin')
  await f.fs.writeAtomic('new.bin', f.b, 1)
  await marks.review(f.fs, { excluded: () => false })
  expect(await f.state.get('old.bin')).toEqual(f.base)
  expect(
    await f.placer.adoptExisting(
      { ...f.change, path: 'new.bin', op: 'move', prev_path: 'old.bin' },
      await f.state.byFileId('file')
    )
  ).toBe(false)
  expect(await f.fs.read('new.bin')).toEqual(f.b)
})

it('does not adopt a pre-write intent when the user independently saved the planned bytes', async () => {
  const f = await fixture()
  await f.placer.pending.prepare(f.change, f.base, 'old.bin', null)
  await f.fs.writeAtomic('old.bin', f.b, 1)
  await recoverPendingPullWrites(f.fs, f.state, ['file'])
  expect(await f.state.get('old.bin')).toEqual(f.base)
  expect(
    await f.placer.place(
      { ...f.change, version_id: 'c', sha: await sha256(f.edit) },
      await sha256(f.edit),
      f.base,
      new Map(),
      new Map()
    )
  ).toBe(false)
  expect(await f.fs.read('old.bin')).toEqual(f.b)
})

it('keeps installation intent when its receipt is unavailable and fresh verification fails transiently', async () => {
  const f = await fixture()
  await f.placer.pending.prepare(f.change, f.base, 'old.bin', null)
  // Without bound installation evidence, fresh verification is still mandatory.
  // A read failure must preserve intent so the receipt can be retried later.
  f.fs.installedFile = async () => false
  await f.fs.writeAtomic('old.bin', f.b, 1)
  const key = 'pull-write:file',
    intent = (await f.state.getMeta(key))!
  const parsed = JSON.parse(intent)
  parsed.receiptId = 'receipt'
  await f.state.setMeta(key, JSON.stringify(parsed))
  const read = f.fs.read.bind(f.fs),
    failure = new Error('transient disk read')
  let once = true
  f.fs.read = async (path) => {
    if (once) {
      once = false
      throw failure
    }
    return read(path)
  }
  await expect(f.placer.adopt(f.change, f.base)).rejects.toBe(failure)
  expect(await f.state.getMeta(key)).toBe(JSON.stringify(parsed))
  f.fs.installedFile = async () => true
  expect(await f.placer.adopt(f.change, f.base)).toBe(true)
  expect((await f.state.get('old.bin'))?.versionId).toBe('b')
})

it('keeps the buffered write receipt after an operational failure with an uncertain installed effect', async () => {
  const f = await fixture(),
    effect = f.fs.conditionalFile.bind(f.fs)
  const failure = new Error('flush failed after installation')
  let calls = 0
  f.fs.conditionalFile = async (op) => {
    calls++
    await effect(op)
    throw failure
  }
  await expect(f.placer.place(f.change, f.change.sha!, f.base, new Map(), new Map())).rejects.toBe(
    failure
  )
  expect(await f.state.getMeta('pull-write:file')).not.toBeNull()
  expect(await f.fs.read('old.bin')).toEqual(f.b)
  await recoverPendingPullWrites(f.fs, f.state, ['file'])
  expect((await f.state.get('old.bin'))?.versionId).toBe('b')
  expect(await f.state.getMeta('pull-write:file')).toBeNull()
  expect(calls).toBe(1)
})

it.each([true, false])(
  'does not turn an equality read error into a persistent approval decision (tracked %s)',
  async (tracked) => {
    const f = await fixture()
    await f.fs.writeAtomic('old.bin', f.b, 1)
    if (tracked) await f.state.put({ ...f.base, sha: f.change.sha! })
    else await f.state.delete('old.bin')
    await f.state.setCursor(1)
    const read = f.fs.read.bind(f.fs),
      failure = new Error('equality read failed')
    let once = true
    f.fs.read = async (path) => {
      if (once) {
        once = false
        throw failure
      }
      return read(path)
    }
    const client = {
      changes: async (since: number) => ({
        items: since < 2 ? [f.change] : [],
        head_seq: 2,
        next_since: 2,
      }),
      getBlob: async () => f.b,
    } as unknown as EngineClient
    const opts = {
      dirty: new Set<string>(),
      expected: new ExpectedWrites(),
      filter: { excluded: () => false },
      defer: () => true,
      onDefer: async (items: import('../../src/defer.js').Staged[]) => {
        await new StagedChanges(f.state).stage(items)
      },
    }
    await expect(pull(client, f.fs, f.state, opts)).rejects.toBe(failure)
    expect(await new StagedChanges(f.state).list()).toEqual([])
    expect(await f.state.getCursor()).toBe(1)
    await pull(client, f.fs, f.state, opts)
    expect(await new StagedChanges(f.state).list()).toEqual([])
    expect(await f.state.getCursor()).toBe(2)
  }
)

it('D-090 retries a deferred adoption read failure without staging or advancing', async () => {
  const f = await fixture()
  await f.fs.writeAtomic('old.bin', f.b, 1)
  await f.state.delete('old.bin')
  await f.state.setCursor(1)
  const failure = new Error('adoption read unavailable'),
    read = f.fs.read.bind(f.fs)
  let reads = 0,
    failing = true
  f.fs.read = async (path) => {
    if (++reads > 1 && failing) throw failure
    return read(path)
  }
  const client = {
    changes: async (since: number) => ({
      items: since < 2 ? [f.change] : [],
      head_seq: 2,
      next_since: 2,
    }),
    getBlob: async () => f.b,
  } as unknown as EngineClient
  const staged = new StagedChanges(f.state)
  const opts = {
    dirty: new Set<string>(),
    expected: new ExpectedWrites(),
    filter: { excluded: () => false },
    defer: () => true,
    onDefer: async (items: import('../../src/defer.js').Staged[]) => {
      await staged.stage(items)
    },
  }
  await expect(pull(client, f.fs, f.state, opts)).rejects.toBe(failure)
  expect(await staged.list()).toEqual([])
  expect(await f.state.getCursor()).toBe(1)
  failing = false
  await pull(client, f.fs, f.state, opts)
  expect(await staged.list()).toEqual([])
  expect(await f.state.getCursor()).toBe(2)
})

it.each([1, 2])(
  'a deferred target saved while it is compared does not fail the pull (%s times)',
  async (saves) => {
    const f = await fixture()
    await f.fs.writeAtomic('old.bin', f.b, 1)
    await f.state.delete('old.bin')
    await f.state.setCursor(1)
    const fs: FileSystem = f.fs
    let changing = 0,
      opened = 0
    fs.openRead = async (path) => {
      opened++
      const bytes = await fs.read(path)
      return {
        size: bytes.length,
        read: async (at, length) => bytes.slice(at, at + length),
        assertUnchanged: async () => {
          if (changing++ < saves)
            throw new EngineError('conflict', `${path} changed under the read`)
        },
        close: async () => {},
      }
    }
    const client = {
      changes: async (since: number) => ({
        items: since < 2 ? [f.change] : [],
        head_seq: 2,
        next_since: 2,
      }),
      getBlob: async () => f.b,
    } as unknown as EngineClient
    const staged = new StagedChanges(f.state)
    await pull(client, fs, f.state, {
      dirty: new Set<string>(),
      expected: new ExpectedWrites(),
      filter: { excluded: () => false },
      defer: () => true,
      onDefer: async (items) => {
        await staged.stage(items)
      },
    })
    // Saved once, it is read again and is the same file. Still being saved, it proves
    // nothing: the change waits for the host, and the disk is left alone.
    expect(opened).toBeGreaterThanOrEqual(2)
    expect((await staged.list()).map((one) => one.change.path)).toEqual(
      saves === 1 ? [] : ['old.bin']
    )
    expect(await f.state.getCursor()).toBe(2)
    expect(await fs.read('old.bin')).toEqual(f.b)
  }
)

it('does not turn a post-move path metadata read failure into a retired collision intent', async () => {
  const f = await fixture(),
    effect = f.fs.conditionalFile.bind(f.fs),
    get = f.state.getMeta.bind(f.state)
  const change = { ...f.change, path: 'new.bin', prev_path: 'old.bin', op: 'move' as const }
  const failure = new Error('path metadata read failed')
  let moved = false,
    once = true
  f.fs.conditionalFile = async (op) => {
    const applied = await effect(op)
    if (applied && op.effect.kind === 'move') moved = true
    return applied
  }
  f.state.getMeta = async (key) => {
    if (moved && once && key === 'normalization-collisions') {
      once = false
      throw failure
    }
    return get(key)
  }
  await expect(f.placer.place(change, change.sha!, f.base, new Map(), new Map())).rejects.toBe(
    failure
  )
  expect(await f.state.getMeta('pull-write:file')).not.toBeNull()
  let downloads = 0
  const client = {
    state: async () => ({ head_seq: change.seq }),
    manifest: async () => ({ items: [change], next: null, head_seq: change.seq }),
    changes: async () => ({ items: [], next_since: change.seq, head_seq: change.seq }),
    getBlob: async () => {
      downloads++
      return f.b
    },
  } as unknown as EngineClient
  await recoverPullIntents(f.fs, f.state, ['file'], client)
  expect(downloads).toBe(0)
  expect(await f.fs.read('new.bin')).toEqual(f.a)
  for (const path of ['old.bin', 'new.bin'])
    expect(await lookupReconciliation([f.state], { path })).toMatchObject({ status: 'unresolved' })
  await f.state.setCursor(change.seq)
  await pull(client, f.fs, f.state, {
    filter: { excluded: () => false },
    dirty: new Set(),
    expected: new ExpectedWrites(),
  })
  expect(await f.fs.read('new.bin')).toEqual(f.b)
  expect(await f.state.getMeta('pull-write:file')).toBeNull()
})

it('equal-target adoption cannot remove a source edited during destination hashing', async () => {
  const f = await fixture()
  await f.fs.writeAtomic('new.bin', f.b, 1)
  const read = f.fs.read.bind(f.fs)
  f.fs.read = async (path) => {
    const bytes = await read(path)
    if (path === 'new.bin') await f.fs.writeAtomic('old.bin', f.edit, 1)
    return bytes
  }
  expect(
    await f.placer.place(
      { ...f.change, path: 'new.bin', op: 'move', prev_path: 'old.bin' },
      f.change.sha!,
      f.base,
      new Map(),
      new Map()
    )
  ).toBe(false)
  expect(await f.fs.read('old.bin')).toEqual(f.edit)
})

it('eviction preserves an edit made while its intent is saved', async () => {
  const f = await fixture(),
    put = f.state.setMeta.bind(f.state)
  f.state.setMeta = async (key, value) => {
    await put(key, value)
    if (key === 'pull-evict:file' && value !== null) await f.fs.writeAtomic('old.bin', f.edit, 1)
  }
  expect(
    await f.placer.place(
      { ...f.change, file_id: 'incoming' },
      f.change.sha!,
      null,
      new Map(),
      new Map()
    )
  ).toBe(false)
  expect(await f.fs.read('old.bin')).toEqual(f.edit)
})

it('retains removal provenance when a new equal save appears during ledger retirement', async () => {
  const f = await fixture()
  decorateStateTransactions(f.state, (tx) => {
    const drop = tx.delete.bind(tx)
    tx.delete = async (path) => {
      await drop(path)
      await f.fs.writeAtomic(path, f.b, 1)
    }
  })
  const incoming = { ...f.change, file_id: 'incoming' }
  expect(await f.placer.place(incoming, incoming.sha!, null, new Map(), new Map())).toBe(false)
  // Retry must not classify the newly created local B as a completed remote B.
  expect(await f.placer.adoptExisting(incoming, null)).toBe(false)
  expect(await f.fs.read('old.bin')).toEqual(f.b)
})

it('keeps local path protection when a server restore retires remote authority', async () => {
  const f = await fixture()
  await f.state.setMeta('pull-base:old.bin', JSON.stringify({ base: f.base }))
  await f.fs.writeAtomic('old.bin', f.b, 1)
  await reconcileGeneration(f.state, 'restored')
  expect(await f.placer.adoptExisting(f.change, await f.state.byFileId('file'))).toBe(false)
  expect(await f.fs.read('old.bin')).toEqual(f.b)
})

it('remote deletion preserves an edit made during its path recheck', async () => {
  const f = await fixture(),
    get = f.state.getMeta.bind(f.state)
  f.state.getMeta = async (key) => {
    const value = await get(key)
    if (key === 'normalization-directory-collisions') await f.fs.writeAtomic('old.bin', f.edit, 1)
    return value
  }
  expect(await f.placer.drop(f.base)).toBe(false)
  expect(await f.fs.read('old.bin')).toEqual(f.edit)
})

it('buffered publication preserves an edit made during the final path recheck', async () => {
  const f = await fixture(),
    get = f.state.getMeta.bind(f.state)
  let armed = false
  decorateStateTransactions(f.state, (tx) => {
    const put = tx.setMeta!.bind(tx)
    tx.setMeta = async (key, value) => {
      await put(key, value)
      if (key === 'pull-write:file' && value !== null) armed = true
    }
  })
  f.state.getMeta = async (key) => {
    const value = await get(key)
    if (armed && key === 'normalization-directory-collisions')
      await f.fs.writeAtomic('old.bin', f.edit, 1)
    return value
  }
  expect(await f.placer.place(f.change, f.change.sha!, f.base, new Map(), new Map())).toBe(false)
  expect(await f.fs.read('old.bin')).toEqual(f.edit)
})
