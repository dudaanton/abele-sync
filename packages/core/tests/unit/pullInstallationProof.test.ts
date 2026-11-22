import { expect, it } from 'vitest'
import type { ChangeItem } from '@abele/sync-protocol'
import { MemoryFileSystem, type FileSystem } from '../../src/fs.js'
import { MemoryStateStore } from '../../src/state.js'
import { PullPlacer } from '../../src/pullPlace.js'
import { PendingPullWrites } from '../../src/pullWrite.js'
import { ExpectedWrites } from '../../src/echo.js'
import { sha256 } from '../../src/hash.js'
import { reconciliationScan } from '../../src/reconciliation.js'
import { revalidationPaths } from '../../src/scanner.js'
import type { EngineClient } from '../../src/engineClient.js'
import { settledStat } from '../../src/apply.js'
import { pull } from '../../src/puller.js'

async function fixture(size = 20 * 1024 * 1024) {
  const fs: FileSystem & {
    verifiedInstallation?: (
      path: string,
      expected: { sha: string; size: number }
    ) => Promise<boolean>
  } = new MemoryFileSystem()
  const state = new MemoryStateStore(),
    sha = 'a'.repeat(64)
  const base = {
    path: 'large.bin',
    wirePath: 'large.bin',
    fileId: 'f',
    versionId: 'v0',
    sha,
    size,
    mtime: 1,
  }
  fs.stat = async (path) => (path === base.path ? { path, size, mtime: 1 } : null)
  let reads = 0
  fs.read = async () => {
    reads++
    throw new Error('whole-file read forbidden')
  }
  fs.verifiedInstallation = async (path, expected) =>
    path === base.path && expected.sha === sha && expected.size === size
  fs.boundedReadAvailable = async () => false
  await state.put(base)
  const placer = new PullPlacer(
    {} as EngineClient,
    fs,
    state,
    { dirty: new Set(), expected: new ExpectedWrites(), filter: { excluded: () => false } },
    sha256
  )
  const change: ChangeItem = {
    seq: 1,
    file_id: 'f',
    version_id: 'v1',
    op: 'modify',
    path: base.path,
    prev_path: null,
    sha,
    size,
    mtime: 1,
    kind: 'attachment',
    actor: { kind: 'system', id: 'test', name: 'test' },
    at: '',
  }
  return { fs, state, base, placer, change, reads: () => reads }
}

it('checks a receipt-bound large base and target without opening local bytes', async () => {
  const f = await fixture()
  expect(await f.placer.edited(f.base)).toBe(false)
  expect(await f.placer.matchesTarget(f.change, f.base)).toBe(true)
  expect(f.reads()).toBe(0)
})

it('settles a receipt-bound large update through public pull without local reads or download', async () => {
  const f = await fixture()
  await f.state.setCursor(1)
  f.change.seq = 2
  f.fs.list = async function* () {
    yield { path: f.base.path, size: f.base.size, mtime: 1 }
  }
  const client = {
    changes: async () => ({ items: [f.change], head_seq: 2, next_since: 2 }),
    getBlob: async () => {
      throw new Error('receipt-bound bytes must not download')
    },
  } as unknown as EngineClient
  const result = await pull(client, f.fs, f.state, {
    dirty: new Set(),
    expected: new ExpectedWrites(),
    filter: { excluded: () => false },
  })
  expect(result.applied).toBe(1)
  expect(f.reads()).toBe(0)
  expect((await f.state.byFileId('f'))?.versionId).toBe('v1')
})

it('adopts an exact published installation receipt without reading the large target', async () => {
  const f = await fixture()
  await new PendingPullWrites(f.state).prepare(
    f.change,
    f.base,
    f.base.path,
    null,
    undefined,
    'receipt'
  )
  f.fs.installedFile = async (receipt, path, sha) =>
    receipt === 'receipt' && path === f.base.path && sha === f.base.sha
  expect(await f.placer.adopt(f.change, f.base)).toBe(true)
  expect(f.reads()).toBe(0)
  expect((await f.state.byFileId('f'))?.versionId).toBe('v1')
})

it('holds an unproven large base without a bounded reader before whole-file fallback', async () => {
  const f = await fixture(64 * 1024 * 1024 + 1)
  f.fs.verifiedInstallation = async () => false
  expect(await f.placer.edited(f.base)).toBe(true)
  expect(f.reads()).toBe(0)
})

it('holds unproven large adoption and preserves its pending receipt without eager reads', async () => {
  const f = await fixture(64 * 1024 * 1024 + 1)
  f.fs.verifiedInstallation = async () => false
  f.fs.installedFile = async () => false
  expect(await f.placer.adoptExisting(f.change, f.base, true)).toBe(false)
  await new PendingPullWrites(f.state).prepare(
    f.change,
    f.base,
    f.base.path,
    null,
    undefined,
    'receipt'
  )
  const intent = await f.state.getMeta('pull-write:f')
  expect(await f.placer.adopt(f.change, f.base)).toBe(false)
  expect(await f.state.getMeta('pull-write:f')).toBe(intent)
  expect(f.reads()).toBe(0)
})

it('refuses an eager openRead fallback when bounded large reads are unavailable', async () => {
  const f = await fixture(64 * 1024 * 1024 + 1)
  f.fs.verifiedInstallation = async () => false
  f.fs.boundedReadAvailable = async () => false
  let opens = 0
  f.fs.openRead = async () => {
    opens++
    throw new Error('eager whole-file fallback forbidden')
  }
  expect(await f.placer.edited(f.base)).toBe(true)
  expect(opens).toBe(0)
  expect(f.reads()).toBe(0)
})

it('does not replace fresh proof with a stale indexed hash when installation binding is lost', async () => {
  const fs: FileSystem = new MemoryFileSystem(),
    state = new MemoryStateStore()
  const old = new Uint8Array([1]),
    sha = await sha256(old)
  await fs.writeAtomic('small.bin', new Uint8Array([2]), 1)
  fs.verifiedInstallation = async () => false
  fs.fingerprint = async () => ({ sha, size: 1, mtime: 1, generation: 'stale' })
  const base = {
    path: 'small.bin',
    wirePath: 'small.bin',
    fileId: 'f',
    versionId: 'v',
    sha,
    size: 1,
    mtime: 1,
  }
  const placer = new PullPlacer(
    {} as EngineClient,
    fs,
    state,
    { dirty: new Set(), expected: new ExpectedWrites(), filter: { excluded: () => false } },
    sha256
  )
  expect(await placer.edited(base)).toBe(true)
})

it('settles rounded publication metadata with a live installation proof and no readback', async () => {
  const f = await fixture()
  f.fs.stat = async (path) => ({ path, size: f.base.size, mtime: 2 })
  expect(await settledStat(f.fs, f.base.path, f.base.sha, f.base, sha256)).toMatchObject({
    mtime: 2,
  })
  expect(f.reads()).toBe(0)
})

it('does not add unrelated content reads during focused additive replay', async () => {
  const fs: FileSystem = new MemoryFileSystem(),
    state = new MemoryStateStore()
  for (let i = 0; i < 70; i++) {
    const path = `${i}.bin`
    await fs.writeAtomic(path, new Uint8Array([1]), 1)
    await state.put({
      path,
      wirePath: path,
      fileId: path,
      versionId: 'v',
      sha: await sha256(new Uint8Array([1])),
      size: 1,
      mtime: 1,
    })
  }
  await state.setJournal({
    batchId: 'b',
    idempotencyKey: 'key',
    startedAt: new Date().toISOString(),
    ops: [{ op: 'create', path: 'pending.bin', sha: 'a'.repeat(64), size: 1, mtime: 1 }],
  })
  let reads = 0
  const read = fs.read.bind(fs)
  fs.read = async (path) => {
    reads++
    return read(path)
  }
  await reconciliationScan(fs, state, { excluded: () => false }, 0, 'key', undefined, false)
  expect(reads).toBe(0)
})

it('admits one oversized file alone and persists rotation across restart', async () => {
  const state = new MemoryStateStore(),
    size = 20 * 1024 * 1024
  const files = new Map(['a', 'b', 'c'].map((path) => [path, { path, size, mtime: 1 }]))
  for (const path of ['a', 'b', 'c', 'a']) {
    expect([...(await revalidationPaths(files, state, { revalidate: 16 }))]).toEqual([path])
    expect(await state.getMeta('content-sweep-after')).toBe(path)
  }
})
