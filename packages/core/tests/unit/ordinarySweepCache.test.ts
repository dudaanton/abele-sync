import { expect, it } from 'vitest'
import { createHash } from 'node:crypto'
import { MemoryFileSystem, type FileSystem } from '../../src/fs.js'
import { MemoryStateStore } from '../../src/state.js'
import { reconciliationScan } from '../../src/reconciliation.js'
import { revalidationPaths } from '../../src/scanner.js'
import { encodeText, sha256 } from '../../src/hash.js'

async function fixture(size: number) {
  const chunk = new Uint8Array(1024 * 1024),
    hash = createHash('sha256')
  for (let at = 0; at < size; at += chunk.length)
    hash.update(chunk.subarray(0, Math.min(chunk.length, size - at)))
  const sha = hash.digest('hex'),
    info = { path: 'unchanged.bin', size, mtime: 1 }
  const fs: FileSystem = new MemoryFileSystem(),
    state = new MemoryStateStore()
  let bytes = 0,
    fingerprints = 0
  fs.list = async function* () {
    yield info
  }
  fs.stat = async (path) => (path === info.path ? info : null)
  fs.fingerprint = async () => {
    fingerprints++
    return { sha, size, mtime: 1, generation: 'index' }
  }
  fs.openRead = async () => ({
    size,
    read: async (_at, length) => {
      bytes += length
      return new Uint8Array(length)
    },
    assertUnchanged: async () => {},
    close: async () => {},
  })
  await state.put({ ...info, wirePath: info.path, fileId: 'f', versionId: 'v', sha })
  await state.setCursor(1)
  return { fs, state, counts: () => ({ bytes, fingerprints }) }
}

it('admits an unchanged 32 MiB file alone per pass without exceeding its admitted size', async () => {
  const f = await fixture(32 * 1024 * 1024)
  for (let pass = 0; pass < 2; pass++) {
    const result = await reconciliationScan(
      f.fs,
      f.state,
      { excluded: () => false },
      1,
      undefined,
      undefined,
      false
    )
    expect(result.found.ops).toEqual([])
    expect(f.counts().bytes).toBe((pass + 1) * 32 * 1024 * 1024)
  }
})

it('reads selected bytes fresh on both ordinary passes despite an indexed hash and scan hint', async () => {
  const f = await fixture(1024)
  for (let pass = 0; pass < 2; pass++)
    await reconciliationScan(
      f.fs,
      f.state,
      { excluded: () => false },
      1,
      undefined,
      undefined,
      false
    )
  expect(f.counts()).toEqual({ bytes: 2048, fingerprints: 0 })
})

it('rotates within the byte budget and finds every same-stat edit within three passes', async () => {
  const fs: FileSystem = new MemoryFileSystem()
  const state = new MemoryStateStore()
  const old = encodeText('old'),
    next = encodeText('new'),
    sha = await sha256(old)
  for (let i = 0; i < 33; i++) {
    const path = `${i.toString().padStart(2, '0')}.bin`
    await fs.writeAtomic(path, old, 10)
    await state.put({ path, wirePath: path, fileId: path, versionId: 'v', sha, size: 3, mtime: 10 })
  }
  await state.setCursor(1)
  // A host's indexed hash can remain stale for a same-stat edit; selected reads
  // must bypass it as well as persisted scan hints.
  fs.fingerprint = async () => ({ sha, size: 3, mtime: 10, generation: 'cached' })
  let bytes = 0
  const read = fs.read.bind(fs)
  fs.read = async (path) => {
    const value = await read(path)
    bytes += value.length
    return value
  }
  const scan = () =>
    reconciliationScan(fs, state, { excluded: () => false }, 1, undefined, undefined, false)
  await scan()
  for (let i = 0; i < 33; i++)
    await fs.writeAtomic(`${i.toString().padStart(2, '0')}.bin`, next, 10)
  const detected = new Set<string>()
  for (let pass = 0; pass < 3; pass++) {
    bytes = 0
    const result = await scan()
    expect(bytes).toBeLessThanOrEqual(48)
    for (const op of result.found.ops) if (op.op === 'modify') detected.add(op.file_id)
  }
  expect(detected.size).toBe(33)
})

it('admits an oversized first file alone without starving the eligible next file', async () => {
  const state = new MemoryStateStore()
  const files = new Map([
    ['a.bin', { path: 'a.bin', size: 32 * 1024 * 1024, mtime: 1 }],
    ['b.bin', { path: 'b.bin', size: 3, mtime: 1 }],
  ])
  expect([
    ...(await revalidationPaths(files, state, { revalidate: 16, revalidateBytes: 3 })),
  ]).toEqual(['a.bin'])
  expect(await state.getMeta('content-sweep-after')).toBe('a.bin')
  expect([
    ...(await revalidationPaths(files, state, { revalidate: 16, revalidateBytes: 3 })),
  ]).toEqual(['b.bin'])
  expect([...(await revalidationPaths(files, state, { revalidate: 'all' }))]).toEqual([
    'a.bin',
    'b.bin',
  ])
})

it('finds a same-stat 2 MiB edit without streaming or a fresh host fingerprint', async () => {
  const fs: FileSystem = new MemoryFileSystem(),
    state = new MemoryStateStore()
  const old = new Uint8Array(2 * 1024 * 1024),
    next = old.slice()
  next[0] = 1
  const sha = await sha256(old)
  await fs.writeAtomic('large.bin', old, 10)
  await state.put({
    path: 'large.bin',
    wirePath: 'large.bin',
    fileId: 'f',
    versionId: 'v',
    sha,
    size: old.length,
    mtime: 10,
  })
  await state.setCursor(1)
  fs.fingerprint = async () => ({ sha, size: old.length, mtime: 10, generation: 'cached' })
  const scan = () =>
    reconciliationScan(fs, state, { excluded: () => false }, 1, undefined, undefined, false)
  await scan()
  await fs.writeAtomic('large.bin', next, 10)
  const result = await scan()
  expect(result.found.skipped).toEqual([])
  expect(result.found.ops).toMatchObject([{ op: 'modify', sha: await sha256(next) }])
})

it('closes a grown stream before reading bytes beyond its admitted size', async () => {
  const f = await fixture(1024)
  let bytes = 0,
    closed = 0
  f.fs.openRead = async () => ({
    size: 64 * 1024 * 1024,
    read: async (_at, length) => {
      bytes += length
      return new Uint8Array(length)
    },
    assertUnchanged: async () => {},
    close: async () => {
      closed++
    },
  })
  const result = await reconciliationScan(
    f.fs,
    f.state,
    { excluded: () => false },
    1,
    undefined,
    undefined,
    false
  )
  expect(bytes).toBe(0)
  expect(closed).toBe(1)
  expect(result.found.ops).toEqual([])
  expect(result.found.skipped).toMatchObject([{ path: 'unchanged.bin' }])
})
