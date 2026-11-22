import { expect, it } from 'vitest'
import { createHash } from 'node:crypto'
import { MemoryFileSystem, type FileSystem } from '../../src/fs.js'
import { MemoryStateStore } from '../../src/state.js'
import { reconciliationScan } from '../../src/reconciliation.js'
import { revalidationPaths } from '../../src/scanner.js'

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

it('keeps two ordinary passes over an unchanged 32 MiB file at zero physical bytes', async () => {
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
    expect(f.counts().bytes).toBe(0)
  }
})

it('uses the indexed fingerprint once and its scan hint on the next selected ordinary pass', async () => {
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
  expect(f.counts()).toEqual({ bytes: 0, fingerprints: 1 })
})

it('skips an oversized first file without starving eligible files or bypassing the budget', async () => {
  const state = new MemoryStateStore()
  const files = new Map([
    ['a.bin', { path: 'a.bin', size: 32 * 1024 * 1024, mtime: 1 }],
    ['b.bin', { path: 'b.bin', size: 3, mtime: 1 }],
  ])
  expect([
    ...(await revalidationPaths(files, state, { revalidate: 16, revalidateBytes: 3 })),
  ]).toEqual(['b.bin'])
  expect(await state.getMeta('content-sweep-after')).toBe('b.bin')
  expect([...(await revalidationPaths(files, state, { revalidate: 'all' }))]).toEqual([
    'a.bin',
    'b.bin',
  ])
})
