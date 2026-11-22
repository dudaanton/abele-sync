import { expect, it } from 'vitest'
import { MemoryFileSystem, MemoryStateStore, encodeText, scan, sha256 } from '../../src/index.js'
import type { FileSystem } from '../../src/fs.js'

it('holds an above-cap numeric sweep before eager open when bounded reads are unavailable', async () => {
  const fs: FileSystem = new MemoryFileSystem(),
    state = new MemoryStateStore()
  const info = { path: 'large.bin', size: 64 * 1024 * 1024 + 1, mtime: 10 },
    sha = 'a'.repeat(64)
  fs.list = async function* () {
    yield info
  }
  fs.stat = async () => info
  let availability = 0,
    opens = 0
  fs.boundedReadAvailable = async () => {
    availability++
    return false
  }
  fs.openRead = async () => {
    opens++
    throw new Error('eager whole-file fallback forbidden')
  }
  await state.put({ ...info, wirePath: info.path, fileId: 'f', versionId: 'v', sha })
  const found = await scan(fs, state, { excluded: () => false }, { revalidate: 16 })
  expect(availability).toBe(1)
  expect(opens).toBe(0)
  expect(found.ops).toEqual([])
  expect(found.skipped).toMatchObject([{ path: info.path }])
  expect(await state.get(info.path)).toMatchObject({ sha })
  expect(await state.getMeta('content-sweep-after')).toBe(info.path)
})

it('detects a same-stat rewrite within a bounded rolling sweep across restarts', async () => {
  const fs = new MemoryFileSystem()
  const state = new MemoryStateStore()
  for (let i = 0; i < 5; i++) {
    const path = `${i}.md`
    await fs.writeAtomic(path, encodeText('old'), 10)
    await state.put({
      path,
      wirePath: path,
      fileId: path,
      versionId: 'v1',
      sha: await sha256(encodeText('old')),
      size: 3,
      mtime: 10,
    })
  }
  await fs.writeAtomic('4.md', encodeText('new'), 10)
  let detected = false
  for (let pass = 0; pass < 5; pass++) {
    let reads = 0
    const found = await scan(
      fs,
      state,
      { excluded: () => false },
      {
        revalidate: 1,
        hash: async (bytes) => {
          reads++
          return sha256(bytes)
        },
      }
    )
    expect(reads).toBe(1)
    detected ||= found.ops.some((op) => op.op === 'modify' && op.file_id === '4.md')
  }
  expect(detected).toBe(true)
})

it('caps sweep work on a thousand-file vault and admits one oversized file alone within the byte budget exception', async () => {
  const fs = new MemoryFileSystem()
  const state = new MemoryStateStore()
  const sha = await sha256(encodeText('old'))
  for (let i = 0; i < 1000; i++) {
    const path = `${String(i).padStart(4, '0')}.bin`
    await fs.writeAtomic(path, encodeText('old'), 10)
    await state.put({
      path,
      wirePath: path,
      fileId: path,
      versionId: 'v1',
      sha,
      size: 3,
      mtime: 10,
    })
  }
  let reads = 0
  const hash = async (bytes: Uint8Array) => {
    reads++
    return sha256(bytes)
  }
  await scan(fs, state, { excluded: () => false }, { revalidate: 16, hash })
  expect(reads).toBe(16)
  expect(await state.getMeta('content-sweep-after')).toBe('0015.bin')
  reads = 0
  await scan(fs, state, { excluded: () => false }, { revalidate: 16, revalidateBytes: 2, hash })
  // One oversized candidate is admitted alone to guarantee eventual coverage.
  expect(reads).toBe(1)
  expect(await state.getMeta('content-sweep-after')).toBe('0016.bin')
  reads = 0
  await scan(fs, state, { excluded: () => false }, { revalidate: 'all', hash, readOnly: true })
  expect(reads).toBe(1000)
  expect(await state.getMeta('content-sweep-after')).toBe('0016.bin')
})
