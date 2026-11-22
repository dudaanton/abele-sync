import { expect, it } from 'vitest'
import {
  EAGER_READ_CAP,
  freshFingerprintFile,
  MemoryFileSystem,
  type FileSystem,
} from '../../src/fs.js'
import { MAX_CHUNK_BYTES } from '../../src/streaming.js'
import { sha256, encodeText } from '../../src/hash.js'
import { MemoryStateStore } from '../../src/state.js'
import { scan } from '../../src/scanner.js'

it('refuses an above-cap buffered proof before reading or consulting a cached fingerprint', async () => {
  const fs: FileSystem = new MemoryFileSystem()
  fs.stat = async () => ({ path: 'large.bin', size: EAGER_READ_CAP + 1, mtime: 1 })
  fs.read = async () => {
    throw new Error('unbounded read')
  }
  fs.fingerprint = async () => {
    throw new Error('cached fingerprint')
  }
  await expect(freshFingerprintFile(fs, 'large.bin', sha256)).rejects.toThrow('eager read cap')
})

it('streams and closes a large physical proof without a cached fingerprint', async () => {
  const fs: FileSystem = new MemoryFileSystem()
  const bytes = new Uint8Array(MAX_CHUNK_BYTES + 1).fill(7)
  let closed = false,
    largest = 0
  fs.fingerprint = async () => {
    throw new Error('cached fingerprint')
  }
  fs.read = async () => {
    throw new Error('whole read')
  }
  fs.openRead = async () => ({
    size: bytes.length,
    read: async (at, length) => {
      largest = Math.max(largest, length)
      return bytes.slice(at, at + length)
    },
    assertUnchanged: async () => {},
    close: async () => {
      closed = true
    },
  })
  expect(await freshFingerprintFile(fs, 'large.bin', sha256)).toEqual({
    size: bytes.length,
    sha: await sha256(bytes),
  })
  expect(largest).toBeLessThanOrEqual(MAX_CHUNK_BYTES)
  expect(closed).toBe(true)
})

it('full recovery scans verify current bytes even when the host index claims equality', async () => {
  const fs: FileSystem = new MemoryFileSystem(),
    state = new MemoryStateStore()
  const old = await sha256(encodeText('unsent'))
  await fs.writeAtomic('unsent.bin', encodeText('other!'), 1)
  await state.put({
    path: 'unsent.bin',
    wirePath: 'unsent.bin',
    fileId: 'f',
    versionId: 'v',
    sha: old,
    size: 6,
    mtime: 1,
  })
  fs.fingerprint = async () => ({ sha: old, size: 6, mtime: 1, generation: 'stale' })
  const result = await scan(fs, state, { excluded: () => false }, { revalidate: 'all' })
  expect(result.ops).toContainEqual(
    expect.objectContaining({ op: 'modify', sha: await sha256(encodeText('other!')) })
  )
})
