import { expect, it, vi } from 'vitest'
import { bytesFor, localContentSource } from '../../src/apply.js'
import { EngineError } from '../../src/errors.js'
import type { FileSystem } from '../../src/fs.js'
import { encodeText, MemoryFileSystem, sha256, type VaultClient } from '../legacy/index.js'

it('hashes local bytes even when the stat before reading matched the ledger', async () => {
  const fs = new MemoryFileSystem()
  const original = encodeText('original'),
    changed = encodeText('changed!')
  const sha = await sha256(original)
  await fs.writeAtomic('Original.md', original, 1)
  const entry = {
    path: 'Original.md',
    wirePath: 'Original.md',
    fileId: 'f',
    versionId: 'v',
    sha,
    size: original.length,
    mtime: 1,
  }
  const read = fs.read.bind(fs)
  fs.read = async (path) => {
    await fs.writeAtomic(path, changed, 2)
    return read(path)
  }
  let fetched = 0
  const client = {
    getBlob: async () => {
      fetched++
      return original
    },
  } as unknown as VaultClient
  expect(await bytesFor(client, fs, sha, new Map([[sha, entry]]), sha256)).toEqual(original)
  expect(fetched).toBe(1)
})

it('reuses verified bytes moved away from their ledger path without a download', async () => {
  const fs = new MemoryFileSystem()
  const bytes = encodeText('moved while offline'),
    sha = await sha256(bytes)
  await fs.writeAtomic('Moved.md', bytes, 2)
  const entry = {
    path: 'Original.md',
    wirePath: 'Original.md',
    fileId: 'f',
    versionId: 'v',
    sha,
    size: bytes.length,
    mtime: 1,
  }
  const getBlob = vi.fn(async () => {
    throw new Error('unnecessary download')
  })
  const client = { getBlob } as unknown as VaultClient
  expect(await bytesFor(client, fs, sha, new Map([[sha, entry]]), sha256, bytes.length)).toEqual(
    bytes
  )
  expect(getBlob).not.toHaveBeenCalled()
})

it.each([
  ['read', 'EACCES'],
  ['read', 'ENOENT'],
  ['stat', 'EACCES'],
] as const)('downloads when an unrelated candidate %s fails with %s', async (operation, code) => {
  const fs = new MemoryFileSystem()
  const bytes = encodeText('remote bytes'),
    sha = await sha256(bytes)
  await fs.writeAtomic('Broken.md', encodeText('wrong! bytes'), 1)
  const entry = {
    path: 'Missing.md',
    wirePath: 'Missing.md',
    fileId: 'f',
    versionId: 'v',
    sha,
    size: bytes.length,
    mtime: 1,
  }
  if (operation === 'read') {
    const read = fs.read.bind(fs)
    fs.read = async (path) => {
      if (path === 'Broken.md') throw Object.assign(new Error(code), { code })
      return read(path)
    }
  } else {
    const stat = fs.stat.bind(fs)
    fs.stat = async (path) => {
      if (path === 'Broken.md') throw Object.assign(new Error(code), { code })
      return stat(path)
    }
  }
  const getBlob = vi.fn(async () => bytes)
  const client = { getBlob } as unknown as VaultClient
  expect(await bytesFor(client, fs, sha, new Map([[sha, entry]]), sha256, bytes.length)).toEqual(
    bytes
  )
  expect(getBlob).toHaveBeenCalledOnce()
})

it('propagates lost claim while fingerprinting a local candidate', async () => {
  const fs: FileSystem = new MemoryFileSystem()
  const bytes = encodeText('remote bytes'),
    sha = await sha256(bytes)
  await fs.writeAtomic('Broken.md', bytes, 1)
  fs.openRead = async () => {
    throw new EngineError('lost', 'claim revoked')
  }
  const entry = {
    path: 'Broken.md',
    wirePath: 'Broken.md',
    fileId: 'f',
    versionId: 'v',
    sha,
    size: bytes.length,
    mtime: 1,
  }
  await expect(
    localContentSource(fs, sha, new Map([[sha, entry]]), sha256, bytes.length)
  ).rejects.toMatchObject({ code: 'lost' })
})

it('propagates cancellation during a candidate read', async () => {
  const fs: FileSystem = new MemoryFileSystem()
  const bytes = encodeText('remote bytes'),
    sha = await sha256(bytes)
  await fs.writeAtomic('Broken.md', bytes, 1)
  const stop = new AbortController()
  fs.openRead = async () => {
    stop.abort()
    throw Object.assign(new Error('read interrupted'), { code: 'EACCES' })
  }
  const entry = {
    path: 'Broken.md',
    wirePath: 'Broken.md',
    fileId: 'f',
    versionId: 'v',
    sha,
    size: bytes.length,
    mtime: 1,
  }
  await expect(
    localContentSource(fs, sha, new Map([[sha, entry]]), sha256, bytes.length, stop.signal)
  ).rejects.toMatchObject({ code: 'offline' })
})

it('does not retry a known local source after losing the claim', async () => {
  const fs = new MemoryFileSystem()
  const bytes = encodeText('remote bytes'),
    sha = await sha256(bytes)
  await fs.writeAtomic('Known.md', bytes, 1)
  fs.read = vi.fn(async () => {
    throw new EngineError('lost', 'claim revoked')
  })
  const entry = {
    path: 'Known.md',
    wirePath: 'Known.md',
    fileId: 'f',
    versionId: 'v',
    sha,
    size: bytes.length,
    mtime: 1,
  }
  const getBlob = vi.fn(async () => bytes)
  const client = { getBlob } as unknown as VaultClient
  await expect(bytesFor(client, fs, sha, new Map([[sha, entry]]), sha256)).rejects.toMatchObject({
    code: 'lost',
  })
  expect(fs.read).toHaveBeenCalledTimes(1)
  expect(getBlob).not.toHaveBeenCalled()
})
