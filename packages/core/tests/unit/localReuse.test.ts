import { expect, it, vi } from 'vitest'
import { bytesFor, localContentSource } from '../../src/apply.js'
import { EngineError } from '../../src/errors.js'
import { EAGER_READ_CAP, type FileSystem } from '../../src/fs.js'
import { encodeText, MemoryFileSystem, sha256, type VaultClient } from '../legacy/index.js'

it('downloads verified server bytes when the reuse candidate budget is exhausted', async () => {
  const fs = new MemoryFileSystem(),
    bytes = encodeText('wanted'),
    sha = await sha256(bytes)
  for (let i = 0; i < 40; i++) await fs.writeAtomic(`other-${i}.md`, encodeText('other!'), 1)
  await fs.writeAtomic('last.md', bytes, 1)
  const getBlob = vi.fn(async () => bytes)
  const local = new Map([
    [
      sha,
      {
        path: 'gone.md',
        wirePath: 'gone.md',
        fileId: 'f',
        versionId: 'v',
        sha,
        size: bytes.length,
        mtime: 1,
      },
    ],
  ])
  expect(await bytesFor({ getBlob }, fs, sha, local, sha256, bytes.length)).toEqual(bytes)
  expect(getBlob).toHaveBeenCalledOnce()
  // A new installation is a positive hint despite this pass's earlier miss.
  local.set(sha, { ...local.get(sha)!, path: 'last.md', wirePath: 'last.md', versionId: 'v2' })
  expect(await bytesFor({ getBlob }, fs, sha, local, sha256, bytes.length)).toEqual(bytes)
  expect(getBlob).toHaveBeenCalledOnce()
})

it.each([1, 1024 * 1024])(
  'bounds and memoizes fallback candidate proofs per pass (%s bytes)',
  async (size) => {
    const fs = new MemoryFileSystem(),
      bytes = new Uint8Array(size),
      sha = await sha256(bytes),
      local = new Map([
        [
          sha,
          {
            path: 'missing.md',
            wirePath: 'missing.md',
            fileId: 'f',
            versionId: 'v',
            sha,
            size,
            mtime: 1,
          },
        ],
      ])
    const other = new Uint8Array(size).fill(1)
    for (let i = 0; i < 100; i++) await fs.writeAtomic(`candidate-${i}.md`, other, 1)
    let reads = 0,
      readBytes = 0
    const read = fs.read.bind(fs)
    fs.read = async (path) => {
      const data = await read(path)
      reads++
      readBytes += data.length
      return data
    }
    expect(await localContentSource(fs, sha, local, sha256, size)).toBeNull()
    expect(reads).toBeLessThanOrEqual(32)
    expect(readBytes).toBeLessThanOrEqual(16 * 1024 * 1024)
    const before = reads
    expect(await localContentSource(fs, sha, local, sha256, size)).toBeNull()
    expect(reads).toBe(before)
    // A new pass may discover a copy created after the previous pass's miss.
    await fs.remove('candidate-0.md')
    await fs.writeAtomic('found.md', bytes, 2)
    const list = fs.list.bind(fs)
    fs.list = async function* () {
      yield (await fs.stat('found.md'))!
      for await (const info of list()) if (info.path !== 'found.md') yield info
    }
    const source = await localContentSource(fs, sha, new Map(local), sha256, size)
    expect(source).not.toBeNull()
    await source?.close()
  }
)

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

it('reads a copy once to reuse it, and looks further when it is not what the ledger says', async () => {
  const fs: FileSystem = new MemoryFileSystem()
  const bytes = encodeText('the same bytes'),
    sha = await sha256(bytes)
  const opened: string[] = []
  fs.openRead = async (path) => {
    opened.push(path)
    const now = await fs.read(path)
    return {
      size: now.length,
      read: async (at, length) => now.slice(at, at + length),
      assertUnchanged: async () => {},
      close: async () => {},
    }
  }
  const entry = {
    path: 'a.md',
    wirePath: 'a.md',
    fileId: 'a',
    versionId: 'v',
    sha,
    size: bytes.length,
    mtime: 1,
  }
  const getBlob = async (): Promise<Uint8Array> => {
    throw new Error('downloaded what is on the disk')
  }
  const take = () => bytesFor({ getBlob }, fs, sha, new Map([[sha, entry]]), sha256, bytes.length)
  await fs.writeAtomic('a.md', bytes, 1)
  expect(await take()).toEqual(bytes)
  expect(opened).toEqual(['a.md'])

  // Other bytes of the same size and time under the ledger's path; the right ones elsewhere.
  await fs.writeAtomic('a.md', encodeText('not those here'), 1)
  await fs.writeAtomic('moved.md', bytes, 1)
  opened.length = 0
  expect(await take()).toEqual(bytes)
  expect(opened).toEqual(['a.md', 'moved.md'])

  // The file the ledger names is gone, as after a rename nothing has synced yet.
  await fs.remove('a.md')
  opened.length = 0
  expect(await take()).toEqual(bytes)
  expect(opened).toEqual(['moved.md'])
})

it('never opens a local copy without a limit where the host may read it whole', async () => {
  const fs: FileSystem = new MemoryFileSystem()
  const bytes = encodeText('wanted bytes'),
    sha = await sha256(bytes)
  await fs.writeAtomic('Known.md', bytes, 1)
  let size = bytes.length
  const stat = fs.stat.bind(fs)
  fs.stat = async (path) => {
    const info = await stat(path)
    return info && { ...info, size }
  }
  fs.boundedReadAvailable = async () => false
  const limits: Array<number | undefined> = []
  fs.openRead = async (path, _expected, maxBytes) => {
    limits.push(maxBytes)
    const now = await fs.read(path)
    return {
      size: now.length,
      read: async (at, length) => now.slice(at, at + length),
      assertUnchanged: async () => {},
      close: async () => {},
    }
  }
  const getBlob = vi.fn(async () => bytes)
  const take = (wanted?: number) => {
    const entry = {
      path: 'Known.md',
      wirePath: 'Known.md',
      fileId: 'f',
      versionId: 'v',
      sha,
      size,
      mtime: 1,
    }
    return bytesFor({ getBlob }, fs, sha, new Map([[sha, entry]]), sha256, wanted)
  }
  for (const wanted of [size, undefined]) {
    limits.length = 0
    expect(await take(wanted)).toEqual(bytes)
    expect(limits.length).toBeGreaterThan(0)
    expect(limits.every((limit) => limit === bytes.length)).toBe(true)
  }
  expect(getBlob).not.toHaveBeenCalled()

  // More than such a host may hold at once: it is not opened at all.
  size = EAGER_READ_CAP + 1
  limits.length = 0
  expect(await take(size)).toEqual(bytes)
  expect(limits).toEqual([])
  expect(getBlob).toHaveBeenCalledOnce()
})

const native = (code: string) => (): Error => Object.assign(new Error(code), { code })
it.each([
  ['EIO', native('EIO')],
  ['ENOENT', native('ENOENT')],
  ['a save under the read', () => new EngineError('conflict', 'changed under the read')],
] as const)('downloads when the likely copy opens and then fails with %s', async (_name, fail) => {
  const bytes = encodeText('remote bytes'),
    sha = await sha256(bytes)
  for (const wanted of [bytes.length, undefined])
    // The copy the ledger names, and one only found by looking through the disk.
    for (const path of ['Known.md', 'Elsewhere.md']) {
      const fs: FileSystem = new MemoryFileSystem()
      await fs.writeAtomic(path, bytes, 1)
      let closed = 0,
        opened = 0
      fs.openRead = async () => {
        opened++
        return {
          size: bytes.length,
          read: async () => {
            throw fail()
          },
          assertUnchanged: async () => {},
          close: async () => {
            closed++
          },
        }
      }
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
      expect(await bytesFor({ getBlob }, fs, sha, new Map([[sha, entry]]), sha256, wanted)).toEqual(
        bytes
      )
      expect(getBlob).toHaveBeenCalledOnce()
      expect(opened).toBeGreaterThan(0)
      expect(closed).toBeGreaterThanOrEqual(opened)
    }
})

it.each([
  ['a lost claim', 'lost'],
  ['a stop', 'offline'],
] as const)('does not download after %s ends the read of the likely copy', async (_name, code) => {
  const fs: FileSystem = new MemoryFileSystem()
  const bytes = encodeText('remote bytes'),
    sha = await sha256(bytes)
  await fs.writeAtomic('Known.md', bytes, 1)
  const stop = new AbortController()
  fs.openRead = async () => ({
    size: bytes.length,
    read: async () => {
      if (code === 'lost') throw new EngineError('lost', 'claim revoked')
      stop.abort()
      throw native('EIO')()
    },
    assertUnchanged: async () => {},
    close: async () => {},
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
  await expect(
    bytesFor({ getBlob }, fs, sha, new Map([[sha, entry]]), sha256, bytes.length, stop.signal)
  ).rejects.toMatchObject({ code })
  expect(getBlob).not.toHaveBeenCalled()
})

it('reads a found copy that has changed since only once when its bytes are asked for again', async () => {
  const fs: FileSystem = new MemoryFileSystem()
  const bytes = encodeText('the same bytes'),
    sha = await sha256(bytes)
  const opened: string[] = []
  fs.openRead = async (path) => {
    opened.push(path)
    const now = await fs.read(path)
    return {
      size: now.length,
      read: async (at, length) => now.slice(at, at + length),
      assertUnchanged: async () => {},
      close: async () => {},
    }
  }
  const entry = {
    path: 'a.md',
    wirePath: 'a.md',
    fileId: 'a',
    versionId: 'v',
    sha,
    size: bytes.length,
    mtime: 1,
  }
  const getBlob = vi.fn(async () => bytes)
  const take = () => bytesFor({ getBlob }, fs, sha, new Map([[sha, entry]]), sha256, bytes.length)
  await fs.writeAtomic('moved.md', bytes, 1)
  expect(await take()).toEqual(bytes)
  expect(getBlob).not.toHaveBeenCalled()

  await fs.writeAtomic('moved.md', encodeText('not those here'), 2)
  opened.length = 0
  expect(await take()).toEqual(bytes)
  expect(opened).toEqual(['moved.md'])
  expect(getBlob).toHaveBeenCalledOnce()
})
