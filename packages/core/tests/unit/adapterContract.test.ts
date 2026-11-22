import { expect, it } from 'vitest'
import {
  MemoryFileSystem,
  freshFingerprintFile,
  sweepFingerprintFile,
  type FileSystem,
} from '../../src/fs.js'
import { MemoryStateStore } from '../../src/state.js'
import { sha256 } from '../../src/hash.js'
import { reconciliationScan } from '../../src/reconciliation.js'
import { pullFingerprintFile } from '../../src/fs.js'
import { scan } from '../../src/scanner.js'

it('retained unauthenticated additive replay does exactly its 70 metadata stats, then resumes sweeping', async () => {
  const fs: FileSystem = new MemoryFileSystem(),
    state = new MemoryStateStore()
  const bytes = new Uint8Array([1]),
    sha = await sha256(bytes)
  for (let i = 0; i < 70; i++) {
    const path = `${i}.bin`
    await fs.writeAtomic(path, bytes, 1)
    await state.put({ path, wirePath: path, fileId: path, versionId: 'v', sha, size: 1, mtime: 1 })
  }
  let stats = 0,
    opens = 0
  const stat = fs.stat.bind(fs),
    list = fs.list.bind(fs)
  fs.stat = async (path) => {
    stats++
    return stat(path)
  }
  fs.list = async function* () {
    for await (const info of list()) yield (await fs.stat(info.path))!
  }
  fs.openRead = async () => {
    opens++
    return {
      size: 1,
      read: async () => bytes,
      assertUnchanged: async () => {},
      close: async () => {},
    }
  }
  await state.setJournal({
    batchId: 'b',
    idempotencyKey: 'retained',
    startedAt: '2000-01-01T00:00:00Z',
    ops: [{ op: 'create', path: 'pending.bin', sha, size: 1, mtime: 1 }],
  })
  await reconciliationScan(fs, state, { excluded: () => false }, 0, undefined, undefined, false)
  expect(stats).toBe(70)
  expect(opens).toBe(0)
  expect(await state.getJournal()).not.toBeNull()
  await state.setJournal(null)
  await reconciliationScan(fs, state, { excluded: () => false }, 0, undefined, undefined, false)
  expect(opens).toBe(16)
})

it('admits one eager 20 MiB sweep per pass and forwards its exact open limit', async () => {
  const fs: FileSystem = new MemoryFileSystem(),
    state = new MemoryStateStore()
  const size = 20 * 1024 * 1024,
    sha = await sha256(new Uint8Array(size))
  fs.list = async function* () {
    for (const path of ['a.bin', 'b.bin']) yield { path, size, mtime: 1 }
  }
  fs.stat = async (path) => ({ path, size, mtime: 1 })
  for (const path of ['a.bin', 'b.bin'])
    await state.put({ path, wirePath: path, fileId: path, versionId: 'v', size, mtime: 1, sha })
  let opens = 0,
    bytes = 0
  fs.boundedReadAvailable = async () => false
  fs.openRead = async (_path, _expected, limit) => {
    expect(limit).toBe(20 * 1024 * 1024)
    opens++
    return {
      size: limit!,
      read: async (_at, length) => {
        bytes += length
        return new Uint8Array(length)
      },
      assertUnchanged: async () => {},
      close: async () => {},
    }
  }
  for (let pass = 0; pass < 2; pass++) {
    expect((await scan(fs, state, { excluded: () => false }, { revalidate: 16 })).ops).toEqual([])
    expect(opens).toBe(pass + 1)
    expect(await state.getMeta('content-sweep-after')).toBe(pass === 0 ? 'a.bin' : 'b.bin')
  }
  expect(opens).toBe(2)
  expect(bytes).toBe(40 * 1024 * 1024)
})

it.each(['open', 'buffered'] as const)(
  'refuses eager proofs and sweeps above 64 MiB before reading (%s)',
  async (mode) => {
    const fs: FileSystem = new MemoryFileSystem(),
      size = 64 * 1024 * 1024 + 1
    fs.stat = async (path) => ({ path, size, mtime: 1 })
    fs.boundedReadAvailable = async () => false
    let opens = 0,
      reads = 0
    fs.read = async () => {
      reads++
      throw new Error('over-cap read forbidden')
    }
    if (mode === 'open')
      fs.openRead = async () => {
        opens++
        throw new Error('over-cap open forbidden')
      }
    await expect(freshFingerprintFile(fs, 'large.bin', sha256)).rejects.toThrow('eager read cap')
    await expect(sweepFingerprintFile(fs, 'large.bin', size, sha256)).rejects.toThrow(
      'eager read cap'
    )
    expect(opens).toBe(0)
    expect(reads).toBe(0)
  }
)

it.each(['open', 'buffered'] as const)(
  'freshly verifies eager recovery bytes above 1 MiB (%s)',
  async (mode) => {
    const fs: FileSystem = new MemoryFileSystem(),
      bytes = new Uint8Array(1048589).fill(7)
    await fs.writeAtomic('unsent.bin', bytes, 1)
    fs.boundedReadAvailable = async () => false
    fs.fingerprint = async () => {
      throw new Error('cached proof forbidden')
    }
    if (mode === 'open')
      fs.openRead = async (_path, _expected, limit) => {
        expect(limit).toBe(bytes.length)
        return {
          size: bytes.length,
          read: async (at, length) => bytes.slice(at, at + length),
          assertUnchanged: async () => {},
          close: async () => {},
        }
      }
    expect(await freshFingerprintFile(fs, 'unsent.bin', sha256)).toEqual({
      size: bytes.length,
      sha: await sha256(bytes),
    })
  }
)

it('accepts a portable installation attestation only with unchanged epoch and no observed event', async () => {
  const fs: FileSystem = new MemoryFileSystem(),
    sha = 'a'.repeat(64),
    size = 20 * 1024 * 1024
  const receipt = { sha, size, mtime: 10, epoch: 1 }
  let epoch = 1,
    event = false,
    active = true,
    mtime = 10,
    reads = 0
  fs.stat = async (path) => ({ path, size, mtime })
  fs.read = async () => {
    reads++
    throw new Error('physical attestation read forbidden')
  }
  fs.verifiedInstallation = async (path, expected) => {
    const info = await fs.stat(path)
    return (
      active &&
      !event &&
      epoch === receipt.epoch &&
      info?.mtime === receipt.mtime &&
      info.size === receipt.size &&
      expected.sha === receipt.sha &&
      expected.size === receipt.size
    )
  }
  expect(await pullFingerprintFile(fs, 'large.bin', { sha, size }, sha256)).toEqual({ sha, size })
  expect(reads).toBe(0)
  epoch++
  expect(await fs.verifiedInstallation('large.bin', { sha, size })).toBe(false)
  epoch = 1
  event = true
  expect(await fs.verifiedInstallation('large.bin', { sha, size })).toBe(false)
  event = false
  mtime++
  expect(await fs.verifiedInstallation('large.bin', { sha, size })).toBe(false)
  mtime = 10
  active = false
  expect(await fs.verifiedInstallation('large.bin', { sha, size })).toBe(false)
  expect(reads).toBe(0)
})
