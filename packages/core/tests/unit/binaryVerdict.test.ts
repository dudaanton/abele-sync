import { SimScheduler } from '../sim/scheduler.js'
import { MemoryStreamingFS } from '../sim/streamingMemoryFs.js'
import { expect, it } from 'vitest'
import { keepCopy } from '../../src/conflictCopy.js'
import { MemoryFileSystem } from '../../src/fs.js'
import { sha256 } from '../../src/hash.js'
import { recoverPendingPullWrites } from '../../src/pullRecovery.js'
import { MemoryStateStore } from '../../src/state.js'

it.fails('BUG: recreates a copy removed while move recovery downloads the winner', async () => {
  const fs = new MemoryFileSystem()
  const state = new MemoryStateStore()
  const edit = new Uint8Array([1, 2])
  const winner = new Uint8Array([3, 4])
  const base = {
    fileId: 'file',
    versionId: 'old',
    path: 'old.bin',
    wirePath: 'old.bin',
    sha: await sha256(new Uint8Array([0])),
    size: 1,
    mtime: 1,
  }
  const path = 'new.bin'
  await state.put(base)
  await fs.writeAtomic(base.path, new Uint8Array([0]), base.mtime)
  const sourceIdentity = await fs.fileIdentity(base.path)
  await fs.move(base.path, path)
  fs.editInPlace(path, edit, 3)
  const source = {
    path,
    label: '',
    content: { sha: await sha256(edit), size: edit.length, mtime: 3 },
  }
  const copy = await keepCopy({ includes: () => true }, fs, undefined, source, {
    state,
    authorize: async () => true,
  })
  await state.setMeta(
    'pull-write:file',
    JSON.stringify({
      fileId: 'file',
      versionId: 'new',
      target: path,
      wirePath: path,
      from: base.path,
      sourceIdentity,
      sha: await sha256(winner),
      size: winner.length,
      mtime: 4,
      base,
    })
  )
  await recoverPendingPullWrites(fs, state, ['file'], {
    getBlob: async () => {
      await fs.remove(copy)
      return winner
    },
  })
  expect(await fs.read(copy)).toEqual(edit)
  expect(await fs.read(path)).toEqual(winner)
  expect(await state.getMeta('pull-write:file')).toBeNull()
})

it('reuses the verified recovery copy after an earlier collision disappears', async () => {
  const fs = new MemoryFileSystem()
  const state = new MemoryStateStore()
  const path = 'file.bin'
  const edit = new Uint8Array([1, 2])
  const sha = await sha256(edit)
  const collision = `file (Conflicted copy ${sha.slice(0, 16)}).bin`
  const copy = `file (Conflicted copy ${sha.slice(0, 16)} 1).bin`
  await fs.writeAtomic(path, edit, 3)
  await fs.writeAtomic(collision, new Uint8Array([3, 4]), 1)
  const source = { path, label: '', content: { sha, size: edit.length, mtime: 3 } }
  expect(
    await keepCopy({ includes: () => true }, fs, undefined, source, {
      state,
      authorize: async () => true,
    })
  ).toBe(copy)
  await fs.remove(collision)
  expect(
    await keepCopy({ includes: () => true }, fs, undefined, source, {
      state,
      authorize: async () => true,
    })
  ).toBe(copy)
  expect(await fs.stat(collision)).toBeNull()
  expect(await fs.read(copy)).toEqual(edit)
})

it('preserves an edit larger than the text limit on an eager-reading host', async () => {
  const fs = new MemoryStreamingFS(new SimScheduler(1))
  const edit = new Uint8Array(4 * 1024 * 1024).fill(7)
  await fs.writeAtomic('file.bin', edit, 3)
  const open = fs.openRead.bind(fs)
  const host = Object.assign(fs, {
    boundedReadAvailable: async () => false,
    openRead: async (path: string, _expected?: unknown, maxBytes?: number) => {
      if (maxBytes === undefined || edit.length > maxBytes) throw new Error('read limit exceeded')
      return open(path)
    },
  })
  const sha = await sha256(edit)
  const copy = await keepCopy(
    { includes: () => true },
    host,
    undefined,
    {
      path: 'file.bin',
      label: '',
      content: { sha, size: edit.length, mtime: 3 },
    },
    { state: new MemoryStateStore(), authorize: async () => true }
  )
  expect(await sha256(await fs.read(copy))).toBe(sha)
})
