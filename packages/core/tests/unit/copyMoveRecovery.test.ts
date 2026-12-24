import { expect, it } from 'vitest'
import { noteCopyMove, recoverCopyMoves } from '../../src/conflictCopy.js'
import { FileRetries, fileErrors } from '../../src/fileRetry.js'
import { MemoryFileSystem, MemoryStateStore, type StateEntry } from '../../src/index.js'

const entry = (name: string): StateEntry => ({
  path: `${name}/N.md`,
  wirePath: `${name}/N.md`,
  fileId: name,
  versionId: `${name}-1`,
  sha: 'a'.repeat(64),
  size: 1,
  mtime: 1,
})
const copyOf = (name: string) => `${name}/N (Conflicted copy).md`

/** Files moved to their copies, none of the moves settled; the folders in `closed` do not open. */
async function moved(...names: string[]) {
  const disk = new MemoryFileSystem()
  const state = new MemoryStateStore()
  const closed = new Set<string>()
  const stat = disk.stat.bind(disk)
  disk.stat = async (path) => {
    if (closed.has(path.split('/')[0]!))
      throw Object.assign(new Error('closed'), { code: 'EACCES' })
    return stat(path)
  }
  for (const name of names) {
    await state.put(entry(name))
    await disk.writeAtomic(copyOf(name), new Uint8Array([1]), 1)
    await noteCopyMove(state, entry(name), copyOf(name))
  }
  let now = 0
  const retries = new FileRetries(
    state,
    () => now,
    () => {}
  )
  const recover = async () => {
    await retries.load()
    await recoverCopyMoves(fileErrors(disk), state, retries, () => {})
  }
  return { disk, state, closed, retries, recover, later: () => (now += 3_600_000) }
}

it('finishes the copies it can look at, and leaves both names of the others alone', async () => {
  const { state, closed, retries, recover, later } = await moved('A', 'B', 'C')
  closed.add('B')
  for (let round = 0; round < 4; round++) {
    await recover()
    expect(await state.get('A/N.md')).toBeNull()
    expect(await state.get('C/N.md')).toBeNull()
    expect((await state.get('B/N.md'))?.fileId).toBe('B')
    later()
    for (const path of ['B/N.md', copyOf('B')]) expect(retries.ready(path, 'scan')).toBe(false)
    for (const path of ['A/N.md', copyOf('A')]) expect(retries.ready(path, 'scan')).toBe(true)
  }
  closed.clear()
  await recover()
  expect(await state.get('B/N.md')).toBeNull()
  expect(retries.list()).toEqual([])
  expect(await state.metadataKeys('conflict-copy-move')).toEqual([])
})

it('finishes a copy in a store that cannot list its metadata, and holds one it cannot', async () => {
  const { state, closed, retries, recover } = await moved('A', 'B')
  Object.defineProperty(state, 'metadataKeys', { value: undefined })
  closed.add('B')
  await recover()
  expect(await state.get('A/N.md')).toBeNull()
  expect((await state.get('B/N.md'))?.fileId).toBe('B')
  for (const path of ['B/N.md', copyOf('B')]) expect(retries.ready(path, 'scan')).toBe(false)
  closed.clear()
  await recover()
  expect(await state.get('B/N.md')).toBeNull()
  for (const path of ['B/N.md', copyOf('B')]) expect(retries.ready(path, 'scan')).toBe(true)
})

it('waits on, without a failure, for a file that is at neither name', async () => {
  const { disk, state, retries, recover, later } = await moved('A')
  await disk.remove(copyOf('A'))
  for (let round = 0; round < 4; round++) {
    await recover()
    expect((await state.get('A/N.md'))?.fileId).toBe('A')
    for (const phase of ['scan', 'pull', 'push', 'recovery'] as const)
      for (const path of ['A/N.md', copyOf('A')]) expect(retries.ready(path, phase)).toBe(false)
    expect(retries.list().map((row) => row.path)).toEqual(['A/N.md', copyOf('A')])
    // A retry the person asks for looks again, and is no answer from the disk.
    await retries.retryNow()
    expect(retries.ready('A/N.md', 'scan')).toBe(false)
    later()
  }
  // Put back where it was, it keeps its entry.
  await disk.writeAtomic('A/N.md', new Uint8Array([1]), 1)
  await recover()
  expect((await state.get('A/N.md'))?.fileId).toBe('A')
  expect(retries.ready('A/N.md', 'scan')).toBe(true)
  expect(retries.list()).toEqual([])
  expect(await state.metadataKeys('conflict-copy-move')).toEqual([])
})

it('holds both names from before the move is on record', async () => {
  const state = new MemoryStateStore()
  const retries = new FileRetries(
    state,
    () => 0,
    () => {}
  )
  const { setMeta } = state
  state.setMeta = async (key, value) => {
    for (const path of ['A/N.md', copyOf('A')]) expect(retries.ready(path, 'scan')).toBe(false)
    await setMeta.call(state, key, value)
  }
  await noteCopyMove(state, entry('A'), copyOf('A'), retries)
  expect(await state.metadataKeys('conflict-copy-move:')).toHaveLength(1)
})

it('does not take a broken database for a file that cannot be read', async () => {
  const { state, recover } = await moved('A')
  state.byFileId = async () => {
    throw new Error('database gone')
  }
  await expect(recover()).rejects.toThrow('database gone')
})
