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
  return { state, closed, retries, recover, later: () => (now += 3_600_000) }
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

it('finishes a copy filed under the one key earlier builds had', async () => {
  const { state, recover } = await moved('A')
  const key = 'conflict-copy-move:A'
  await state.setMeta('conflict-copy-move', (await state.getMeta(key))!)
  await state.setMeta(key, null)
  await recover()
  expect(await state.get('A/N.md')).toBeNull()
  expect(await state.metadataKeys('conflict-copy-move')).toEqual([])
})

it('does not take a broken database for a file that cannot be read', async () => {
  const { state, recover } = await moved('A')
  state.byFileId = async () => {
    throw new Error('database gone')
  }
  await expect(recover()).rejects.toThrow('database gone')
})
