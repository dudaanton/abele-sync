import { expect, it } from 'vitest'
import { MemoryFileSystem, sha256 } from '../../src/index.js'
import {
  acknowledgePublication,
  recoverRemovals,
  retainPublishedVictim,
  retentionSnapshot,
} from '../../src/removalRetention.js'

const FOLDER = '.abele-sync/retained-removals/'
const SUMMARY = `${FOLDER}summary.json`
const bytes = new Uint8Array([1, 2, 3])
const owner = (path: string) => /^\.abele-sync\/retained-removals\/[^/]+$/.test(path)

/** One file replaced, as a host with conditional writes does it: captured, then acknowledged. */
async function replace(fs: MemoryFileSystem, n: number, acknowledge = true): Promise<void> {
  const publication = { kind: 'installation' as const, id: `receipt-${n}` }
  await fs.writeAtomic(`displaced/${n}`, bytes, 1)
  await retainPublishedVictim(
    fs,
    `displaced/${n}`,
    `Notes/${n}.md`,
    { size: bytes.length, mtime: 1, sha: await sha256(bytes) },
    publication
  )
  if (acknowledge) await acknowledgePublication(fs, publication)
}

/** The bytes of owner records that replacing `count` files writes and reads. */
async function cost(count: number): Promise<{ written: number; read: number }> {
  const fs = new MemoryFileSystem()
  const total = { written: 0, read: 0 }
  const write = fs.writeAtomic.bind(fs)
  fs.writeAtomic = async (path, data, mtime) => {
    if (owner(path)) total.written += data.length
    return write(path, data, mtime)
  }
  const read = fs.read.bind(fs)
  fs.read = async (path) => {
    const data = await read(path)
    if (owner(path)) total.read += data.length
    return data
  }
  for (let n = 0; n < count; n++) await replace(fs, n)
  const rows = await retentionSnapshot(fs)
  expect(rows).toHaveLength(count)
  expect(rows.every((row) => row.phase === 'committed' && !row.publication)).toBe(true)
  return total
}

it('replacing files costs their number, not its square, in owner records', async () => {
  const few = await cost(250)
  const many = await cost(1000)
  // Four times the files. The whole list rewritten for each of them would be sixteen times.
  expect(many.written / few.written).toBeLessThan(6)
  expect(many.read / few.read).toBeLessThan(6)
}, 60_000)

it('keeps every owner when the app stops at any write or removal of an owner record', async () => {
  for (let cut = 0; ; cut++) {
    const fs = new MemoryFileSystem()
    let left = cut
    let stopped = false
    const point = (path: string) => {
      if (owner(path) && !stopped && left-- === 0) {
        stopped = true
        throw new Error('the app stopped')
      }
    }
    const write = fs.writeAtomic.bind(fs)
    const remove = fs.remove.bind(fs)
    // Before the effect on even cuts, after it on odd ones.
    fs.writeAtomic = async (path, data, mtime) => {
      if (cut % 2 === 0) point(path)
      await write(path, data, mtime)
      if (cut % 2 === 1) point(path)
    }
    fs.remove = async (path) => {
      if (cut % 2 === 0) point(path)
      await remove(path)
      if (cut % 2 === 1) point(path)
    }
    let done = 0
    try {
      for (; done < 70; done++) await replace(fs, done)
    } catch (error) {
      expect((error as Error).message).toBe('the app stopped')
    }
    fs.writeAtomic = write
    fs.remove = remove
    const rows = await retentionSnapshot(fs)
    const ids = new Set(rows.map((row) => row.path))
    for (let n = 0; n < done; n++) expect(ids.has(`Notes/${n}.md`), `cut ${cut}: ${n}`).toBe(true)
    const victims = [...fs.snapshot().keys()].filter((path) => path.endsWith('/victim'))
    const owned = new Set(rows.map((row) => row.victim))
    expect(victims.filter((path) => !owned.has(path), `cut ${cut}`)).toEqual([])
    await recoverRemovals(fs)
    for (let n = done; n < 70; n++) await replace(fs, n)
    expect((await retentionSnapshot(fs)).length).toBeGreaterThanOrEqual(70)
    if (!stopped) break
  }
}, 60_000)

it('an owner once released does not come back when the list returns to an earlier state', async () => {
  const fs = new MemoryFileSystem()
  await fs.writeAtomic(SUMMARY, new TextEncoder().encode('[]'), 1)
  await replace(fs, 1, false)
  const [row] = await retentionSnapshot(fs)
  expect(row).toMatchObject({ phase: 'held' })
  await acknowledgePublication(fs, { kind: 'installation', id: 'receipt-1' })
  const remove = fs.remove.bind(fs)
  fs.remove = async (path) => {
    if (owner(path)) throw new Error('the app stopped')
    return remove(path)
  }
  // Old enough to go: the list is empty again, exactly as it was before the replacement.
  await recoverRemovals(fs, undefined, {
    now: () => Date.now() + 8 * 86_400_000,
  }).catch(() => {})
  fs.remove = remove
  expect(await fs.stat(row!.victim)).toBeNull()
  expect(await retentionSnapshot(fs)).toEqual([])
})
