import { expect, it, vi } from 'vitest'
import { encodeText, MemoryFileSystem, MemoryStateStore, scan, sha256 } from '../../src/index.js'
import { reconciliationScan } from '../../src/reconciliation.js'
import { ctimeOfVerifiedIdentity, verifiedCtime } from '../../src/apply.js'

const count = 33_000

class TrustedIndexFileSystem extends MemoryFileSystem {
  readonly trustedIndexIdentities = true
  listedCtime = 7
  override async *list() {
    for await (const info of super.list()) yield { ...info, ctime: this.listedCtime }
  }
}

async function unchangedVault(trusted = false) {
  const fs = trusted ? new TrustedIndexFileSystem() : new MemoryFileSystem()
  const state = new MemoryStateStore()
  const bytes = encodeText('same')
  const sha = await sha256(bytes)
  for (let i = 0; i < count; i++) {
    const path = `notes/${String(i).padStart(5, '0')}.md`
    await fs.writeAtomic(path, bytes, 1)
    await state.put({
      path,
      wirePath: path,
      fileId: path,
      versionId: 'v1',
      sha,
      size: 4,
      mtime: 1,
      ...(trusted ? { ctime: 7 } : {}),
    })
  }
  return { fs, state }
}

it('decides exclusion once per ordinary path in a 33k unchanged scan', async () => {
  const { fs, state } = await unchangedVault()
  const excluded = vi.fn(() => false)
  const found = await scan(fs, state, { excluded })
  expect(found.ops).toEqual([])
  expect(excluded).toHaveBeenCalledTimes(count)
})

it('rechecks a tracked file when its indexed ctime changes', async () => {
  const fs = new TrustedIndexFileSystem()
  const state = new MemoryStateStore()
  const path = 'note.md'
  const bytes = encodeText('same')
  await fs.writeAtomic(path, bytes, 1)
  await state.put({
    path,
    wirePath: path,
    fileId: path,
    versionId: 'v1',
    sha: await sha256(bytes),
    size: bytes.length,
    mtime: 1,
    ctime: 7,
  })
  fs.listedCtime = 8
  const read = vi.spyOn(fs, 'read')
  const found = await reconciliationScan(fs, state, { excluded: () => false }, 0)
  expect(found.found.ops).toEqual([])
  expect(read).toHaveBeenCalledOnce()
  read.mockClear()
  await fs.writeAtomic(path, encodeText('edit'), 1)
  const scanned = await scan(fs, state, { excluded: () => false })
  expect(scanned.ops).toContainEqual(expect.objectContaining({ op: 'modify' }))
  expect(read).toHaveBeenCalledOnce()
})

it('does not certify indexed ctime from an unverified known hash', async () => {
  const fs = new TrustedIndexFileSystem()
  const state = new MemoryStateStore()
  const path = 'note.md'
  const same = encodeText('same')
  await fs.writeAtomic(path, same, 1)
  await state.put({
    path,
    wirePath: path,
    fileId: path,
    versionId: 'v1',
    sha: await sha256(same),
    size: same.length,
    mtime: 1,
  })
  await fs.writeAtomic(path, encodeText('edit'), 1)
  const read = vi.spyOn(fs, 'read')
  const first = await scan(fs, state, { excluded: () => false })
  const second = await scan(fs, state, { excluded: () => false }, { known: first })
  expect(read).not.toHaveBeenCalled()
  expect(second.verified?.has(path)).toBe(false)
})

it('does not record ctime for bytes that fail content verification', async () => {
  const fs = new TrustedIndexFileSystem()
  fs.stat = async (path) => {
    const info = await MemoryFileSystem.prototype.stat.call(fs, path)
    return info && { ...info, ctime: 7 }
  }
  await fs.writeAtomic('note.md', encodeText('edit'), 1)
  expect(
    await verifiedCtime(
      fs,
      'note.md',
      await sha256(encodeText('same')),
      { size: 4, mtime: 1 },
      sha256
    )
  ).toBeUndefined()
})

it('does not certify ctime when identity changes after verified placement', async () => {
  const fs = new TrustedIndexFileSystem()
  fs.stat = async (path) => {
    const info = await MemoryFileSystem.prototype.stat.call(fs, path)
    return info && { ...info, ctime: fs.listedCtime }
  }
  await fs.writeAtomic('note.md', encodeText('same'), 1)
  const placed = await fs.stat('note.md')
  fs.listedCtime = 8
  expect(
    await ctimeOfVerifiedIdentity(fs, 'note.md', placed, { size: 4, mtime: 1 })
  ).toBeUndefined()
  expect(
    await ctimeOfVerifiedIdentity(fs, 'note.md', placed, { size: 4, mtime: 2 })
  ).toBeUndefined()
})

it('decides exclusion once per tracked path in a 33k reconciliation scan', async () => {
  const { fs, state } = await unchangedVault()
  const excluded = vi.fn(() => false)
  const stat = vi.spyOn(fs, 'stat')
  const read = vi.spyOn(fs, 'read')
  const found = await reconciliationScan(fs, state, { excluded }, 0)
  expect(found.found.ops).toEqual([])
  expect(excluded).toHaveBeenCalledTimes(count)
  expect(read).toHaveBeenCalledTimes(16)
  // On a host that cannot open a file for reading in parts, once before each read, so that a
  // file grown since the listing is not read whole, and once after it.
  const swept = read.mock.calls.map(([path]) => path)
  expect(new Set(swept).size).toBe(16)
  expect(stat.mock.calls.map(([path]) => path)).toEqual(swept.flatMap((path) => [path, path]))
})

it('makes zero per-file probes when trusted indexed identities match 33k verified entries', async () => {
  const { fs, state } = await unchangedVault(true)
  const stat = vi.spyOn(fs, 'stat')
  const read = vi.spyOn(fs, 'read')
  const found = await reconciliationScan(fs, state, { excluded: () => false }, 0)
  expect(found.found.ops).toEqual([])
  expect(stat).not.toHaveBeenCalled()
  expect(read).not.toHaveBeenCalled()
})

it('benchmarks a 33k file no-change SDK restart from preflight through final scan', async () => {
  const { fs, state } = await unchangedVault(true)
  const start = performance.now()
  const { found } = await reconciliationScan(fs, state, { excluded: () => false }, 0)
  const afterPreflight = performance.now()
  const final = await scan(fs, state, { excluded: () => false }, { known: found })
  const afterScan = performance.now()
  expect(final.ops).toEqual([])
  console.info(
    JSON.stringify({
      paths: count,
      preflightMs: Math.round(afterPreflight - start),
      finalScanMs: Math.round(afterScan - afterPreflight),
      totalMs: Math.round(afterScan - start),
    })
  )
})
