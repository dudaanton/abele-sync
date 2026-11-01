import { expect, it } from 'vitest'
import { LocalPaths } from '../../src/localPaths.js'
import { MemoryFileSystem, MemoryStateStore } from '../../src/index.js'
import { caseKey } from '@abele/sync-protocol'
import { bindScanScheduling } from '../../src/scanWork.js'
import { SyncCancelled } from '../../src/cancellation.js'

type Candidate = { path: string; kind: 'file' | 'directory'; identity?: string }

class WideFileSystem extends MemoryFileSystem {
  calls = 0
  visited = 0
  roots: Array<{ path: string; kind: 'file' | 'directory'; identity?: string }> = [
    { path: 'Wide', kind: 'directory', identity: 'wide' },
  ]
  children = Array.from({ length: 2000 }, (_, n) => ({
    path: `Wide/K${n}.md`,
    kind: 'file' as const,
  }))

  async listChildren(parent: string) {
    this.calls++
    const children = parent === '' ? this.roots : this.children
    this.visited += children.length
    return children
  }
}

class IndexedFileSystem extends WideFileSystem {
  lookups = 0
  probes = 0
  indexedEntries = 0
  private index = new Map<string, Candidate[]>()
  readonly disk = new Map<string, { kind: 'file' | 'directory' | 'symlink'; identity?: string }>()
  unindexed = new Set<string>()
  publishIndex() {
    this.index.clear()
    this.disk.clear()
    for (const entry of [...this.roots, ...this.children]) {
      const slash = entry.path.lastIndexOf('/')
      const key = JSON.stringify([
        entry.path.slice(0, slash + 1),
        caseKey(entry.path.slice(slash + 1)),
      ])
      this.index.set(key, [...(this.index.get(key) ?? []), entry])
      this.disk.set(entry.path, entry)
    }
  }
  readonly trustedPathCandidates = {
    lookup: async (directory: string, name: string) => {
      this.lookups++
      if (this.unindexed.has(directory)) return undefined
      const entries =
        this.index.get(JSON.stringify([directory ? directory + '/' : '', caseKey(name)])) ?? []
      this.indexedEntries += entries.length
      return entries
    },
    lstat: async (path: string) => {
      this.probes++
      return this.disk.get(path) ?? null
    },
  }
}

it('uses zero sibling listings for 50 indexed resolutions in a 2,000-entry directory', async () => {
  const fs = new IndexedFileSystem()
  fs.publishIndex()
  const paths = LocalPaths.filePass(fs, new MemoryStateStore())
  for (let n = 0; n < 50; n++)
    expect((await paths(`Wide/K${n}.md`)).resolve(`Wide/K${n}.md`, 'file')).toBe(`Wide/K${n}.md`)
  expect({ calls: fs.calls, visited: fs.visited }).toEqual({ calls: 0, visited: 0 })
  expect(fs.lookups).toBe(100)
  expect(fs.indexedEntries).toBe(100)
  expect(fs.probes).toBe(50)
})

it('retains the conservative non-indexed fallback cost', async () => {
  const fs = new WideFileSystem()
  const paths = LocalPaths.filePass(fs, new MemoryStateStore())
  for (let n = 0; n < 50; n++) await paths(`Wide/K${n}.md`)
  expect({ calls: fs.calls, visited: fs.visited }).toEqual({ calls: 100, visited: 100050 })
})

it.each([false, true])(
  'observes a new canonical sibling even when no watcher event was delivered (indexed=%s)',
  async (indexed) => {
    const fs = indexed ? new IndexedFileSystem() : new WideFileSystem()
    const paths = LocalPaths.filePass(fs, new MemoryStateStore())
    fs.children = [{ path: 'Wide/K.md', kind: 'file' }]
    if (fs instanceof IndexedFileSystem) fs.publishIndex()
    expect((await paths('Wide/K.md')).resolve('Wide/K.md', 'file')).toBe('Wide/K.md')
    // Kelvin sign and ASCII K are distinct physical names with one canonical wire name.
    fs.children.push({ path: 'Wide/\u212a.md', kind: 'file' })
    if (fs instanceof IndexedFileSystem) fs.publishIndex()
    const changed = await paths('Wide/K.md')
    expect(() => changed.resolve('Wide/K.md', 'file')).toThrow(/normalization collision/)
  }
)

it.each([false, true])(
  'observes a new canonical ancestor alias while the original directory identity stays equal (indexed=%s)',
  async (indexed) => {
    const fs = indexed ? new IndexedFileSystem() : new WideFileSystem()
    fs.roots = [{ path: 'K', kind: 'directory', identity: 'original' }]
    fs.children = []
    if (fs instanceof IndexedFileSystem) fs.publishIndex()
    const paths = LocalPaths.filePass(fs, new MemoryStateStore())
    expect((await paths('K/note.md')).resolve('K/note.md', 'file')).toBe('K/note.md')
    fs.roots.push({ path: '\u212a', kind: 'directory', identity: 'new-alias' })
    if (fs instanceof IndexedFileSystem) fs.publishIndex()
    const changed = await paths('K/note.md')
    expect(() => changed.resolve('K/note.md', 'file')).toThrow(/normalization collision/)
  }
)

it.each([false, true])(
  'refuses an ancestor replaced by a non-directory without a watcher event (indexed=%s)',
  async (indexed) => {
    const fs = indexed ? new IndexedFileSystem() : new WideFileSystem()
    if (fs instanceof IndexedFileSystem) fs.publishIndex()
    const paths = LocalPaths.filePass(fs, new MemoryStateStore())
    expect((await paths('Wide/K.md')).resolve('Wide/K.md', 'file')).toBe('Wide/K.md')
    fs.roots = [{ path: 'Wide', kind: 'file' }]
    if (fs instanceof IndexedFileSystem) fs.publishIndex()
    const changed = await paths('Wide/K.md')
    expect(() => changed.resolve('Wide/K.md', 'file')).toThrow(/normalization collision/)
  }
)

it.each(['symlink', 'file', 'replacement'] as const)(
  'refuses a live %s ancestor behind a stale index',
  async (kind) => {
    const fs = new IndexedFileSystem()
    fs.publishIndex()
    fs.disk.set(
      'Wide',
      kind === 'replacement' ? { kind: 'directory', identity: 'replacement' } : { kind }
    )
    await expect(LocalPaths.forPath(fs, 'Wide/K.md')).rejects.toThrow(
      /directory.*changed|not a real directory/
    )
  }
)

it('falls back only for an unindexed component', async () => {
  const fs = new IndexedFileSystem()
  fs.publishIndex()
  fs.unindexed.add('Wide')
  expect((await LocalPaths.forPath(fs, 'Wide/K1.md')).resolve('Wide/K1.md', 'file')).toBe(
    'Wide/K1.md'
  )
  expect(fs.calls).toBe(1)
  expect(fs.visited).toBe(2000)
})

it('checks ASCII ancestors even when no canonical spelling lookup was previously needed', async () => {
  const fs = new IndexedFileSystem()
  fs.publishIndex()
  fs.disk.set('Wide', { kind: 'symlink' })
  await expect(LocalPaths.forFile(fs, 'Wide/note.md')).rejects.toThrow(/not a real directory/)
})

it('refuses a live ancestor missing from the index', async () => {
  const fs = new IndexedFileSystem()
  fs.roots = []
  fs.publishIndex()
  fs.disk.set('Wide', { kind: 'symlink' })
  await expect(LocalPaths.forFile(fs, 'Wide/K.md')).rejects.toThrow(/directory changed/)
})

it('retains physical spelling and case alias identity from a narrow lookup', async () => {
  const fs = new IndexedFileSystem()
  fs.roots = [{ path: 'ke\u0301', kind: 'directory', identity: 'directory' }]
  fs.children = [{ path: 'ke\u0301/K.md', kind: 'file' }]
  fs.publishIndex()
  const inventory = await LocalPaths.forPath(fs, 'k\u00e9/K.md')
  expect(inventory.resolve('k\u00e9/K.md', 'file')).toBe('ke\u0301/K.md')
  expect(inventory.directoryCaseAlias('K\u00c9', 'directory')?.path).toBe('ke\u0301')
  expect(fs.calls).toBe(0)
})

it('checks cancellation after an empty indexed lookup', async () => {
  const fs = new IndexedFileSystem()
  const state = new MemoryStateStore()
  const controller = new AbortController()
  bindScanScheduling(state, () => ({ signal: controller.signal }))
  fs.trustedPathCandidates.lookup = async () => {
    controller.abort()
    return []
  }
  await expect(LocalPaths.forPath(fs, 'K.md', state)).rejects.toBeInstanceOf(SyncCancelled)
  expect(fs.calls).toBe(0)
})
