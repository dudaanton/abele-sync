import { expect, it } from 'vitest'
import { LocalPaths } from '../../src/localPaths.js'
import { MemoryFileSystem, MemoryStateStore } from '../../src/index.js'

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

it.fails(
  'BUG: a file pass visits wide directory siblings once rather than once per file',
  async () => {
    const fs = new WideFileSystem()
    const paths = LocalPaths.filePass(fs, new MemoryStateStore())
    for (let n = 0; n < 50; n++)
      expect((await paths(`Wide/K${n}.md`)).resolve(`Wide/K${n}.md`, 'file')).toBe(`Wide/K${n}.md`)
    expect({ calls: fs.calls, visited: fs.visited }).toEqual({ calls: 2, visited: 2001 })
  }
)

it('observes a new canonical sibling even when no watcher event was delivered', async () => {
  const fs = new WideFileSystem()
  const paths = LocalPaths.filePass(fs, new MemoryStateStore())
  fs.children = [{ path: 'Wide/K.md', kind: 'file' }]
  expect((await paths('Wide/K.md')).resolve('Wide/K.md', 'file')).toBe('Wide/K.md')
  // Kelvin sign and ASCII K are distinct physical names with one canonical wire name.
  fs.children.push({ path: 'Wide/\u212a.md', kind: 'file' })
  const changed = await paths('Wide/K.md')
  expect(() => changed.resolve('Wide/K.md', 'file')).toThrow(/normalization collision/)
})

it('observes a new canonical ancestor alias while the original directory identity stays equal', async () => {
  const fs = new WideFileSystem()
  fs.roots = [{ path: 'K', kind: 'directory', identity: 'original' }]
  fs.children = []
  const paths = LocalPaths.filePass(fs, new MemoryStateStore())
  expect((await paths('K/note.md')).resolve('K/note.md', 'file')).toBe('K/note.md')
  fs.roots.push({ path: '\u212a', kind: 'directory', identity: 'new-alias' })
  const changed = await paths('K/note.md')
  expect(() => changed.resolve('K/note.md', 'file')).toThrow(/normalization collision/)
})

it('refuses an ancestor replaced by a non-directory without a watcher event', async () => {
  const fs = new WideFileSystem()
  const paths = LocalPaths.filePass(fs, new MemoryStateStore())
  expect((await paths('Wide/K.md')).resolve('Wide/K.md', 'file')).toBe('Wide/K.md')
  fs.roots = [{ path: 'Wide', kind: 'file' }]
  const changed = await paths('Wide/K.md')
  expect(() => changed.resolve('Wide/K.md', 'file')).toThrow(/normalization collision/)
})
