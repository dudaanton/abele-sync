import { existsSync } from 'node:fs'
import { mkdir, mkdtemp, readFile, rm, symlink, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join, sep } from 'node:path'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { encodeText } from '@abele/sync-core'
import { NodeFileSystem } from '../../src/nodeFs.js'
import { absoluteIn, observedIn } from '../../src/nodeFsGuard.js'

/**
 * A backslash is a separator on Windows and a letter of a name everywhere else. A file with one
 * in its name cannot sync, but it can be looked at, and does not stand in anybody's way.
 */

const host = vi.hoisted(() => ({ platform: undefined as string | undefined }))
vi.mock('node:os', async (original) => {
  const actual = await original<typeof import('node:os')>()
  return {
    ...actual,
    platform: () => (host.platform as ReturnType<typeof actual.platform>) ?? actual.platform(),
  }
})

let root: string
let outside: string
beforeEach(async () => {
  root = await mkdtemp(join(tmpdir(), 'abele-literal-'))
  outside = await mkdtemp(join(tmpdir(), 'abele-literal-outside-'))
})
afterEach(async () => {
  host.platform = undefined
  for (const dir of [root, outside]) await rm(dir, { recursive: true, force: true })
})

describe.skipIf(sep === '\\')('a backslash in a name, where it is a letter', () => {
  it('is read and looked at as the name it is', async () => {
    const fs = new NodeFileSystem(root)
    await mkdir(join(root, 'bad\\dir'))
    for (const path of ['x\\y.bin', 'bad\\dir/in.bin', 'a\\..\\b.bin']) {
      await writeFile(join(root, path), 'xyz')
      expect(await fs.stat(path)).toMatchObject({ path, size: 3 })
      expect(await fs.sizeStable(path)).toBe(true)
      expect(new TextDecoder().decode(await fs.read(path))).toBe('xyz')
      expect((await fs.fingerprint(path)).size).toBe(3)
      const source = await fs.openRead(path)
      expect(new TextDecoder().decode(await source.read(0, 3))).toBe('xyz')
      await source.close()
    }
    expect(await fs.stat('x\\missing.bin')).toBeNull()
  })

  it('reaches nothing through a link, whatever the names', async () => {
    const fs = new NodeFileSystem(root)
    await writeFile(join(outside, 'secret\\file.md'), 'outside')
    await symlink(outside, join(root, 'link\\dir'))
    await symlink(join(outside, 'secret\\file.md'), join(root, 'link\\file.md'))
    await mkdir(join(root, 'real'))
    await symlink(outside, join(root, 'real', 'Inner'))
    for (const path of ['link\\dir/secret\\file.md', 'real/Inner/secret\\file.md']) {
      expect(await fs.stat(path)).toBeNull()
      await expect(fs.read(path)).rejects.toMatchObject({ code: 'conflict' })
      await expect(fs.openRead(path)).rejects.toMatchObject({ code: 'conflict' })
    }
    expect(await fs.stat('link\\file.md')).toBeNull()
    await expect(fs.read('link\\file.md')).rejects.toMatchObject({ code: 'io' })
  })

  it('is written, moved and removed by nobody here', async () => {
    const fs = new NodeFileSystem(root)
    const path = 'x\\y.bin'
    await writeFile(join(root, path), 'xyz')
    await writeFile(join(root, 'a.bin'), 'abc')
    const { mtime } = (await fs.stat(path))!
    const { sha } = await fs.fingerprint(path)
    const refused = { code: 'io' }
    await expect(fs.writeAtomic(path, encodeText('new'), 1)).rejects.toMatchObject(refused)
    await expect(fs.move(path, 'b.bin')).rejects.toMatchObject(refused)
    await expect(fs.move('a.bin', 'c\\d.bin')).rejects.toMatchObject(refused)
    await expect(fs.remove(path)).rejects.toMatchObject(refused)
    await expect(fs.mkdir('c\\d')).rejects.toMatchObject(refused)
    for (const missing of [path, 'x\\missing.bin'])
      await expect(
        fs.conditionalFile({
          path: missing,
          expected: { sha, size: 3, mtime },
          effect: { kind: 'remove' },
        })
      ).rejects.toMatchObject(refused)
    expect(await readFile(join(root, path), 'utf8')).toBe('xyz')
    expect(await readFile(join(root, 'a.bin'), 'utf8')).toBe('abc')
    for (const name of ['b.bin', 'c\\d.bin', 'c\\d'])
      expect(existsSync(join(root, name))).toBe(false)
  })
})

it('refuses a way out of the vault for a read as for a write', () => {
  for (const path of ['../x', 'a/../../x', '..\\x', 'a/..\\x', '.\\x', '/x', '', '.', 'a//b'])
    for (const resolved of [absoluteIn, observedIn])
      expect(() => resolved(root, path), path).toThrow('outside the vault')
})

it('refuses every backslash on Windows', () => {
  host.platform = 'win32'
  for (const path of ['x\\y.bin', 'a\\..\\..\\b', '..\\x', 'C:\\x'])
    for (const resolved of [absoluteIn, observedIn])
      expect(() => resolved(root, path), path).toThrow('outside the vault')
})
