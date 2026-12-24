import { mkdir, mkdtemp, rm, symlink, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join, sep } from 'node:path'
import { afterEach, beforeEach, describe, expect, it } from 'vitest'
import { NodeFileSystem } from '../../src/nodeFs.js'

let root: string
beforeEach(async () => {
  root = await mkdtemp(join(tmpdir(), 'abele-listing-'))
})
afterEach(async () => {
  await rm(root, { recursive: true, force: true })
})

/** Both listings, which answer for the same names (`literalNames.test.ts` has the rule itself). */
describe.skipIf(sep === '\\')('a folder with a backslash in a name below it', () => {
  it('is listed whole, but for the names that are not even looked at', async () => {
    const fs = new NodeFileSystem(root)
    await mkdir(join(root, 'bad\\dir', 'in\\side'), { recursive: true })
    await mkdir(join(root, '..\\up'))
    await mkdir(join(root, 'Good'))
    for (const path of ['bad\\name.md', '..\\escape.md', 'bad\\dir/x\\y.md', 'Good/in.md'])
      await writeFile(join(root, path), 'x')
    await symlink(join(root, 'Good'), join(root, 'link\\dir'))

    const children = async (parent: string) =>
      (await fs.listChildren(parent)).map(({ path, kind }) => `${kind} ${path}`).sort()
    expect(await children('')).toEqual([
      'directory Good',
      'directory bad\\dir',
      'file bad\\name.md',
    ])
    expect(await children('bad\\dir')).toEqual([
      'directory bad\\dir/in\\side',
      'file bad\\dir/x\\y.md',
    ])
    await expect(fs.listChildren('link\\dir')).rejects.toMatchObject({ code: 'conflict' })
    await expect(fs.listChildren('..\\up')).rejects.toMatchObject({ code: 'io' })

    const folders = new Map<string, string>()
    for await (const { path, identity } of fs.listDirectories()) folders.set(path, identity)
    expect([...folders.keys()].sort()).toEqual(['Good', 'bad\\dir', 'bad\\dir/in\\side'])
    // The two agree on which folder is which.
    for (const child of await fs.listChildren(''))
      if (child.kind === 'directory') expect(folders.get(child.path)).toBe(child.identity)
  })
})
