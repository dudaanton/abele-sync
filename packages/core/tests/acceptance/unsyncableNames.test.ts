import { mkdir, mkdtemp, readdir, rename, rm, unlink, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, beforeEach, expect, it } from 'vitest'
import { V2SyncClient } from '@abele/sync-server/tests/helpers/v2SyncClient.js'
import { AccessClient, type SourceStamp } from '../../src/index.js'
import { acceptanceFixture, type AcceptanceDevice, type AcceptanceFixture } from './fixture.js'

/**
 * Synced files and folders renamed on one device to a name the wire refuses. `?`, `:`, a dot at
 * the end or a reserved word are not such names: they are plain renames, and a host that cannot
 * hold one keeps its own copy and says so (`hostAdmission.test.ts`).
 */

const S = 'server-1'

/**
 * A name of more bytes than the wire takes, though of few enough letters. A disk that counts
 * letters holds it (APFS, NTFS); one that counts bytes (most on Linux) refuses it at the rename,
 * so there nobody can have such a file, and the cases of it are shown as skipped.
 */
const LONG = 'ж'.repeat(130)
const holdsLong = await (async () => {
  const dir = await mkdtemp(join(tmpdir(), 'long-name-'))
  try {
    await mkdir(join(dir, LONG))
    return true
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== 'ENAMETOOLONG') throw error
    return false
  } finally {
    await rm(dir, { recursive: true })
  }
})()
let f: AcceptanceFixture
let a: AcceptanceDevice
let b: AcceptanceDevice
let server: V2SyncClient

beforeEach(async () => {
  // One server and two devices are all a renamed file needs.
  f = await acceptanceFixture(undefined, undefined, undefined, { connectRoots: false })
  ;[a, b] = f.devices as [AcceptanceDevice, AcceptanceDevice]
  const root = f.roots[0]!
  server = new V2SyncClient(root.token)
  const owner = AccessClient.fromToken(root.token, { fetch })
  for (const one of [a, b]) {
    const scope = { kind: root.info.scope.kind, id: root.info.scope.id }
    await one.paste((await owner.issue({ scope, label: one.name })).token, S)
  }
  await a.write('note.md', 'one\ntwo\nthree\n')
  await a.write('Folder/in.md', 'inside\n')
  await a.write('Folder/Sub/deep.md', 'deep inside\n')
  await settle()
})
afterEach(async () => {
  await f.close()
})

const settle = async (): Promise<void> => {
  for (let round = 0; round < 2; round++) for (const one of [a, b]) await one.sync(S)
}
const at = (device: AcceptanceDevice, path: string): string => join(device.root, path)
const mv = (device: AcceptanceDevice, from: string, to: string): Promise<void> =>
  rename(at(device, from), at(device, to))
const onServer = async (): Promise<string[]> =>
  (await server.manifest()).items.map((item) => item.path).sort()
const onDisk = async (device: AcceptanceDevice): Promise<string[]> => {
  const paths: string[] = []
  for await (const { path } of device.fs.list()) paths.push(path)
  return paths.sort()
}
const engineOf = (device: AcceptanceDevice) => device.connection(S).binding.engine
/** What the person is told, as a host lists it. */
const told = (device: AcceptanceDevice): Array<[string, string]> =>
  (engineOf(device).status.waitingFiles ?? []).map((row) => [row.path, row.reason])

const ALL = ['Folder', 'Folder/Sub', 'Folder/Sub/deep.md', 'Folder/in.md', 'note.md']
const FILES = ['Folder/Sub/deep.md', 'Folder/in.md', 'note.md']

it.each(['note?.md', 'note.md.', 'con.md'])('sends a rename to %s as a rename', async (to) => {
  const id = (await a.connection(S).binding.state.get('note.md'))!.fileId
  await mv(a, 'note.md', to)
  await settle()
  expect(await onServer()).toContain(to)
  expect(await onServer()).not.toContain('note.md')
  expect((await b.connection(S).binding.state.get(to))?.fileId).toBe(id)
  expect(told(a)).toEqual([])
})

for (const [to, reason] of [
  [' note.md', 'leading space'],
  ['no\\te.md', 'forbidden character'],
  [LONG + '.md', 'segment too long'],
] as const)
  it.skipIf(to.startsWith(LONG) && !holdsLong)(
    `keeps a file renamed to ${to} everywhere else and says so`,
    async () => {
      await mv(a, 'note.md', to)
      await settle()
      await a.restart()
      await settle()

      expect(await onServer()).toEqual(ALL)
      expect(await onDisk(b)).toEqual(FILES)
      expect(await onDisk(a)).toContain(to)
      expect(told(a)).toEqual([[to, expect.stringContaining(reason)]])
      expect(told(a)[0]![1]).toContain('note.md')
    }
  )

it('keeps a file renamed and edited, before a sync and after one', async () => {
  await mv(a, 'note.md', ' note.md')
  await writeFile(at(a, ' note.md'), 'one\ntwo\nthree\nfour\n')
  await settle()
  await writeFile(at(a, ' note.md'), 'nothing like it was')
  await settle()
  expect(await onServer()).toEqual(ALL)
  expect(await b.text('note.md')).toBe('one\ntwo\nthree\n')

  // Renamed back, it is the same file with an edit.
  const id = (await a.connection(S).binding.state.get('note.md'))!.fileId
  await mv(a, ' note.md', 'note.md')
  await settle()
  expect(await b.text('note.md')).toBe('nothing like it was')
  expect((await b.connection(S).binding.state.get('note.md'))?.fileId).toBe(id)
  expect(told(a)).toEqual([])
})

it('sends the rename once the file has a name that can sync', async () => {
  const id = (await a.connection(S).binding.state.get('note.md'))!.fileId
  await mv(a, 'note.md', ' note.md')
  await settle()
  await mv(a, ' note.md', 'other.md')
  await settle()
  expect(await onDisk(b)).toEqual(['Folder/Sub/deep.md', 'Folder/in.md', 'other.md'])
  expect((await b.connection(S).binding.state.get('other.md'))?.fileId).toBe(id)
})

it('sends the delete once the renamed file is deleted', async () => {
  await mv(a, 'note.md', ' note.md')
  await settle()
  await unlink(at(a, ' note.md'))
  await settle()
  expect(await onDisk(b)).toEqual(['Folder/Sub/deep.md', 'Folder/in.md'])
  expect(told(a)).toEqual([])
})

it('tells several renamed files from one really deleted', async () => {
  await a.write('x.md', 'x\n')
  await a.write('y.md', 'why\n')
  await a.write('gone.md', 'to be deleted\n')
  await settle()
  await mv(a, 'x.md', ' first.md')
  await mv(a, 'y.md', ' y.md')
  await writeFile(at(a, ' y.md'), 'why, edited\n')
  await unlink(at(a, 'gone.md'))
  await settle()
  expect(await onServer()).toEqual([...ALL, 'x.md', 'y.md'])
  expect(await onDisk(b)).toEqual([...FILES, 'x.md', 'y.md'])
})

it('keeps an edit made elsewhere while the file has such a name', async () => {
  await mv(a, 'note.md', ' note.md')
  await settle()
  await b.write('note.md', 'one\ntwo\nthree\nfrom b\n')
  await settle()
  expect(await b.text('note.md')).toBe('one\ntwo\nthree\nfrom b\n')
  expect(await a.text(' note.md')).toBe('one\ntwo\nthree\n')
  await mv(a, ' note.md', 'note.md')
  await settle()
  expect(await a.text('note.md')).toBe('one\ntwo\nthree\nfrom b\n')
  expect(await b.text('note.md')).toBe('one\ntwo\nthree\nfrom b\n')
})

for (const [to, reason] of [
  [' Folder', 'leading space'],
  ['Fol\\der', 'forbidden character'],
  [LONG, 'segment too long'],
] as const)
  it.skipIf(to === LONG && !holdsLong)(
    `keeps a folder renamed to ${to}, and goes on syncing`,
    async () => {
      await mv(a, 'Folder', to)
      await writeFile(at(a, 'note.md'), 'edited meanwhile\n')
      await settle()
      await a.restart()
      await settle()
      expect(await onServer()).toEqual(ALL)
      expect(await onDisk(b)).toEqual(FILES)
      expect(await b.text('note.md')).toBe('edited meanwhile\n')
      // One line for the folder, not one for each file in it.
      expect(told(a)).toEqual([[to, expect.stringContaining(reason)]])

      await mv(a, to, 'Folder')
      await settle()
      expect(await onServer()).toEqual(ALL)
      expect(told(a)).toEqual([])
    }
  )

it('keeps a folder renamed with an edit in it, and sends a later valid name as a rename', async () => {
  await mv(a, 'Folder', ' Folder')
  await writeFile(at(a, ' Folder/in.md'), 'inside, edited\n')
  await settle()
  expect(await onServer()).toEqual(ALL)
  await mv(a, ' Folder', 'Renamed')
  await settle()
  // An edit made with a folder's rename may come as a copy beside the file, whatever the name.
  const paths = await onDisk(b)
  expect(paths).toEqual(expect.arrayContaining(['Renamed/Sub/deep.md', 'Renamed/in.md', 'note.md']))
  expect(paths.filter((path) => path.startsWith('Folder/'))).toEqual([])
  const texts = await Promise.all(
    paths.filter((path) => path.startsWith('Renamed/in')).map((path) => b.text(path))
  )
  expect(texts).toContain('inside, edited\n')
})

it('keeps a deleted folder whose file went elsewhere under such a name', async () => {
  await mv(a, 'Folder/in.md', ' in.md')
  await rm(at(a, 'Folder'), { recursive: true })
  await settle()
  expect(await b.text('Folder/in.md')).toBe('inside\n')
})

it('sends the delete of a folder while an unrelated one has such a name', async () => {
  await mkdir(at(a, ' Unrelated'))
  await writeFile(at(a, ' Unrelated/a.md'), 'never synced\n')
  await settle()
  expect(told(a)).toEqual([[' Unrelated', expect.stringContaining('leading space')]])
  await rm(at(a, 'Folder'), { recursive: true })
  await settle()
  expect(await onServer()).toEqual(['note.md'])
  expect(await readdir(at(a, ' Unrelated'))).toEqual(['a.md'])
})

it('finishes a full content check with such a file on the disk', async () => {
  await mv(a, 'note.md', ' note.md')
  await engineOf(a).reconcile()
  await settle()
  expect(await onServer()).toEqual(ALL)
  expect(await onDisk(b)).toEqual(FILES)
})

it('sends the delete of a file while another of its size has a backslash in its name', async () => {
  await a.write('a.bin', 'abc')
  await settle()
  await writeFile(at(a, 'x\\y.bin'), 'xyz')
  await unlink(at(a, 'a.bin'))
  await settle()
  expect(await onServer()).toEqual(ALL)
  expect(await onDisk(b)).toEqual(FILES)
  expect(told(a)).toEqual([['x\\y.bin', expect.stringContaining('forbidden character')]])
})

it('takes in folders made elsewhere beside names with a backslash', async () => {
  await writeFile(at(a, 'bad\\name.md'), 'mine\n')
  await writeFile(at(a, '..\\hidden.md'), 'mine\n')
  await mkdir(at(a, 'Folder/bad\\dir'))
  await b.fs.mkdir('Empty')
  await b.write('Folder/New/deep.md', 'new\n')
  await settle()
  expect(await onServer()).toEqual([...ALL, 'Empty', 'Folder/New', 'Folder/New/deep.md'].sort())
  expect(await a.text('Folder/New/deep.md')).toBe('new\n')
  expect(await readdir(at(a, 'Empty'))).toEqual([])
  expect(await a.text('bad\\name.md')).toBe('mine\n')
})

/**
 * Every read of a file's bytes on this device from now on, by path, but for the rolling content
 * check of tracked files: a host without an index of its own has a few of them read again at
 * each sync, whatever their names. That one alone says beforehand how much it may read.
 */
function countReads({ fs }: AcceptanceDevice): string[] {
  const reads: string[] = []
  const read = fs.read.bind(fs)
  const openRead = fs.openRead.bind(fs)
  fs.read = (path) => (reads.push(path), read(path))
  fs.openRead = (path: string, expected?: SourceStamp, admittedSize?: number) => {
    if (admittedSize === undefined) reads.push(path)
    return openRead(path, expected)
  }
  return reads
}

it.each([
  ['a file taken out of its folder', 'Folder/Sub/deep.md', ' deep.md', 'Folder/Sub'],
  ['a file', 'note.md', ' note.md', null],
  ['a folder', 'Folder', ' Folder', null],
])('reads no contents while nothing changes: %s', async (_what, from, to, emptied) => {
  const reads = countReads(a)
  // Of the size of what goes missing, so only its bytes tell that it is another file.
  await a.write('Other/in.md', 'INSIDE\n')
  await a.write('Other/Sub/deep.md', 'DEEP INSIDE\n')
  await settle()
  await mv(a, from, to)
  if (emptied !== null) await rm(at(a, emptied), { recursive: true })
  await settle()
  expect(await onServer()).toEqual(expect.arrayContaining(ALL))

  reads.length = 0
  await a.sync(S)
  await a.sync(S)
  expect(reads).toEqual([])
  await a.restart()
  await a.sync(S)
  await a.sync(S)
  expect(reads).toEqual([])
  expect(told(a)).toHaveLength(1)
  expect(await onServer()).toEqual(expect.arrayContaining(ALL))
})
