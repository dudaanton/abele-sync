import { expect, it } from 'vitest'
import { encodeText, MemoryFileSystem, MemoryStateStore, scan, sha256 } from '../../src/index.js'
import { reconciliationScan } from '../../src/reconciliation.js'
import { V2Directories } from '../../src/v2Directories.js'

/**
 * What a sync reads of the disk while files are held under names the wire refuses, on a host
 * whose index answers for unchanged files, as a phone's does: nothing at all, a restart included.
 */

const filter = { excluded: () => false }

/** The folders are those of the files, each with an identity that a rename keeps. */
class IndexedDisk extends MemoryFileSystem {
  readonly trustedIndexIdentities = true
  readonly reads: string[] = []
  readonly identities = new Map<string, string>()
  readonly times = new Map<string, number>()
  private info<T extends { path: string }>(info: T) {
    return { ...info, ctime: this.times.get(info.path) ?? 7 }
  }
  override async *list() {
    for await (const info of super.list()) yield this.info(info)
  }
  override async stat(path: string) {
    const info = await super.stat(path)
    return info && this.info(info)
  }
  override read(path: string) {
    this.reads.push(path)
    return super.read(path)
  }
  async *listDirectories() {
    const paths = new Set<string>()
    for await (const { path } of super.list()) {
      const names = path.split('/').slice(0, -1)
      names.forEach((_, n) => paths.add(names.slice(0, n + 1).join('/')))
    }
    for (const path of paths)
      yield { path, identity: this.identities.get(path) ?? `id:${path}`, mtime: 1 }
  }
}

async function vault(files: Record<string, string>) {
  const fs = new IndexedDisk()
  const state = new MemoryStateStore()
  const folders = new Set<string>()
  for (const [path, text] of Object.entries(files)) {
    const bytes = encodeText(text)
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
    if (path.includes('/')) folders.add(path.slice(0, path.lastIndexOf('/')))
  }
  await state.setCursor(1)
  await state.setMeta(
    'v2-directories',
    JSON.stringify({
      directories: [...folders].map((path) => ({
        file_id: path,
        version_id: 'v1',
        path,
        kind: 'directory',
        mtime: 1,
        identity: `id:${path}`,
        localPath: path,
      })),
      removals: [],
    })
  )
  const sent: unknown[] = []
  return {
    fs,
    state,
    sent,
    /** What one sync asks of the disk, in its order; nothing is kept in memory between two. */
    async sync() {
      const directories = new V2Directories(
        fs,
        state,
        () => true,
        (ops) => {
          sent.push(...ops)
          throw new Error('nothing is to be sent')
        }
      )
      await directories.loadRefusals()
      const { found } = await reconciliationScan(fs, state, filter, 1)
      await directories.scan()
      return scan(fs, state, filter, { known: found, persistHints: true })
    },
  }
}

it('reads a held file taken out of a folder once, and never again', async () => {
  const v = await vault({ 'Folder/recording.bin': 'sound', 'note.md': 'note' })
  await v.fs.move('Folder/recording.bin', ' recording.bin')
  expect((await v.sync()).unsyncable).toMatchObject([{ keeps: ['Folder/recording.bin'] }])
  expect(v.fs.reads).toEqual([' recording.bin'])
  for (let n = 0; n < 3; n++) expect((await v.sync()).ops).toEqual([])
  expect(v.fs.reads).toEqual([' recording.bin'])
  expect(v.sent).toEqual([])
})

it('reads it again once its size, mtime or change time is another', async () => {
  const v = await vault({ 'Folder/recording.bin': 'sound' })
  await v.fs.move('Folder/recording.bin', ' recording.bin')
  await v.sync()
  v.fs.times.set(' recording.bin', 8)
  await v.sync()
  expect(v.fs.reads).toHaveLength(2)
  await v.fs.writeAtomic(' recording.bin', encodeText('other'), 1)
  v.fs.times.set(' recording.bin', 9)
  await expect(v.sync()).rejects.toThrow('nothing is to be sent')
  expect(v.fs.reads).toHaveLength(3)
  expect(v.sent).toMatchObject([{ op: 'delete_directory' }])
})

it('reads a file dated before 1970 once', async () => {
  const v = await vault({ 'Folder/recording.bin': 'sound' })
  await v.fs.remove('Folder/recording.bin')
  await v.fs.writeAtomic(' recording.bin', encodeText('sound'), -5)
  for (let n = 0; n < 3; n++) expect((await v.sync()).ops).toEqual([])
  expect(v.fs.reads).toEqual([' recording.bin'])
})

it.each([
  ['a folder with other files of its names', { 'Copy/in.md': 'INSIDE' }],
  ['two copies of it', { 'Copy/in.md': 'inside', 'Copy 2/in.md': 'inside' }],
])('compares a missing folder only once with %s', async (_what, copies) => {
  const v = await vault({ 'Folder/in.md': 'inside' })
  await v.fs.move('Folder/in.md', ' Folder/in.md')
  for (const [path, text] of Object.entries(copies))
    await v.fs.writeAtomic(path, encodeText(text), 1)
  await v.sync()
  expect(v.fs.reads.length).toBeGreaterThan(0)
  v.fs.reads.length = 0
  for (let n = 0; n < 3; n++) await v.sync()
  expect(v.fs.reads).toEqual([])
  expect(v.sent).toEqual([])
})

it('sends a folder as moved only by what its file holds now', async () => {
  const v = await vault({ 'Folder/in.md': 'inside' })
  await v.fs.move('Folder/in.md', 'Copy/in.md')
  await v.fs.writeAtomic('Copy 2/in.md', encodeText('inside'), 1)
  await v.sync()
  // The same size and times as before: only its bytes tell that it is another file now.
  await v.fs.writeAtomic('Copy/in.md', encodeText('INSIDE'), 1)
  await v.fs.remove('Copy 2/in.md')
  await v.sync()
  expect(v.sent).toEqual([])
})

it('answers a read-only scan from what a sync has read', async () => {
  const v = await vault({ 'recording.bin': 'sound' })
  await v.fs.move('recording.bin', ' recording.bin')
  await v.sync()
  v.fs.reads.length = 0
  const found = await scan(v.fs, v.state, filter, { readOnly: true, persistHints: true })
  expect(found.unsyncable).toMatchObject([{ keeps: ['recording.bin'] }])
  expect(v.fs.reads).toEqual([])
})

it('adds no check of a name to what an unchanged folder costs', async () => {
  const v = await vault(Object.fromEntries([...Array(50).keys()].map((n) => [`f${n}/a.md`, 'a'])))
  const work = async () => {
    const normalize = String.prototype.normalize
    const asked: string[] = []
    String.prototype.normalize = function (form) {
      if (/^f\d+$/.test(String(this))) asked.push(String(this))
      return normalize.call(this, form)
    }
    try {
      await new V2Directories(
        v.fs,
        v.state,
        () => true,
        async () => []
      ).scan()
    } finally {
      String.prototype.normalize = normalize
    }
    return asked.length / 50
  }
  // What it cost before names the wire refuses were looked for here.
  expect(await work()).toBeLessThanOrEqual(14)
})
