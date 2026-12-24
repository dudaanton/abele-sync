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
  // Its folder is never deleted whole: the file goes first, by the version last synced, and
  // like the delete of any file only once what lies there has been read for it.
  expect((await v.sync()).ops).toMatchObject([{ op: 'delete', file_id: 'Folder/recording.bin' }])
  expect(v.fs.reads).toHaveLength(4)
  expect(v.sent).toEqual([])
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

/** Another file under the same name, size and times: only its bytes tell. */
const swap = (v: Awaited<ReturnType<typeof vault>>, path: string, text: string) =>
  v.fs.writeAtomic(path, encodeText(text), 1)
const nothingSent = 'nothing is to be sent'

it('deletes no folder on a kept digest of a file that is now one of its own', async () => {
  const v = await vault({ 'Folder/in.md': 'inside', 'note.md': 'other!' })
  await v.fs.move('note.md', ' z.md')
  await v.sync()
  await v.fs.remove(' z.md')
  await v.fs.move('Folder/in.md', ' z.md')
  const found = await v.sync()
  expect(v.sent).toEqual([])
  expect(found.ops).toMatchObject([{ op: 'delete', file_id: 'note.md' }])
  expect(found.unsyncable).toMatchObject([{ keeps: ['Folder/in.md'] }])
})

it('deletes no file on a kept digest of a file that now has its bytes', async () => {
  const v = await vault({ 'a.md': 'inside', 'b.md': 'other!' })
  await v.fs.move('b.md', ' z.md')
  await v.sync()
  await v.fs.remove(' z.md')
  await v.fs.move('a.md', ' z.md')
  expect((await v.sync()).ops).toMatchObject([{ op: 'delete', file_id: 'b.md' }])
})

it("deletes no file whose name a candidate has once its bytes are no other file's", async () => {
  const v = await vault({ 'a.md': 'a longer text', 'b.md': 'other!' })
  await v.fs.remove('b.md')
  await v.fs.remove('a.md')
  await v.fs.writeAtomic(' a.md', encodeText('other!'), 1)
  expect((await v.sync()).unsyncable).toMatchObject([{ keeps: ['b.md'] }])
  await swap(v, ' a.md', 'edited')
  const { ops, unsyncable } = await v.sync()
  expect(ops).toMatchObject([{ op: 'delete', file_id: 'b.md' }])
  expect(unsyncable).toMatchObject([{ keeps: ['a.md'] }])
})

it('moves no folder while a rejected candidate may have become a match', async () => {
  const v = await vault({ 'Folder/in.md': 'inside' })
  await v.fs.remove('Folder/in.md')
  await v.fs.writeAtomic('Second/in.md', encodeText('INSIDE'), 1)
  await v.sync()
  await swap(v, 'Second/in.md', 'inside')
  await v.fs.writeAtomic('Copy/in.md', encodeText('inside'), 1)
  for (let n = 0; n < 3; n++) {
    v.fs.reads.length = 0
    await v.sync()
  }
  expect(v.sent).toEqual([])
  expect(v.fs.reads).toEqual([])
})

it('moves a folder once a rejected candidate is read again and still another', async () => {
  const v = await vault({ 'Folder/in.md': 'inside' })
  await v.fs.remove('Folder/in.md')
  await v.fs.writeAtomic('Second/in.md', encodeText('INSIDE'), 1)
  await v.sync()
  await v.fs.writeAtomic('Copy/in.md', encodeText('inside'), 1)
  v.fs.reads.length = 0
  await expect(v.sync()).rejects.toThrow(nothingSent)
  expect(v.sent).toMatchObject([{ op: 'move_directory', to_path: 'Copy' }])
  expect([...v.fs.reads].sort()).toEqual(['Copy/in.md', 'Second/in.md'])
})

it('reads nothing again for a folder move that another hold bars', async () => {
  const v = await vault({ 'Folder/in.md': 'inside', 'B/b.md': 'other!' })
  await v.fs.move('Folder/in.md', ' Folder/in.md')
  await v.fs.remove('B/b.md')
  await v.fs.writeAtomic('Copy/in.md', encodeText('inside'), 1)
  await v.fs.writeAtomic('Copy/b.md', encodeText('OTHER!'), 1)
  await v.sync()
  v.fs.reads.length = 0
  for (let n = 0; n < 3; n++) await v.sync()
  expect(v.fs.reads).toEqual([])
  expect(v.sent).toEqual([])
})

/** Scans as after a push that never took place, so that a fresh file stays one. */
const scanned = (v: Awaited<ReturnType<typeof vault>>, opts: Parameters<typeof scan>[3] = {}) =>
  scan(v.fs, v.state, filter, { persistHints: true, ...opts })

it('pairs a rename only by what the fresh files hold now', async () => {
  const v = await vault({ 'a.bin': 'inside' })
  await v.fs.move('a.bin', 'b.bin')
  await v.fs.writeAtomic('c.bin', encodeText('INSIDE'), 1)
  expect((await scanned(v)).ops.map((op) => op.op)).toEqual(['move', 'create'])
  await swap(v, 'c.bin', 'inside')
  expect((await scanned(v)).ops.map((op) => op.op)).toEqual(['delete', 'create', 'create'])
  await swap(v, 'b.bin', 'INSIDE')
  expect((await scanned(v)).ops).toMatchObject([
    { op: 'move', file_id: 'a.bin', to_path: 'c.bin' },
    { op: 'create', path: 'b.bin', sha: await sha256(encodeText('INSIDE')) },
  ])
})

it('holds a delete or a move that turns on a file it cannot read now', async () => {
  const v = await vault({ 'a.bin': 'inside' })
  await v.fs.move('a.bin', 'b.bin')
  await v.fs.writeAtomic('c.bin', encodeText('INSIDE'), 1)
  await scanned(v)
  const read = v.fs.read.bind(v.fs)
  v.fs.read = (path) => (path === 'c.bin' ? Promise.reject(new Error('locked')) : read(path))
  const found = await scanned(v)
  expect(found.ops).toEqual([])
  expect(found.skipped).toEqual([{ path: 'c.bin', reason: 'locked' }])
})

it('does not take the index of the host for the bytes', async () => {
  const v = await vault({ 'a.bin': 'inside' })
  await v.fs.remove('a.bin')
  await v.fs.writeAtomic('b.bin', encodeText('INSIDE'), 1)
  const stale = { size: 6, sha: await sha256(encodeText('inside')) }
  Object.assign(v.fs, { fingerprint: () => Promise.resolve(stale) })
  expect((await scanned(v)).ops.map((op) => op.op)).toEqual(['delete', 'create'])
})

it('reads nothing for a delete that waits for something else, and says it is unproven', async () => {
  const v = await vault({ 'a.bin': 'inside', 'b.bin': 'other!' })
  await v.fs.remove('a.bin')
  await v.fs.move('b.bin', ' b.bin')
  await scanned(v)
  v.fs.reads.length = 0
  // Its wait is over by the time it would be sent, which must not let it out.
  let asked = 0
  const found = await scanned(v, { withheld: () => asked++ === 0 })
  expect(v.fs.reads).toEqual([])
  expect(found.ops).toMatchObject([{ op: 'delete', file_id: 'a.bin' }])
  expect([...found.unproven!]).toEqual(found.ops)
  expect((await scanned(v)).unproven!.size).toBe(0)
  expect(v.fs.reads).toEqual([' b.bin'])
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
