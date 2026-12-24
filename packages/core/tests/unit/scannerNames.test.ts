import { expect, it } from 'vitest'
import {
  encodeText,
  MemoryFileSystem,
  MemoryStateStore,
  scan,
  sha256,
  type ScanOptions,
} from '../../src/index.js'

/** Which missing files a scan holds for files whose names the wire refuses, and which it does not. */

class Vault {
  readonly fs = new MemoryFileSystem()
  readonly state = new MemoryStateStore()
  private mtime = 1
  /** A synced file, still on the disk unless `gone`. */
  async synced(path: string, text: string, gone = false): Promise<void> {
    const mtime = this.mtime++
    if (!gone) await this.fs.writeAtomic(path, encodeText(text), mtime)
    await this.state.put({
      path,
      wirePath: path,
      fileId: path,
      versionId: `v-${path}`,
      sha: await sha256(encodeText(text)),
      size: encodeText(text).length,
      mtime,
    })
  }
  write(path: string, text: string, mtime = this.mtime++): Promise<void> {
    return this.fs.writeAtomic(path, encodeText(text), mtime)
  }
  scan(opts: ScanOptions = {}, excluded: (path: string) => boolean = () => false) {
    return scan(this.fs, this.state, { excluded }, opts)
  }
  async deletes(opts: ScanOptions = {}): Promise<string[]> {
    const { ops } = await this.scan(opts)
    return ops.flatMap((op) => (op.op === 'delete' ? [op.file_id] : [])).sort()
  }
  /** Reading this path fails until the answer is called. */
  lock(path: string): () => void {
    const read = this.fs.read.bind(this.fs)
    this.fs.read = (one) => (one === path ? Promise.reject(new Error('locked')) : read(one))
    return () => void (this.fs.read = read)
  }
}

it('names the file, what is wrong and what it keeps', async () => {
  const v = new Vault()
  await v.synced('a.md', 'one', true)
  await v.write(' b.md', 'one')
  const found = await v.scan()
  expect(found.ops).toEqual([])
  expect(found.unsyncable).toEqual([{ path: ' b.md', reason: 'leading space', keeps: ['a.md'] }])
  expect([...found.dirty]).toEqual(['a.md'])
})

it('sends the delete of a file nothing on the disk stands for', async () => {
  const v = new Vault()
  await v.synced('a.md', 'one', true)
  await v.write(' b.md', 'two')
  const found = await v.scan()
  expect(await v.deletes()).toEqual(['a.md'])
  expect(found.unsyncable).toEqual([{ path: ' b.md', reason: 'leading space', keeps: [] }])
})

it('holds one missing file for one renamed file, the one of its name first', async () => {
  const v = new Vault()
  await v.synced('a.md', 'same', true)
  await v.synced('b.md', 'same', true)
  await v.write(' b.md', 'same')
  expect(await v.deletes()).toEqual(['a.md'])
})

it('is not misled by a template that two notes share', async () => {
  const v = new Vault()
  const template = 'title\ndate\ntags\nbody\n'
  await v.synced('a.md', `${template}a\n`, true)
  await v.synced('b.md', `${template}b\n`, true)
  await v.write(' b.md', `${template}b\nmore\n`)
  const previous = () => Promise.reject(new Error('nothing is downloaded to compare'))
  expect(await v.deletes({ previous })).toEqual(['a.md'])
})

it('forgets what it held once the file under the name is another one', async () => {
  const v = new Vault()
  await v.synced('a.bin', 'aaa', true)
  await v.synced('b.bin', 'bbbbb')
  await v.write(' x.bin', 'aaa')
  expect(await v.deletes()).toEqual([])
  await v.fs.remove(' x.bin')
  await v.fs.move('b.bin', ' x.bin')
  expect(await v.deletes()).toEqual(['a.bin'])
})

it('holds a file it cannot tell apart only until the other can be read', async () => {
  const v = new Vault()
  await v.synced('a.bin', 'old', true)
  await v.synced('longer.bin', 'other size', true)
  await v.write(' x.bin', 'xyz')
  const unlock = v.lock(' x.bin')
  expect(await v.deletes()).toEqual(['longer.bin'])
  unlock()
  expect(await v.deletes()).toEqual(['a.bin', 'longer.bin'])
})

it('holds nothing more for an unreadable file that has its old name', async () => {
  const v = new Vault()
  await v.synced('a.bin', 'old', true)
  await v.synced('b.bin', 'xyz', true)
  await v.write(' a.bin', 'old')
  v.lock(' a.bin')
  expect(await v.deletes()).toEqual(['b.bin'])
})

it('prefers a rename the wire takes, and keeps one that valid copies make ambiguous', async () => {
  const v = new Vault()
  await v.synced('a.md', 'one\ntwo\n', true)
  await v.write('moved.md', 'one\ntwo\n')
  await v.write(' a.md', 'one\ntwo\n')
  expect((await v.scan()).ops).toEqual([
    { op: 'move', file_id: 'a.md', base_version_id: 'v-a.md', to_path: 'moved.md' },
  ])
  await v.write('copy.md', 'one\ntwo\n')
  await v.write(' a.md', 'one\ntwo\nthree\n')
  const { ops } = await v.scan()
  expect(ops.map((op) => op.op)).toEqual(['create', 'create'])
})

it('sends a plain rename as one while its twin has a name the wire refuses', async () => {
  const v = new Vault()
  await v.synced('a.bin', 'same', true)
  await v.synced('b.bin', 'same', true)
  await v.write(' a.bin', 'same')
  await v.write('c.bin', 'same')
  const found = await v.scan()
  expect(found.ops).toEqual([
    { op: 'move', file_id: 'b.bin', base_version_id: 'v-b.bin', to_path: 'c.bin' },
  ])
  expect(found.unsyncable).toEqual([{ path: ' a.bin', reason: 'leading space', keeps: ['a.bin'] }])
})

it('pairs no rename that is still ambiguous once a twin is held', async () => {
  const v = new Vault()
  for (const path of ['a.bin', 'b.bin', 'c.bin']) await v.synced(path, 'same', true)
  await v.write(' a.bin', 'same')
  await v.write('d.bin', 'same')
  expect((await v.scan()).ops.map((op) => op.op)).toEqual(['delete', 'delete', 'create'])
})

it('takes an empty file for another only with the same mtime', async () => {
  const v = new Vault()
  await v.synced('a.md', '', true)
  await v.write(' b.md', '', 1)
  expect(await v.deletes()).toEqual([])
  await v.write(' b.md', '', 99)
  expect(await v.deletes()).toEqual(['a.md'])
})

it('says nothing of hidden files, a folder icon or an ignored file that keeps nothing', async () => {
  const v = new Vault()
  await v.synced('a.md', 'one', true)
  await v.write('.a.md', 'one')
  await v.write('Folder/.git/ x', 'one')
  await v.write('.obsidian/plugins/sample/.hotreload', 'one')
  await v.write('Folder/Icon\r', '')
  await v.write('Ignored/ b.md', 'other')
  const found = await v.scan({}, (path) => path.startsWith('Ignored/'))
  expect(found.unsyncable).toEqual([])
  expect(found.ops.map((op) => op.op)).toEqual(['delete'])
})

it('holds them too when renames are not to be guessed', async () => {
  const v = new Vault()
  await v.synced('a.md', 'one', true)
  await v.synced('b.md', 'two', true)
  await v.write(' a.md', 'one')
  expect(await v.deletes({ pairMoves: false, revalidate: 'all' })).toEqual(['b.md'])
})
