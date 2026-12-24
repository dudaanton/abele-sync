import { afterAll, beforeAll, describe, expect, it } from 'vitest'
import { selectiveDefaults } from '../legacy/index.js'
import { serverHarness, type Harness } from '../helpers/harness.js'
import { Device, converge } from '../helpers/device.js'
import { shaOf } from '../helpers/seed.js'
import { APP, CONFIG } from '../helpers/deferPair.js'

/**
 * The feed read again from an old position. The server hands out every event it ever had, a page
 * at a time, so an old version of a file arrives long before the page that carries the newest:
 * what this device already has as the server has it must not be fetched, written, moved or removed.
 */

let h: Harness, account: string
beforeAll(async () => {
  h = await serverHarness()
  account = (await h.account()).accountToken
})
afterAll(async () => {
  await h.close()
})

/** Every change made to a public path of this disk, and every blob asked of the server. */
function watched(device: Device) {
  const touched: string[] = []
  const fetched: string[] = []
  const conditional = device.fs.conditionalFile.bind(device.fs)
  device.fs.conditionalFile = async (op) => {
    if (!op.path.startsWith('.abele-sync/')) touched.push(`${op.effect.kind} ${op.path}`)
    return conditional(op)
  }
  const blob = device.client.getBlob.bind(device.client)
  device.client.getBlob = async (sha) => {
    fetched.push(sha)
    return blob(sha)
  }
  return { touched, fetched }
}

/** Two events to a feed page, as a long history is to pages of a thousand. */
function shortPages(device: Device, onPage: (since: number) => void = () => {}): void {
  const changes = device.client.changes.bind(device.client)
  device.client.changes = async (since) => {
    onPage(since)
    return changes(since, 2)
  }
}

/** A device with a history behind each of its files, all of it made here and pushed. */
async function history(name: string) {
  const { vaultId } = await h.vault(account, name)
  const token = async (device: string) => (await h.device(account, vaultId, device)).deviceToken
  const a = new Device(h, vaultId, await token('a'), 'a')
  const b = new Device(h, vaultId, await token('b'), 'b')
  await a.write('note.md', 'one\n')
  await a.write('old name.md', 'moved text\n')
  await a.write('gone.md', 'deleted text\n')
  await a.write('Skipped/x.md', 'x\n')
  await a.sync()
  await a.mv('old name.md', 'new name.md')
  await a.sync()
  await a.rm('gone.md')
  await a.sync()
  for (let n = 0; n < 4; n++) {
    await a.write(`other ${n}.md`, `other ${n}\n`)
    await a.sync()
  }
  await a.write('note.md', 'two\n')
  await a.sync()
  await b.sync()
  const settled = ['Skipped/x.md', 'new name.md', 'note.md']
  for (let n = 0; n < 4; n++) settled.push(`other ${n}.md`)
  return { vaultId, a, b, settled: settled.sort() }
}

/** A skipped folder taken back after one of its files was deleted here: the feed from 0. */
async function takenBack(vaultId: string, a: Device): Promise<Device> {
  a.selective.excludedFolders = ['Skipped']
  await a.rescan()
  await a.rm('Skipped/x.md')
  await a.engine.stop()
  return new Device(h, vaultId, a.deviceToken, 'a', {
    selective: selectiveDefaults(),
    fs: a.fs,
    state: a.state,
  })
}

describe('old feed pages read again', () => {
  it.each(['this build', 'an earlier build'] as const)(
    'touch nothing the server and this device agree on, over a ledger kept by %s',
    async (build) => {
      const { vaultId, a, b, settled } = await history(`replay-${build}`)
      const next = await takenBack(vaultId, a)
      if (build === 'an earlier build')
        for (const key of next.state.metadataKeys('pull-applied:'))
          await next.state.setMeta(key, null)
      const { touched, fetched } = watched(next)
      const pages: number[] = []
      shortPages(next, (since) => pages.push(since))
      await next.engine.recordScope()
      await next.sync()

      expect(pages).toContain(0)
      expect(pages.length).toBeGreaterThan(4)
      expect(touched).toEqual(['write Skipped/x.md'])
      expect(fetched).toEqual([await shaOf('x\n')])
      expect(next.paths()).toEqual(settled)
      expect(await next.text('note.md')).toBe('two\n')
      await converge(next, b)
    }
  )

  it('leave the newest text alone when the app stops between two of them', async () => {
    const { vaultId, a, b, settled } = await history('replay-stopped')
    const next = await takenBack(vaultId, a)
    for (const key of next.state.metadataKeys('pull-applied:')) await next.state.setMeta(key, null)
    let replaying = 0
    shortPages(next, (since) => {
      if (since < 6 && ++replaying > 2) throw new Error('the connection went')
    })
    await next.engine.recordScope()
    await expect(next.sync()).rejects.toThrow('the connection went')
    expect(await next.text('note.md')).toBe('two\n')
    expect(next.has('old name.md')).toBe(false)
    expect(await next.cursor()).toBeGreaterThan(0)
    await next.engine.stop()

    const last = new Device(h, vaultId, a.deviceToken, 'a', { fs: a.fs, state: a.state })
    const { touched, fetched } = watched(last)
    shortPages(last)
    await last.engine.recordScope()
    await last.sync()
    expect(touched).toEqual([])
    expect(fetched).toEqual([])
    expect(last.paths()).toEqual(settled)
    await converge(last, b)
  })

  it('do not undo what was pushed since, when an older change kept the position back', async () => {
    const { a, b, settled } = await history('replay-held')
    const { touched, fetched } = watched(a)
    shortPages(a)
    await a.state.setCursor(1)
    await a.sync()
    expect(touched).toEqual([])
    expect(fetched).toEqual([])
    expect(a.paths()).toEqual(settled)
    await converge(a, b)
  })

  it('still bring what another device changed after the walk began', async () => {
    const { vaultId, a, b } = await history('replay-racing')
    const next = await takenBack(vaultId, a)
    shortPages(next)
    const manifest = next.client.manifest.bind(next.client)
    let raced = false
    next.client.manifest = async (...args) => {
      const page = await manifest(...args)
      if (!raced) {
        raced = true
        await b.write('note.md', 'three\n')
        await b.write('gone.md', 'back again\n')
        await b.rm('other 1.md')
        await b.sync()
      }
      return page
    }
    await next.engine.recordScope()
    await next.sync()
    expect(raced).toBe(true)
    expect(await next.text('note.md')).toBe('three\n')
    expect(await next.text('gone.md')).toBe('back again\n')
    expect(next.has('other 1.md')).toBe(false)
    await converge(next, b)
  })

  it('do not take a restored settings file out of what waits for the host', async () => {
    const { vaultId } = await h.vault(account, 'replay-deferred')
    const token = async (device: string) => (await h.device(account, vaultId, device)).deviceToken
    const b = new Device(h, vaultId, await token('b'), 'b')
    const a = new Device(h, vaultId, await token('a'), 'a', { defer: CONFIG })
    await b.write(APP, '{"a":1}')
    await b.write('note.md', 'one\n')
    await b.sync()
    const { items } = await b.client.manifest(null)
    const { file_id: fileId } = items.find((item) => item.path === APP)!
    await a.sync()
    expect((await a.engine.deferred()).map(({ op, path }) => [op, path])).toEqual([['create', APP]])
    await b.rm(APP)
    await b.sync()
    for (const n of [0, 1, 2]) {
      await b.write(`other ${n}.md`, `other ${n}\n`)
      await b.sync()
    }
    await b.client.restoreDeleted(fileId)
    await b.sync()
    expect(await b.text(APP)).toBe('{"a":1}')

    const pages: number[] = []
    shortPages(a, (since) => pages.push(since))
    await a.rescan()
    expect(pages.length).toBeGreaterThan(2)
    await a.engine.applyDeferred()
    expect(await a.text(APP)).toBe('{"a":1}')
    await converge(a, b)
  })

  /**
   * Settings both have, changed on B and then put back as they were, with feed pages between the
   * two. A has the vault walked again: the walk adopts the newest version, then the feed is read
   * from before the change.
   */
  async function putBack(name: string, how: 'deleted' | 'edited') {
    const { vaultId } = await h.vault(account, name)
    const token = async (device: string) => (await h.device(account, vaultId, device)).deviceToken
    const b = new Device(h, vaultId, await token('b'), 'b')
    const a = new Device(h, vaultId, await token('a'), 'a', { defer: CONFIG })
    await b.write(APP, '{"a":1}')
    await b.write('note.md', 'one\n')
    await b.sync()
    await a.sync()
    await a.engine.applyDeferred()
    expect(await a.text(APP)).toBe('{"a":1}')
    const { fileId, versionId } = (await a.state.get(APP))!
    if (how === 'deleted') await b.rm(APP)
    else await b.write(APP, '{"a":2}')
    await b.sync()
    const since = await b.cursor()
    for (const n of [0, 1, 2]) {
      await b.write(`other ${n}.md`, `other ${n}\n`)
      await b.sync()
    }
    if (how === 'deleted') await b.client.restoreDeleted(fileId)
    else await b.write(APP, '{"a":1}')
    await b.sync()
    const old = (await b.client.changes(0)).items.find(
      (item) => item.file_id === fileId && item.seq > 2 && item.seq <= since
    )!
    const pages: number[] = []
    shortPages(a, (from) => pages.push(from))
    await a.rescan()
    expect(pages.length).toBeGreaterThan(2)
    const now = (await a.state.get(APP))!.versionId
    expect(now).not.toBe(versionId)
    expect(now).toBe((await b.state.get(APP))?.versionId)
    return { a, b, old, now }
  }

  /** The settings deleted here go on the server and on the other device too. */
  async function deletedHere(a: Device, b: Device): Promise<void> {
    await a.rm(APP)
    await a.sync()
    expect((await a.client.manifest(null)).items.map((item) => item.path)).not.toContain(APP)
    await converge(a, b)
    expect(b.has(APP)).toBe(false)
  }

  it.each(['deleted', 'edited'] as const)(
    'do not ask the host about settings %s once and put back since, nor lose their delete here',
    async (how) => {
      const { a, b } = await putBack(`replay-put-back-${how}`, how)
      expect(await a.engine.deferred()).toEqual([])
      expect(await a.text(APP)).toBe('{"a":1}')
      await deletedHere(a, b)
    }
  )

  it('let go of an old delete an earlier build filed against the restored settings', async () => {
    const { a, b, old, now } = await putBack('replay-put-back-filed', 'deleted')
    expect(old.op).toBe('delete')
    await a.state.setMeta(
      'deferred-changes',
      JSON.stringify({ staged: [{ change: old, base: now }] })
    )
    expect(await a.engine.deferred()).toEqual([old])
    await deletedHere(a, b)
  })

  it('fetch nothing deleted since when the walk itself was cut off between two pages', async () => {
    const { vaultId, a, b, settled } = await history('replay-cut-walk')
    const next = await takenBack(vaultId, a)
    for (const key of next.state.metadataKeys('pull-applied:')) await next.state.setMeta(key, null)
    const shortWalk = (device: Device, onPage: (page: number) => void = () => {}) => {
      const manifest = device.client.manifest.bind(device.client)
      let pages = 0
      device.client.manifest = async (cursor) => {
        onPage(++pages)
        return manifest(cursor, 2)
      }
    }
    shortWalk(next, (page) => {
      if (page === 3) throw new Error('the connection went')
    })
    shortPages(next)
    await next.engine.recordScope()
    await expect(next.sync()).rejects.toThrow('the connection went')
    expect(await next.cursor()).toBe(0)
    await next.engine.stop()

    const last = new Device(h, vaultId, a.deviceToken, 'a', { fs: a.fs, state: a.state })
    const { touched, fetched } = watched(last)
    const skipped = await shaOf('x\n')
    const pages: number[] = []
    shortWalk(last)
    shortPages(last, (since) => pages.push(since))
    await last.engine.recordScope()
    await last.sync()
    expect(pages).toContain(0)
    expect(touched.filter((one) => !one.endsWith('Skipped/x.md'))).toEqual([])
    expect(fetched.filter((sha) => sha !== skipped)).toEqual([])
    expect(last.has('gone.md')).toBe(false)
    expect(last.paths()).toEqual(settled)
    await converge(last, b)
  })
})
