import { expect, it } from 'vitest'
import { FileRetries } from '../../src/fileRetry.js'
import { retentionSnapshot } from '../../src/removalRetention.js'
import { MAX_CHUNK_BYTES } from '../../src/streaming.js'
import { acceptanceFixture } from './fixture.js'
import { V2SyncClient } from '@abele/sync-server/tests/helpers/v2SyncClient.js'

/** Long enough to go through a stage on the disk rather than be written in one piece. */
const LONG = 'long '.repeat(MAX_CHUNK_BYTES / 4)

/** A shared folder on one device, and the connection of its owner. */
async function shared() {
  const f = await acceptanceFixture()
  const owner = new V2SyncClient(f.roots[0]!.token)
  const directory = (await owner.commit([{ op: 'mkdir', path: 'Shared' }])).results[0]!
  if (directory.status === 'rejected') throw new Error(directory.message)
  const share = await owner.share(directory.file_id)
  const b = f.devices[1]!
  await b.disconnect('server-1')
  await b.disconnect('server-2')
  await b.paste(share.token, 'shared')
  const create = async (path: string, text: string) => {
    const file = await owner.create(path, text)
    if (file.status === 'rejected') throw new Error(file.message)
    return file
  }
  const withdraw = async (file: { file_id: string; version_id: string }, to: string) =>
    owner.commit([
      { op: 'move', file_id: file.file_id, base_version_id: file.version_id, to_path: to },
    ])
  const state = () => b.connection('shared').binding.state
  /** The download of `file` cut off by the app closing: a stage, its intent, no public file. */
  const interrupted = async (file: { file_id: string; path: string }) => {
    b.connection('shared').binding.client.openVersion = async () => {
      throw new TypeError('the app closed')
    }
    await expect(b.sync('shared')).rejects.toThrow()
    const intent = JSON.parse((await state().getMeta(`pull-write:${file.file_id}`))!)
    expect(intent.stageId).toBeTypeOf('string')
    expect(await b.fs.stat(file.path)).toBeNull()
  }
  const settled = async () => {
    expect(await state().metadataKeys('pull-write:')).toEqual([])
    expect(await state().metadataKeys('file-retry:')).toEqual([])
    expect(await state().getMeta('pull-held-progress')).toBeNull()
    expect(await state().getCursor()).toBe((await owner.manifest()).cursor)
  }
  return { f, owner, b, create, withdraw, state, interrupted, settled }
}

it.each(['at once', 'after an earlier build gave up on it'] as const)(
  'an interrupted download withdrawn from the share does not hold back later removals (%s)',
  async (when) => {
    const s = await shared()
    try {
      const other = await s.create('Shared/Other.md', 'other\n')
      await s.b.sync('shared')
      const long = await s.create('Shared/Long.bin', LONG)
      await s.interrupted(long)
      await s.withdraw(long, 'Private/Long.bin')
      await s.withdraw(other, 'Private/Other.md')
      if (when !== 'at once') {
        let now = Date.now()
        const retries = new FileRetries(
          s.state(),
          () => now,
          () => {}
        )
        for (let n = 0; n < 3; n++, now += 300_000)
          await retries.failed(
            'Shared/Long.bin',
            'recovery',
            new Error('no file in this scope'),
            false,
            undefined,
            `pull-write:${long.file_id}`
          )
        expect(retries.list()[0]).toMatchObject({ quarantined: true, attempts: 3 })
      }
      await s.b.restart()
      await s.b.sync('shared')

      expect(await s.b.fs.stat('Shared/Long.bin')).toBeNull()
      expect(await s.b.fs.stat('Shared/Other.md')).toBeNull()
      await s.settled()
    } finally {
      await s.f.close()
    }
  }
)

it('captures a second departure after the same bytes return to the share', async () => {
  const s = await shared()
  try {
    const path = 'Shared/Again.md'
    const file = await s.create(path, 'same bytes\n')
    await s.b.sync('shared')
    const move = async (version: { file_id: string; version_id: string }, to: string) => {
      const result = (await s.withdraw(version, to)).results[0]!
      expect(result.status).toBe('applied')
      if (result.status !== 'applied') throw new Error('move did not apply')
      return result
    }
    const departed = await move(file, 'Private/Again.md')
    await s.b.sync('shared')
    expect(await s.b.fs.stat(path)).toBeNull()
    const returned = await move(departed, path)
    await s.b.sync('shared')
    expect(await s.b.text(path)).toBe('same bytes\n')
    await move(returned, 'Private/Again.md')
    await s.b.sync('shared')
    expect(await s.b.fs.stat(path)).toBeNull()
    expect((await s.owner.manifest()).items.filter((row) => row.path === path)).toEqual([])
    const captures = (await retentionSnapshot(s.b.fs)).filter((row) => row.path === path)
    expect(captures.map((row) => row.phase)).toEqual(['committed', 'committed'])
    for (const capture of captures) expect(await s.b.text(capture.victim)).toBe('same bytes\n')
  } finally {
    await s.f.close()
  }
})

it('scans an unchanged folder after a departure without opening retention history', async () => {
  const s = await shared()
  try {
    const file = await s.create('Shared/Gone.md', 'retained bytes\n')
    await s.b.sync('shared')
    await s.withdraw(file, 'Private/Gone.md')
    await s.b.sync('shared')
    expect(await s.b.fs.stat(file.path)).toBeNull()
    const { client } = s.b.connection('shared').binding
    const scan = client.scanLocal!.bind(client)
    let maintenanceReads = 0
    let scanReads = 0
    let scanning = false
    const fs = s.b.fs
    const read = fs.openRead.bind(fs)
    fs.openRead = async (path, ...args) => {
      if (path === '.abele-sync/retained-removals/summary.json') {
        if (scanning) scanReads++
        else maintenanceReads++
      }
      return read(path, ...args)
    }
    client.scanLocal = async (...args) => {
      scanning = true
      try {
        return await scan(...args)
      } finally {
        scanning = false
      }
    }
    await s.b.sync('shared')
    expect(maintenanceReads).toBeGreaterThan(0)
    expect(scanReads).toBe(0)
  } finally {
    await s.f.close()
  }
})

it('an interrupted download whose version the server no longer keeps gives way to the newer one', async () => {
  const s = await shared()
  try {
    const long = await s.create('Shared/Long.bin', LONG)
    await s.interrupted(long)
    const newer = LONG.toUpperCase()
    const blob = await s.owner.upload(Buffer.from(newer))
    await s.owner.commit([
      {
        op: 'modify',
        file_id: long.file_id,
        base_version_id: long.version_id,
        ...blob,
        mtime: Date.now(),
      },
    ])
    await s.f.servers[0]!.db.deleteFrom('scope_versions')
      .where('version_id', '=', long.version_id)
      .execute()
    await s.b.restart()
    await s.b.sync('shared')
    expect(await s.b.text('Shared/Long.bin')).toBe(newer)
    await s.settled()
  } finally {
    await s.f.close()
  }
})

it('a file withdrawn while its download is starting settles without a restart', async () => {
  const s = await shared()
  try {
    const other = await s.create('Shared/Other.md', 'other\n')
    await s.b.sync('shared')
    const long = await s.create('Shared/Long.bin', LONG)
    const engine = s.b.connection('shared').binding.client
    const open = engine.openVersion!.bind(engine)
    let withdrawn = false
    engine.openVersion = async (...args) => {
      if (!withdrawn) {
        withdrawn = true
        await s.withdraw(long, 'Private/Long.bin')
        await s.withdraw(other, 'Private/Other.md')
      }
      return open(...args)
    }
    await s.b.sync('shared').catch(() => {})
    expect(withdrawn).toBe(true)
    await s.b.connection('shared').binding.engine.retryNow()
    await s.b.sync('shared')
    expect(await s.b.fs.stat('Shared/Long.bin')).toBeNull()
    expect(await s.b.fs.stat('Shared/Other.md')).toBeNull()
    await s.settled()
  } finally {
    await s.f.close()
  }
})
