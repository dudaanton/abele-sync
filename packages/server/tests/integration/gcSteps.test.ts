import { randomUUID } from 'node:crypto'
import { chmod, mkdir, readdir, readFile, stat, utimes, writeFile } from 'node:fs/promises'
import { basename, dirname, join } from 'node:path'
import SqliteDatabase from 'better-sqlite3'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { createUser } from '../../src/access/tokens.js'
import { runAdmin } from '../../src/admin-cli/index.js'
import { BlobStore } from '../../src/blobs/store.js'
import { createUploadManager } from '../../src/blobs/uploads.js'
import { createDb, type Dialect } from '../../src/db/connect.js'
import { runRetention, type RetentionDeps } from '../../src/history/retention.js'
import { generationPath } from '../../src/restoreGeneration.js'
import { PG_TEST_URL } from '../helpers/tempDb.js'
import { v2Server, type V2Server } from '../helpers/v2Server.js'
import { V2SyncClient } from '../helpers/v2SyncClient.js'

/**
 * While `full`, the checkpoint's own disk is: its file can be made, and nothing written to it.
 * The folder `failing` opens, and cannot be read past its first entry.
 */
const disk = vi.hoisted(() => ({ full: false, failing: '' }))
vi.mock('node:fs/promises', async (original) => {
  const fs = await original<typeof import('node:fs/promises')>()
  const open: typeof fs.open = async (path, ...rest) => {
    const handle = await fs.open(path, ...rest)
    if (disk.full && /\.restore-head\.json\..*\.tmp$/.test(String(path)))
      handle.writeFile = async () => {
        throw Object.assign(new Error('ENOSPC: no space left on device, write'), { code: 'ENOSPC' })
      }
    return handle
  }
  const opendir: typeof fs.opendir = async (path, ...rest) => {
    const dir = await fs.opendir(path, ...rest)
    if (String(path) !== disk.failing) return dir
    const read = dir[Symbol.asyncIterator].bind(dir)
    dir[Symbol.asyncIterator] = async function* () {
      for await (const entry of read()) {
        yield entry
        throw Object.assign(new Error('EIO: i/o error, scandir'), { code: 'EIO' })
      }
    }
    return dir
  }
  return { ...fs, open, opendir, default: { ...fs, open, opendir } }
})

const DAY_MS = 24 * 60 * 60 * 1000
const LONG_AGO = '2020-01-01T00:00:00.000Z'

function gcSteps(dialect: Dialect): void {
  let server: V2Server
  let logged: ReturnType<typeof vi.spyOn>

  beforeEach(async () => {
    disk.full = false
    logged = vi.spyOn(console, 'error').mockImplementation(() => undefined)
    server = await v2Server(dialect)
  })
  afterEach(async () => {
    disk.full = false
    disk.failing = ''
    logged.mockRestore()
    await server.close()
  })

  const cli = async (...args: string[]) => {
    const lines: string[] = []
    const errors: string[] = []
    const code = await runAdmin(
      args,
      {
        ABELE_DATABASE_URL: server.databaseUrl,
        ABELE_BLOB_DIR: server.config.blobDir,
        ABELE_MASTER_KEY: 'ab'.repeat(32),
        ABELE_TOKEN_PEPPER: server.config.tokenPepper,
      },
      { log: (s) => lines.push(s), error: (s) => errors.push(s) }
    )
    return { code, lines, errors }
  }
  const deps = (): RetentionDeps => ({
    db: server.db,
    dialect,
    store: server.store,
    uploads: createUploadManager({
      config: server.config,
      db: server.db,
      store: server.store,
      dialect,
    }),
    idempotencyTtlMs: DAY_MS,
    now: () => new Date(),
  })
  /** A blob whose last version is long gone. */
  const released = async (text: string) => {
    const { sha, size } = await server.store.put(Buffer.from(text))
    await server.db
      .insertInto('blobs')
      .values({
        sha,
        size,
        refs: 0,
        storage_ref: server.store.pathFor(sha),
        created_at: LONG_AGO,
        last_referenced_at: LONG_AGO,
      })
      .execute()
    return sha
  }
  /** An upload given up on long ago, and a receipt of a token that is no more. */
  const leftovers = async () => {
    await server.db
      .insertInto('uploads')
      .values({
        id: 'abandoned',
        sha: 'ab'.repeat(32),
        size: 10,
        part_size: 10,
        parts_received: '[]',
        created_at: LONG_AGO,
        last_active_at: LONG_AGO,
        vault_id: null,
        device_id: null,
        completing_at: null,
      })
      .execute()
    await server.db
      .insertInto('idempotency')
      .values({
        actor_id: 'gone',
        key: 'old',
        request_hash: 'x',
        status: 200,
        response: '{}',
        created_at: LONG_AGO,
      })
      .execute()
  }
  const checkpoint = () => generationPath(server.config.blobDir)
  /** The checkpoint still names a vault that was purged. */
  const outdatedCheckpoint = async () => {
    const value = JSON.parse(await readFile(checkpoint(), 'utf8'))
    value.heads['purged-vault'] = { seq: 1, digest: 'x' }
    await writeFile(checkpoint(), JSON.stringify(value))
  }
  const heads = async () => Object.keys(JSON.parse(await readFile(checkpoint(), 'utf8')).heads)

  it('frees blobs when the restore checkpoint cannot be written, and says it did not finish', async () => {
    const dead = await released('released')
    const stray = (await server.store.put(Buffer.from('never had a row'))).sha
    await leftovers()
    await outdatedCheckpoint()

    disk.full = true
    const full = await cli('gc', '--json')
    expect(await server.store.has(dead)).toBe(false)
    expect(await server.store.has(stray)).toBe(false)
    expect(JSON.parse(full.lines.join(''))).toMatchObject({
      blobs_removed: 1,
      unreferenced_removed: 1,
      uploads_swept: 1,
      idempotency_swept: 1,
      failed: ['restore checkpoint'],
    })
    expect(full.code).toBe(1)
    expect(full.errors.join('\n')).toContain('restore checkpoint')
    expect(String(logged.mock.calls)).toContain('ENOSPC')
    expect(await heads()).toContain('purged-vault')

    disk.full = false
    const after = await cli('gc', '--json')
    expect(after).toMatchObject({ code: 0, errors: [] })
    expect(JSON.parse(after.lines.join('')).failed).toEqual([])
    expect(await heads()).not.toContain('purged-vault')
  })

  it('leaves the checkpoint file alone when no vault has gone', async () => {
    const before = await stat(checkpoint(), { bigint: true })
    expect((await runRetention(deps())).failed).toEqual([])
    const after = await stat(checkpoint(), { bigint: true })
    expect([after.ino, after.mtimeNs]).toEqual([before.ino, before.mtimeNs])
  })

  it('frees the blobs of a purged vault when the restore checkpoint cannot be written', async () => {
    const token = (
      await createUser(
        { db: server.db, pepper: server.config.tokenPepper, dialect },
        'Owner',
        server.address
      )
    ).token
    const owner = new V2SyncClient(token)
    await owner.create('Note.md', 'purged with its vault')
    const { blob_sha } = await server.db
      .selectFrom('versions')
      .select('blob_sha')
      .where('blob_sha', 'is not', null)
      .executeTakeFirstOrThrow()
    const id = (await owner.json('/connection')).space_id

    disk.full = true
    const purge = await cli('--json', 'vaults', 'delete', id, '--now', '--confirm-purge', '--yes')
    expect(await server.store.has(blob_sha!)).toBe(false)
    expect(JSON.parse(purge.lines.join(''))).toMatchObject({ status: 'purged', blobs_removed: 1 })
    expect(purge.code).toBe(1)
    expect(purge.errors.join('\n')).toContain('ENOSPC')
  })

  it('runs every other step when one of them fails', async () => {
    const dead = await released('released')
    await leftovers()
    await outdatedCheckpoint()
    const all = deps()
    all.uploads.sweep = async () => {
      throw new Error('uploads would not be swept')
    }
    const report = await runRetention(all)
    expect(report).toMatchObject({
      blobs_removed: 1,
      uploads_swept: 0,
      idempotency_swept: 1,
      failed: ['uploads'],
    })
    expect(await server.store.has(dead)).toBe(false)
    expect(await heads()).not.toContain('purged-vault')
    expect(String(logged.mock.calls)).toContain('uploads would not be swept')
  })

  it('steps over an unreferenced blob it cannot claim, and goes on', async () => {
    const shas = []
    for (const text of ['one', 'two', 'three'])
      shas.push((await server.store.put(Buffer.from(text))).sha)
    await leftovers()
    const all = deps()
    const stuck = shas[0]!
    all.store = new (class extends BlobStore {
      override pathFor(sha: string) {
        if (sha === stuck) throw new Error('this one is stuck')
        return super.pathFor(sha)
      }
    })(server.config.blobDir, server.config.masterKey)
    const report = await runRetention(all)
    expect(report).toMatchObject({ unreferenced_removed: 2, uploads_swept: 1, failed: [] })
    expect(await server.store.has(stuck)).toBe(true)
    expect(String(logged.mock.calls)).toContain(stuck)
  })

  it.skipIf(dialect === 'pg')(
    'goes on when the live server commits between the look and the claim',
    async () => {
      for (const text of ['one', 'two', 'three']) await server.store.put(Buffer.from(text))
      await leftovers()
      const file = server.databaseUrl.slice('sqlite://'.length)
      // The server's own connection stands beside the one the command opens.
      const live = new SqliteDatabase(file)
      const own = createDb(server.databaseUrl)
      let raced = false
      const store = new (class extends BlobStore {
        override pathFor(sha: string) {
          // Asked for between the read and the write of the claim.
          if (!raced) {
            raced = true
            live.prepare("update idempotency set response = '{ }'").run()
          }
          return super.pathFor(sha)
        }
      })(server.config.blobDir, server.config.masterKey)
      try {
        const report = await runRetention({ ...deps(), db: own.db, store })
        expect(raced).toBe(true)
        expect(String(logged.mock.calls)).toMatch(/SQLITE_BUSY|database is locked/)
        expect(report).toMatchObject({
          unreferenced_removed: 2,
          uploads_swept: 1,
          idempotency_swept: 1,
          failed: [],
        })
        // Nothing was lost: the next run takes the one it stepped over.
        expect((await runRetention(deps())).unreferenced_removed).toBe(1)
      } finally {
        live.close()
        await own.close()
      }
    }
  )

  it('removes temporary files a power cut left, and only those', async () => {
    const { sha } = await server.store.put(Buffer.from('kept'))
    await server.db
      .insertInto('blobs')
      .values({
        sha,
        size: 4,
        refs: 1,
        storage_ref: server.store.pathFor(sha),
        created_at: LONG_AGO,
        last_referenced_at: LONG_AGO,
      })
      .execute()
    const blob = server.store.pathFor(sha)
    const old = new Date(Date.now() - 2 * DAY_MS)
    const place = async (path: string, stale: boolean) => {
      await mkdir(dirname(path), { recursive: true })
      await writeFile(path, 'half')
      if (stale) await utimes(path, old, old)
      return path
    }
    const gone = [
      await place(`${blob}.tmp-abcd`, true),
      await place(`${checkpoint()}.${randomUUID()}.tmp`, true),
    ]
    const kept = [
      await place(`${blob}.tmp-ef01`, false),
      await place(`${checkpoint()}.${randomUUID()}.tmp`, false),
      await place(join(dirname(blob), 'notes.tmp-abcd'), true),
      await place(`${checkpoint()}.saved.tmp`, true),
    ]
    await utimes(blob, old, old)

    const report = await runRetention(deps())
    expect(report).toMatchObject({ temporaries_removed: 2, failed: [] })
    const there = (path: string) =>
      stat(path).then(
        () => true,
        () => false
      )
    for (const path of gone) expect(await there(path), path).toBe(false)
    for (const path of [...kept, blob, checkpoint()]) expect(await there(path), path).toBe(true)
  })

  it.skipIf(process.getuid?.() === 0)(
    'names the steps that could not read a folder of the store, and frees the rest',
    async () => {
      const shas = []
      for (const text of ['one', 'two', 'three'])
        shas.push((await server.store.put(Buffer.from(text))).sha)
      const [closed, ...open] = shas.sort()
      const parts = join(server.config.blobDir, 'uploads')
      await mkdir(parts, { recursive: true })
      const folders = [dirname(server.store.pathFor(closed!)), parts]
      try {
        for (const folder of folders) await chmod(folder, 0o000)
        const gc = await cli('gc', '--json')
        expect(gc.code).toBe(1)
        expect(JSON.parse(gc.lines.join(''))).toMatchObject({
          unreferenced_removed: 2,
          failed: ['temporary files', 'unreferenced blobs', 'uploads'],
        })
        expect(String(logged.mock.calls)).toContain('EACCES')
        for (const sha of open) expect(await server.store.has(sha)).toBe(false)
      } finally {
        for (const folder of folders) await chmod(folder, 0o700)
      }
      expect(await runRetention(deps())).toMatchObject({ unreferenced_removed: 1, failed: [] })
    }
  )

  it.each(['the store', 'a folder of the store'])(
    'goes on with the other folders when reading %s fails partway',
    async (where) => {
      const shas = []
      for (const text of ['one', 'two', 'three'])
        shas.push((await server.store.put(Buffer.from(text))).sha)
      const folder = dirname(server.store.pathFor(shas[0]!))
      disk.failing = where === 'the store' ? server.config.blobDir : folder
      const report = await runRetention(deps())
      expect(report.failed).toEqual(['temporary files', 'unreferenced blobs'])
      expect(String(logged.mock.calls)).toContain('EIO')
      // What came off is counted, whatever could not be read.
      const left = []
      for (const sha of shas) if (await server.store.has(sha)) left.push(sha)
      expect(report.unreferenced_removed).toBe(shas.length - left.length)
      // The folder's one entry was read before it failed, so nothing was missed.
      if (where !== 'the store') expect(left).toEqual([])
      disk.failing = ''
      expect(await runRetention(deps())).toMatchObject({
        unreferenced_removed: left.length,
        failed: [],
      })
    }
  )

  it('leaves no temporary checkpoint behind when its write fails', async () => {
    await outdatedCheckpoint()
    disk.full = true
    await runRetention(deps())
    const beside = await readdir(dirname(checkpoint()))
    expect(beside.filter((name) => name.startsWith(`${basename(checkpoint())}.`))).toEqual([])
  })
}

describe('gc steps (sqlite)', () => gcSteps('sqlite'))
describe.skipIf(!PG_TEST_URL)('gc steps (pg)', () => gcSteps('pg'))
