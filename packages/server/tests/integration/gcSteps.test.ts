import { readFile, stat, writeFile } from 'node:fs/promises'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { createUser } from '../../src/access/tokens.js'
import { runAdmin } from '../../src/admin-cli/index.js'
import { createUploadManager } from '../../src/blobs/uploads.js'
import type { Dialect } from '../../src/db/connect.js'
import { runRetention, type RetentionDeps } from '../../src/history/retention.js'
import { generationPath } from '../../src/restoreGeneration.js'
import { PG_TEST_URL } from '../helpers/tempDb.js'
import { v2Server, type V2Server } from '../helpers/v2Server.js'
import { V2SyncClient } from '../helpers/v2SyncClient.js'

/** While set, the checkpoint's own disk is full: its file can be made, and nothing written to it. */
const disk = vi.hoisted(() => ({ full: false }))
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
  return { ...fs, open, default: { ...fs, open } }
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
}

describe('gc steps (sqlite)', () => gcSteps('sqlite'))
describe.skipIf(!PG_TEST_URL)('gc steps (pg)', () => gcSteps('pg'))
