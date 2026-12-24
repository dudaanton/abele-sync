import { sql } from 'kysely'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { createUser } from '../../src/access/tokens.js'
import { collectPurgedBlobs } from '../../src/access/vaultLifecycle.js'
import type { BlobStore } from '../../src/blobs/store.js'
import { createUploadManager } from '../../src/blobs/uploads.js'
import { createDb, type Db } from '../../src/db/connect.js'
import { runRetention } from '../../src/history/retention.js'
import { shaOf } from '../helpers/ops.js'
import { PG_TEST_URL } from '../helpers/tempDb.js'
import { v2Server, type V2Server } from '../helpers/v2Server.js'
import { V2SyncClient } from '../helpers/v2SyncClient.js'

/**
 * A collector has found nobody waiting on a blob and is about to remove its file when the same
 * bytes are uploaded. The upload must not be told it is done on the strength of that file.
 * Postgres only: on SQLite the collector is the one writer until its transaction ends.
 */
describe.skipIf(!PG_TEST_URL)('an upload of bytes being collected (pg)', () => {
  const bytes = Buffer.from('collected and uploaded at once')
  const sha = shaOf(bytes)
  const LONG_AGO = '2020-01-01T00:00:00.000Z'
  let server: V2Server
  let gc: Db
  let owner: V2SyncClient

  beforeEach(async () => {
    server = await v2Server('pg')
    gc = createDb(server.databaseUrl)
    const deps = { db: server.db, pepper: server.config.tokenPepper, dialect: 'pg' as const }
    owner = new V2SyncClient((await createUser(deps, 'Owner', server.address)).token)
    await server.store.put(bytes)
  })
  afterEach(async () => {
    await gc.close()
    await server.close()
  })

  /** A `blobs` row no version refers to any more. */
  const released = () =>
    server.db
      .insertInto('blobs')
      .values({
        sha,
        size: bytes.length,
        refs: 0,
        storage_ref: server.store.pathFor(sha),
        created_at: LONG_AGO,
        last_referenced_at: LONG_AGO,
      })
      .execute()
  const retention = (store: BlobStore) =>
    runRetention({
      db: gc.db,
      dialect: 'pg',
      store,
      uploads: createUploadManager({ config: server.config, db: gc.db, store, dialect: 'pg' }),
      idempotencyTtlMs: 24 * 60 * 60 * 1000,
      now: () => new Date(),
    })
  const collectors = {
    'gc of a stray file': retention,
    'gc of a released blob': async (store: BlobStore) => {
      await released()
      return retention(store)
    },
    'the purge of a vault': async (store: BlobStore) => {
      await released()
      return collectPurgedBlobs(gc.db, store, [sha])
    },
  }
  /** Everything of the upload but its last request, which is what is returned. */
  const uploaders = {
    'a completion': async () => {
      const { upload_id } = await owner.json(`/uploads/${sha}/begin`, 'POST', {
        size: bytes.length,
      })
      expect((await owner.request(`/uploads/${sha}/${upload_id}/0`, 'PUT', bytes)).status).toBe(204)
      return () => owner.request(`/uploads/${sha}/${upload_id}/complete`, 'POST', {})
    },
    'a simple upload': async () => () => owner.request(`/uploads/${sha}`, 'PUT', bytes),
  }
  /** Whether some session waits for an advisory lock; each server has a database of its own. */
  const waiting = async () => {
    const { rows } = await sql<{ waiting: boolean }>`select exists (
      select 1 from pg_locks where locktype = 'advisory' and not granted
        and database = (select oid from pg_database where datname = current_database())
    ) as waiting`.execute(gc.db)
    return rows[0]!.waiting
  }

  const cases = Object.keys(collectors).flatMap((collector) =>
    Object.keys(uploaders).map((uploader) => [collector, uploader] as const)
  ) as [keyof typeof collectors, keyof typeof uploaders][]
  it.each(cases)('%s leaves %s with its bytes', async (collector, uploader) => {
    const finish = await uploaders[uploader]()
    let letGo = () => {}
    const held = new Promise<void>((resolve) => (letGo = resolve))
    let arrived = () => {}
    const removing = new Promise<void>((resolve) => (arrived = resolve))
    const store = Object.create(server.store) as BlobStore
    store.delete = async (asked) => {
      arrived()
      await held
      await server.store.delete(asked)
    }
    const collecting = collectors[collector](store)
    let status: Promise<number> | undefined
    try {
      await Promise.race([
        removing,
        collecting.then(() => {
          throw new Error('the collector never came to remove the file')
        }),
      ])
      let answered = false
      status = finish().then((response) => {
        answered = true
        return response.status
      })
      // Either it waits for the collector, or it is done without having waited, which is the bug.
      await vi.waitFor(async () => expect(answered || (await waiting())).toBe(true), {
        timeout: 20_000,
        interval: 20,
      })
    } finally {
      letGo()
      await Promise.allSettled([collecting, status])
    }
    expect(await status).toBe(201)
    expect(await server.db.selectFrom('blob_uploads').select('sha').execute()).toEqual([{ sha }])
    expect(await server.store.intact(sha)).toBe(true)
  })
})
