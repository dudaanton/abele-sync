import { stat } from 'node:fs/promises'
import { sql } from 'kysely'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { createUser } from '../../src/access/tokens.js'
import { createUploadManager } from '../../src/blobs/uploads.js'
import { createDb, type Dialect } from '../../src/db/connect.js'
import { runRetention } from '../../src/history/retention.js'
import { withVaultLock } from '../../src/oplog/lock.js'
import { shaOf } from '../helpers/ops.js'
import { PG_TEST_URL } from '../helpers/tempDb.js'
import { v2Server, type V2Server } from '../helpers/v2Server.js'
import { V2SyncClient } from '../helpers/v2SyncClient.js'

/** The real file system, with every look at a file counted. */
vi.mock('node:fs/promises', async (original) => {
  const fs = await original<typeof import('node:fs/promises')>()
  const counted = vi.fn(fs.stat)
  return { ...fs, stat: counted, default: { ...fs, stat: counted } }
})

/**
 * The server dies between claiming a completion and finishing it; the next one picks it up, in
 * the background once it listens.
 */
function uploadStartup(dialect: Dialect): void {
  const PART = 1024
  const LONG_AGO = '2020-01-01T00:00:00.000Z'
  let server: V2Server
  let owner: V2SyncClient

  beforeEach(async () => {
    server = await v2Server(dialect)
    const deps = { db: server.db, pepper: server.config.tokenPepper, dialect }
    owner = new V2SyncClient((await createUser(deps, 'Owner', server.address)).token)
  })
  afterEach(async () => {
    vi.restoreAllMocks()
    await server.close()
  })

  const begin = (bytes: Buffer, client = owner) =>
    client.json(`/uploads/${shaOf(bytes)}/begin`, 'POST', {
      size: bytes.length,
      max_part_bytes: PART,
    })
  /** An upload that was claimed for completion with only these parts on disk. */
  const interrupted = async (bytes: Buffer, parts: number[], client = owner) => {
    const { upload_id } = await begin(bytes, client)
    for (const part of parts) {
      const response = await client.request(
        `/uploads/${shaOf(bytes)}/${upload_id}/${part}`,
        'PUT',
        bytes.subarray(part * PART, (part + 1) * PART)
      )
      expect(response.status).toBe(204)
    }
    await server.db
      .updateTable('uploads')
      .set({ completing_at: new Date().toISOString() })
      .where('id', '=', upload_id)
      .execute()
    return upload_id as string
  }
  /** An upload with all of its parts sent, not completed yet. */
  const sent = async (bytes: Buffer) => {
    const id = await interrupted(bytes, [0, 1])
    await server.db
      .updateTable('uploads')
      .set({ completing_at: null })
      .where('id', '=', id)
      .execute()
    return id
  }
  const complete = (bytes: Buffer, id: string) =>
    owner.request(`/uploads/${shaOf(bytes)}/${id}/complete`, 'POST', {})
  /** Run `meanwhile` while what `run` started is storing its bytes; answers what `run` did. */
  const whileStoring = async <T>(run: () => Promise<T>, meanwhile: () => Promise<void>) => {
    let letGo = () => {}
    const held = new Promise<void>((resolve) => (letGo = resolve))
    const put = server.store.putChunks.bind(server.store)
    const storing = vi.spyOn(server.store, 'putChunks').mockImplementation(async (sha, source) => {
      await held
      return put(sha, source)
    })
    const running = run()
    try {
      await vi.waitFor(() => expect(storing).toHaveBeenCalled(), { timeout: 5000 })
      await meanwhile()
    } finally {
      letGo()
    }
    return running
  }
  const uploads = () => server.db.selectFrom('uploads').select(['id', 'completing_at']).execute()
  /** Wait until no upload is claimed: every one was finished or handed back. */
  const recovered = () =>
    vi.waitFor(
      async () => expect((await uploads()).filter((row) => row.completing_at !== null)).toEqual([]),
      { timeout: 15_000, interval: 20 }
    )
  /** Restart, and run `meanwhile` while the recovery of these bytes is still storing them. */
  const whileRecovering = async (bytes: Buffer, meanwhile: () => Promise<void>) => {
    let letGo = () => {}
    const held = new Promise<void>((resolve) => (letGo = resolve))
    const put = server.store.putChunks.bind(server.store)
    const storing = vi.spyOn(server.store, 'putChunks').mockImplementation(async (sha, source) => {
      if (sha === shaOf(bytes)) await held
      return put(sha, source)
    })
    let listening = false
    const started = server.restart().then(() => (listening = true))
    try {
      await vi.waitFor(() => expect(storing).toHaveBeenCalled(), { timeout: 5000 })
      await vi.waitFor(() => expect(listening).toBe(true), { timeout: 5000 })
      await meanwhile()
    } finally {
      letGo()
      await started
    }
  }
  /** The database lets no claim go until it is allowed to again. */
  const refuseRelease = async () => {
    if (dialect === 'sqlite') {
      await sql`create trigger no_release before update of completing_at on uploads
        when new.completing_at is null
        begin select raise(abort, 'no release today'); end`.execute(server.db)
      return
    }
    await sql`create function no_release() returns trigger language plpgsql as
      $$ begin raise exception 'no release today'; end $$`.execute(server.db)
    await sql`create trigger no_release before update of completing_at on uploads
      for each row when (new.completing_at is null)
      execute function no_release()`.execute(server.db)
  }
  const allowRelease = () =>
    (dialect === 'sqlite'
      ? sql`drop trigger no_release`
      : sql`drop trigger no_release on uploads`
    ).execute(server.db)
  /** The database takes no new `blob_uploads` row until it is allowed to again. */
  const refuseEntry = async () => {
    if (dialect === 'sqlite') {
      await sql`create trigger no_entry before insert on blob_uploads
        begin select raise(abort, 'no entry today'); end`.execute(server.db)
      return
    }
    await sql`create function no_entry() returns trigger language plpgsql as
      $$ begin raise exception 'no entry today'; end $$`.execute(server.db)
    await sql`create trigger no_entry before insert on blob_uploads
      for each row execute function no_entry()`.execute(server.db)
  }
  const allowEntry = () =>
    (dialect === 'sqlite'
      ? sql`drop trigger no_entry`
      : sql`drop trigger no_entry on blob_uploads`
    ).execute(server.db)
  const entitled = () => server.db.selectFrom('blob_uploads').select(['sha', 'size']).execute()

  it('hands the same upload back after a restart, with the parts it has', async () => {
    const bytes = Buffer.alloc(2 * PART, 6)
    const id = await interrupted(bytes, [0])
    await server.restart()
    await recovered()
    expect(await begin(bytes)).toMatchObject({ upload_id: id, received: [0] })
    expect(await uploads()).toHaveLength(1)
  })

  it('finishes an upload whose parts are all there, counted once against the quota', async () => {
    const bytes = Buffer.alloc(2 * PART, 7)
    await interrupted(bytes, [0, 1])
    await server.restart()
    await recovered()
    expect(await uploads()).toEqual([])
    expect(await server.db.selectFrom('blob_uploads').select(['sha', 'size']).execute()).toEqual([
      { sha: shaOf(bytes), size: bytes.length },
    ])
    expect((await owner.request(`/uploads/${shaOf(bytes)}`, 'HEAD')).status).toBe(200)
  })

  it('starts when an upload cannot be finished, and leaves it to its device', async () => {
    const stuck = Buffer.alloc(2 * PART, 8)
    const fine = Buffer.alloc(2 * PART, 9)
    const id = await interrupted(stuck, [0, 1])
    await interrupted(fine, [0, 1])
    const logged = vi.spyOn(console, 'error').mockImplementation(() => undefined)
    const put = server.store.putChunks.bind(server.store)
    const full = vi.spyOn(server.store, 'putChunks').mockImplementation(async (sha, source) => {
      if (sha === shaOf(stuck))
        throw Object.assign(new Error('ENOSPC: no space left on device'), { code: 'ENOSPC' })
      return put(sha, source)
    })
    await server.restart()
    await recovered()
    expect(await uploads()).toEqual([{ id, completing_at: null }])
    expect(await server.store.has(shaOf(fine))).toBe(true)
    expect(String(logged.mock.calls)).toContain('ENOSPC')
    full.mockRestore()
    // Every part is still there, so the device only has to ask for the end of it again.
    expect(await begin(stuck)).toMatchObject({ upload_id: id, received: [0, 1] })
    const done = await owner.request(`/uploads/${shaOf(stuck)}/${id}/complete`, 'POST', {})
    expect(done.status).toBe(201)
  })

  it('listens at once, and asks a device to wait for its upload being recovered', async () => {
    const bytes = Buffer.alloc(2 * PART, 10)
    await interrupted(bytes, [0, 1])
    await whileRecovering(bytes, async () => {
      const other = Buffer.alloc(2 * PART, 11)
      expect(await begin(other)).toMatchObject({ received: [] })
      // Not a second upload of the same bytes beside it: released clients ask again after this.
      await expect(begin(bytes)).rejects.toMatchObject({ status: 409, code: 'quota_waiting' })
    })
    await recovered()
    expect((await owner.request(`/uploads/${shaOf(bytes)}`, 'HEAD')).status).toBe(200)
    expect(await entitled()).toEqual([{ sha: shaOf(bytes), size: bytes.length }])
  })

  it('grants nothing for an upload dropped while it was being recovered', async () => {
    const bytes = Buffer.alloc(2 * PART, 12)
    const id = await interrupted(bytes, [0, 1])
    const logged = vi.spyOn(console, 'error').mockImplementation(() => undefined)
    await whileRecovering(bytes, async () => {
      await server.db.deleteFrom('uploads').where('id', '=', id).execute()
    })
    await vi.waitFor(() => expect(String(logged.mock.calls)).toContain(id))
    expect(await entitled()).toEqual([])
  })

  it('grants nothing to a token revoked while its upload was being recovered', async () => {
    const { scope } = await owner.json('/connection')
    const issued = await owner.json('/tokens', 'POST', {
      scope: { kind: scope.kind, id: scope.id },
      label: 'Lost device',
    })
    const bytes = Buffer.alloc(2 * PART, 21)
    const id = await interrupted(bytes, [0, 1], new V2SyncClient(issued.token))
    const logged = vi.spyOn(console, 'error').mockImplementation(() => undefined)
    await whileRecovering(bytes, async () => {
      expect(await owner.json(`/tokens/${issued.info.id}`, 'DELETE')).toEqual({ revoked: true })
    })
    await recovered()
    expect(await entitled()).toEqual([])
    expect(await uploads()).toEqual([{ id, completing_at: null }])
    expect(String(logged.mock.calls)).toContain('revoked')
  })

  it('looks no further than the first missing part, however many the upload declares', async () => {
    const sha = shaOf(Buffer.from('declared, never sent'))
    const size = 200_000
    const { upload_id } = await owner.json(`/uploads/${sha}/begin`, 'POST', {
      size,
      max_part_bytes: 1,
    })
    const looked = vi.mocked(stat)
    looked.mockClear()
    // Asked for by its device, the answer names some of the missing parts, not all of them.
    const refused = await owner.request(`/uploads/${sha}/${upload_id}/complete`, 'POST', {})
    expect(refused.status).toBe(400)
    const { missing } = (await refused.json()).error.details
    expect(missing).toEqual([...Array(1000).keys()])
    const first = await owner.request(`/uploads/${sha}/${upload_id}/2`, 'PUT', Buffer.from('x'))
    expect(first.status).toBe(204)
    await server.db
      .updateTable('uploads')
      .set({ completing_at: new Date().toISOString() })
      .execute()
    looked.mockClear()
    await server.restart()
    await recovered()
    expect(looked.mock.calls.filter(([path]) => String(path).includes(upload_id))).toHaveLength(1)
    // Resuming reads the parts that are there, not the ones that could be.
    looked.mockClear()
    const again = await owner.json(`/uploads/${sha}/begin`, 'POST', { size, max_part_bytes: 1 })
    expect(again).toMatchObject({ upload_id, received: [2] })
    expect(looked.mock.calls.filter(([path]) => String(path).includes(upload_id))).toHaveLength(1)
  })

  it('hands an upload back when its bytes cannot be entered for its device', async () => {
    const bytes = Buffer.alloc(2 * PART, 14)
    const id = await interrupted(bytes, [0, 1])
    const logged = vi.spyOn(console, 'error').mockImplementation(() => undefined)
    await refuseEntry()
    await server.restart()
    await vi.waitFor(() => expect(String(logged.mock.calls)).toContain('no entry today'))
    await recovered()
    expect(await uploads()).toEqual([{ id, completing_at: null }])
    // The same when the device asks itself: what failed may be asked for again.
    const complete = () =>
      owner.request(`/uploads/${shaOf(bytes)}/${id}/complete`, 'POST', {}).then((r) => r.status)
    expect(await complete()).toBe(500)
    expect(await uploads()).toEqual([{ id, completing_at: null }])
    await allowEntry()
    expect(await begin(bytes)).toMatchObject({ upload_id: id, received: [0, 1] })
    expect(await complete()).toBe(201)
    expect(await uploads()).toEqual([])
  })

  it('keeps from gc the bytes and the parts of an upload being recovered', async () => {
    const bytes = Buffer.alloc(2 * PART, 15)
    const sha = shaOf(bytes)
    const id = await interrupted(bytes, [0, 1])
    // Its bytes are in the store already, as they are just before the device is entered for them.
    await server.store.put(bytes)
    await server.db
      .updateTable('uploads')
      .set({ created_at: LONG_AGO, last_active_at: LONG_AGO })
      .where('id', '=', id)
      .execute()
    await whileRecovering(bytes, async () => {
      const report = await runRetention({
        db: server.db,
        dialect,
        store: server.store,
        uploads: createUploadManager({ ...server, dialect }),
        idempotencyTtlMs: 24 * 60 * 60 * 1000,
        now: () => new Date(),
      })
      expect(report).toMatchObject({ unreferenced_removed: 0, uploads_swept: 0, failed: [] })
      expect(await server.store.has(sha)).toBe(true)
    })
    await recovered()
    expect(await entitled()).toEqual([{ sha, size: bytes.length }])
    expect((await owner.request(`/uploads/${sha}`, 'HEAD')).status).toBe(200)
  })

  it('asks a device to wait for its own completion instead of opening a second upload', async () => {
    const bytes = Buffer.alloc(2 * PART, 18)
    const { upload_id } = await begin(bytes)
    for (const part of [0, 1])
      await owner.request(
        `/uploads/${shaOf(bytes)}/${upload_id}/${part}`,
        'PUT',
        bytes.subarray(part * PART, (part + 1) * PART)
      )
    let letGo = () => {}
    const held = new Promise<void>((resolve) => (letGo = resolve))
    const put = server.store.putChunks.bind(server.store)
    const storing = vi.spyOn(server.store, 'putChunks').mockImplementation(async (sha, source) => {
      await held
      return put(sha, source)
    })
    const done = owner.request(`/uploads/${shaOf(bytes)}/${upload_id}/complete`, 'POST', {})
    try {
      await vi.waitFor(() => expect(storing).toHaveBeenCalled(), { timeout: 5000 })
      await expect(begin(bytes)).rejects.toMatchObject({ status: 409, code: 'quota_waiting' })
      expect(await uploads()).toHaveLength(1)
    } finally {
      letGo()
    }
    expect((await done).status).toBe(201)
    expect(await uploads()).toEqual([])
  })

  it('hands back an upload whose claim nobody works on, without a restart', async () => {
    const bytes = Buffer.alloc(2 * PART, 19)
    const id = await interrupted(bytes, [0, 1])
    const logged = vi.spyOn(console, 'error').mockImplementation(() => undefined)
    await refuseEntry()
    await refuseRelease()
    await server.restart()
    await vi.waitFor(() => expect(String(logged.mock.calls)).toContain('could not be released'), {
      timeout: 15_000,
      interval: 20,
    })
    expect(await uploads()).toEqual([{ id, completing_at: expect.any(String) }])
    await allowEntry()
    await allowRelease()
    // The log line comes just before recovery is through with it; until then the answer is to wait.
    const resumed = await vi.waitFor(() => begin(bytes), { timeout: 15_000, interval: 20 })
    expect(resumed).toMatchObject({ upload_id: id, received: [0, 1] })
    const done = await owner.request(`/uploads/${shaOf(bytes)}/${id}/complete`, 'POST', {})
    expect(done.status).toBe(201)
    expect(await uploads()).toEqual([])
  })

  it('takes back no claim this process did not make: another one may be working on it', async () => {
    const bytes = Buffer.alloc(2 * PART, 22)
    await interrupted(bytes, [0, 1])
    const claimed = await uploads()
    await expect(begin(bytes)).rejects.toMatchObject({ status: 409, code: 'quota_waiting' })
    await expect(begin(bytes)).rejects.toMatchObject({ status: 409, code: 'quota_waiting' })
    expect(await uploads()).toEqual(claimed)
  })

  it.each([null, LONG_AGO])(
    'publishes nothing for a completion whose claim became %s meanwhile',
    async (claim) => {
      const bytes = Buffer.alloc(2 * PART, 23)
      const id = await sent(bytes)
      const done = await whileStoring(
        () => complete(bytes, id),
        async () => {
          await server.db.updateTable('uploads').set({ completing_at: claim }).execute()
        }
      )
      expect(done.status).toBe(404)
      expect(await entitled()).toEqual([])
      // Whoever holds it now still does: letting go is of the own claim only.
      expect(await uploads()).toEqual([{ id, completing_at: claim }])
    }
  )

  it('publishes nothing for a recovery whose claim another process took over', async () => {
    const bytes = Buffer.alloc(2 * PART, 24)
    const id = await interrupted(bytes, [0, 1])
    const logged = vi.spyOn(console, 'error').mockImplementation(() => undefined)
    await whileRecovering(bytes, async () => {
      await server.db.updateTable('uploads').set({ completing_at: LONG_AGO }).execute()
    })
    await vi.waitFor(() => expect(String(logged.mock.calls)).toContain(id))
    expect(await entitled()).toEqual([])
    expect(await uploads()).toEqual([{ id, completing_at: LONG_AGO }])
  })

  it('lets go of a claim that was made though its answer was lost', async () => {
    const bytes = Buffer.alloc(2 * PART, 26)
    const id = await sent(bytes)
    let lost = false
    const db = server.db.withPlugin({
      transformQuery: ({ node }) => node,
      transformResult: async ({ result }) => {
        if (!lost && result.numAffectedRows === 1n) {
          lost = true
          throw new Error('connection lost')
        }
        return result
      },
    })
    const manager = createUploadManager({
      config: server.config,
      db,
      store: server.store,
      dialect,
    })
    await expect(manager.complete(id)).rejects.toThrow('connection lost')
    expect(await uploads()).toEqual([{ id, completing_at: null }])
  })

  it('tries again to let go of a claim it could not release, and asks to wait until then', async () => {
    const bytes = Buffer.alloc(2 * PART, 25)
    const id = await sent(bytes)
    vi.spyOn(console, 'error').mockImplementation(() => undefined)
    await refuseEntry()
    await refuseRelease()
    expect((await complete(bytes, id)).status).toBe(500)
    await expect(begin(bytes)).rejects.toMatchObject({ status: 409, code: 'quota_waiting' })
    expect(await uploads()).toEqual([{ id, completing_at: expect.any(String) }])
    await allowEntry()
    await allowRelease()
    expect(await begin(bytes)).toMatchObject({ upload_id: id, received: [0, 1] })
    expect((await complete(bytes, id)).status).toBe(201)
    expect(await entitled()).toEqual([{ sha: shaOf(bytes), size: bytes.length }])
  })

  it('lets go of no claim made after the one it could not release', async () => {
    const bytes = Buffer.alloc(2 * PART, 30)
    const id = await sent(bytes)
    vi.spyOn(console, 'error').mockImplementation(() => undefined)
    await refuseEntry()
    await refuseRelease()
    expect((await complete(bytes, id)).status).toBe(500)
    await allowEntry()
    await allowRelease()
    await server.db.updateTable('uploads').set({ completing_at: LONG_AGO }).execute()
    for (let asked = 0; asked < 2; asked++)
      await expect(begin(bytes)).rejects.toMatchObject({ status: 409, code: 'quota_waiting' })
    expect(await uploads()).toEqual([{ id, completing_at: LONG_AGO }])
  })

  it.each([
    ['removes', 1],
    ['hands back', 0],
  ])('%s no upload claimed after begin looked at it', async (_name, extra) => {
    const bytes = Buffer.alloc(2 * PART, 27)
    const id = await interrupted(bytes, [0, 1])
    const claimed = await uploads()
    const { vault_id, device_id } = await server.db
      .selectFrom('uploads')
      .select(['vault_id', 'device_id'])
      .executeTakeFirstOrThrow()
    // Begin's look answers with what was there before the claim.
    let looked = false
    const db = server.db.withPlugin({
      transformQuery: ({ node }) => node,
      transformResult: async ({ result }) => {
        const rows = result.rows.map((row) => {
          if (looked || row.id !== id || !row.completing_at) return row
          looked = true
          return { ...row, completing_at: null }
        })
        return { ...result, rows }
      },
    })
    const manager = createUploadManager({ config: server.config, db, store: server.store, dialect })
    const owned = { vaultId: vault_id!, deviceId: device_id! }
    await expect(
      manager.begin(shaOf(bytes), bytes.length + extra, owned, PART)
    ).rejects.toMatchObject({ code: 'quota_waiting' })
    expect(looked).toBe(true)
    expect(await uploads()).toEqual(claimed)
    // The parts are still there as well: once let go, it is handed back whole.
    await server.db.updateTable('uploads').set({ completing_at: null }).execute()
    expect(await begin(bytes)).toMatchObject({ upload_id: id, received: [0, 1] })
  })

  // One connection serves all of SQLite here, so nothing can happen inside another's transaction.
  it.skipIf(dialect !== 'pg')(
    'opens no second upload when recovery hands the first one back as begin looks',
    async () => {
      const bytes = Buffer.alloc(2 * PART, 20)
      const id = await interrupted(bytes, [0])
      const { vault_id, device_id } = await server.db
        .selectFrom('uploads')
        .select(['vault_id', 'device_id'])
        .executeTakeFirstOrThrow()
      const recovery = createUploadManager({ ...server, dialect })
      const ids = await recovery.interruptedCompletions()
      let released = false
      // Between the answer to begin's look and begin itself, all of recovery takes place.
      const db = server.db.withPlugin({
        transformQuery: ({ node }) => node,
        transformResult: async ({ result }) => {
          if (!released && result.rows.some((row) => row.id === id && row.completing_at)) {
            released = true
            await recovery.recoverCompletions(ids)
          }
          return result
        },
      })
      const owned = { vaultId: vault_id!, deviceId: device_id! }
      const asked = createUploadManager({ config: server.config, db, store: server.store, dialect })
      await expect(asked.begin(shaOf(bytes), bytes.length, owned, PART)).rejects.toMatchObject({
        code: 'quota_waiting',
      })
      expect(released).toBe(true)
      expect(await uploads()).toEqual([{ id, completing_at: null }])
      expect(await begin(bytes)).toMatchObject({ upload_id: id, received: [0] })
    }
  )

  it.skipIf(dialect !== 'pg')(
    'hands an upload back when its vault stays locked, and serves the rest meanwhile',
    async () => {
      const bytes = Buffer.alloc(2 * PART, 13)
      const id = await interrupted(bytes, [0, 1])
      const { space_id } = await owner.json('/connection')
      const logged = vi.spyOn(console, 'error').mockImplementation(() => undefined)
      const elsewhere = createDb(server.databaseUrl)
      let letGo = () => {}
      const held = new Promise<void>((resolve) => (letGo = resolve))
      let locked = () => {}
      const taken = new Promise<void>((resolve) => (locked = resolve))
      const holding = withVaultLock(elsewhere.db, 'pg', space_id, async () => {
        locked()
        await held
      })
      try {
        await taken
        await server.restart()
        expect((await fetch(`${server.address}/healthz`)).status).toBe(200)
        await recovered()
        expect(await uploads()).toEqual([{ id, completing_at: null }])
        expect(String(logged.mock.calls)).toContain('lock timeout')
      } finally {
        letGo()
        await holding
        await elsewhere.close()
      }
    }
  )

  it.skipIf(dialect !== 'pg')(
    'recovers the other uploads and shuts down while one of them stays locked',
    { timeout: 90_000 },
    async () => {
      const stuck = Buffer.alloc(2 * PART, 16)
      const fine = Buffer.alloc(2 * PART, 17)
      const id = await interrupted(stuck, [0, 1])
      const other = await interrupted(fine, [0, 1])
      const logged = vi.spyOn(console, 'error').mockImplementation(() => undefined)
      const elsewhere = createDb(server.databaseUrl)
      let letGo = () => {}
      const held = new Promise<void>((resolve) => (letGo = resolve))
      let locked = () => {}
      const taken = new Promise<void>((resolve) => (locked = resolve))
      const holding = elsewhere.db.transaction().execute(async (trx) => {
        await sql`select id from uploads where id = ${id} for update`.execute(trx)
        locked()
        await held
      })
      try {
        await taken
        await server.restart()
        await vi.waitFor(
          async () => {
            expect((await uploads()).map((row) => row.id)).not.toContain(other)
            expect(String(logged.mock.calls)).toContain(`${id} could not be released`)
          },
          { timeout: 40_000, interval: 50 }
        )
        expect(String(logged.mock.calls)).toContain('lock timeout')
        expect(await entitled()).toEqual([{ sha: shaOf(fine), size: fine.length }])
        // It could be neither finished nor handed back, so it is still there to be recovered.
        expect(await uploads()).toEqual([{ id, completing_at: expect.any(String) }])
        // Stops with the lock still held, with the next recovery of it under way or not.
        await server.restart()
        await server.stop()
      } finally {
        letGo()
        await holding
        await elsewhere.close()
      }
      await server.restart()
      await recovered()
      expect(await uploads()).toEqual([])
      expect((await owner.request(`/uploads/${shaOf(stuck)}`, 'HEAD')).status).toBe(200)
    }
  )

  it.skipIf(dialect !== 'pg')(
    'serves the rest of the vault while a claim it could not release stays locked',
    { timeout: 90_000 },
    async () => {
      const bytes = Buffer.alloc(2 * PART, 28)
      const id = await sent(bytes)
      const logged = vi.spyOn(console, 'error').mockImplementation(() => undefined)
      await refuseEntry()
      await refuseRelease()
      expect((await complete(bytes, id)).status).toBe(500)
      await allowEntry()
      await allowRelease()
      const elsewhere = createDb(server.databaseUrl)
      let letGo = () => {}
      const held = new Promise<void>((resolve) => (letGo = resolve))
      let locked = () => {}
      const taken = new Promise<void>((resolve) => (locked = resolve))
      const holding = elsewhere.db.transaction().execute(async (trx) => {
        await sql`select id from uploads where id = ${id} for update`.execute(trx)
        locked()
        await held
      })
      try {
        await taken
        let answered = false
        const asked = expect(begin(bytes).finally(() => (answered = true))).rejects.toMatchObject({
          status: 409,
          code: 'quota_waiting',
        })
        // It is waiting for the row by now, and another upload into the same vault is let in.
        await vi.waitFor(
          async () => {
            const waiting = await sql`select 1 from pg_stat_activity
              where datname = current_database() and wait_event_type = 'Lock'`.execute(server.db)
            expect(waiting.rows).toHaveLength(1)
          },
          { timeout: 4000, interval: 20 }
        )
        expect(await begin(Buffer.alloc(2 * PART, 29))).toMatchObject({ received: [] })
        expect(answered).toBe(false)
        await asked
        expect(String(logged.mock.calls)).toContain('lock timeout')
      } finally {
        letGo()
        await holding
        await elsewhere.close()
      }
      expect(await begin(bytes)).toMatchObject({ upload_id: id, received: [0, 1] })
    }
  )
}

describe('upload recovery at start (sqlite)', () => uploadStartup('sqlite'))
describe.skipIf(!PG_TEST_URL)('upload recovery at start (pg)', () => uploadStartup('pg'))
