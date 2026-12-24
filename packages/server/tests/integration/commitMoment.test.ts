import { afterEach, beforeEach, describe, expect, it } from 'vitest'
import { createUploadManager } from '../../src/blobs/uploads.js'
import { loadConfig } from '../../src/config.js'
import { commit, type CommitDeps } from '../../src/oplog/commit.js'
import { withVaultLock } from '../../src/oplog/lock.js'
import { create, putBlob, shaOf } from '../helpers/ops.js'
import { runRetainedEngineRetention as runRetention } from '../helpers/retainedRetention.js'
import { hasPgTestDb } from '../helpers/tempDb.js'
import { buildTestApp, TEST_TOKEN_PEPPER, type TestApp } from '../helpers/testApp.js'

/**
 * The moment a commit is dated with. It is when the commit has the vault to itself, not when the
 * request came in: a version's retention window starts there, so a commit dated before it could
 * land would cut short what it replaces by however long it waited.
 */

const HOUR = 60 * 60 * 1000
const DAY = 24 * HOUR
const ARRIVED = Date.parse('2026-01-01T23:55:00.000Z')
const LANDED = Date.parse('2026-01-02T00:10:00.000Z')
const landed = new Date(LANDED).toISOString()

for (const dialect of ['sqlite', 'pg'] as const) {
  describe.skipIf(dialect === 'pg' && !hasPgTestDb)(`the moment of a commit (${dialect})`, () => {
    let t: TestApp
    let tok: string
    let vaultId: string
    let deviceId: string
    let clock: number
    const now = (): Date => new Date(clock)

    beforeEach(async () => {
      clock = ARRIVED
      t = await buildTestApp({ dialect, now })
      const { accountToken } = await t.account()
      vaultId = (await t.vault(accountToken)).vaultId
      const device = await t.device(accountToken, vaultId)
      tok = device.deviceToken
      deviceId = device.deviceId
    }, 30_000)
    afterEach(() => t.close(), 30_000)

    const run = (ops: Parameters<typeof commit>[3], extra: Partial<CommitDeps> = {}) =>
      commit(
        { db: t.db, dialect, store: t.store, hub: t.hub, now, ...extra },
        vaultId,
        { kind: 'device', id: deviceId, name: 'device' },
        ops
      )

    /** An attachment and the op that overwrites it. */
    const overwrite = async () => {
      await putBlob(t.app, tok, 'old scan')
      await putBlob(t.app, tok, 'a mistake')
      const made = (await run([create('img.png', 'old scan')])).results[0]!
      if (made.status === 'rejected') throw new Error(made.message)
      const { path: _none, ...content } = create('', 'a mistake', 7)
      const op = {
        ...content,
        op: 'modify' as const,
        file_id: made.file_id,
        base_version_id: made.version_id,
      }
      return { first: made.version_id, op }
    }

    const sweepAt = (when: number) =>
      runRetention({
        db: t.db,
        dialect,
        store: t.store,
        idempotencyTtlMs: DAY,
        now: () => new Date(when),
        uploads: createUploadManager({
          db: t.db,
          store: t.store,
          now: () => new Date(when),
          config: loadConfig({
            ABELE_MASTER_KEY: 'ab'.repeat(32),
            ABELE_TOKEN_PEPPER: TEST_TOKEN_PEPPER,
            ABELE_BLOB_DIR: t.store.dir,
          }),
        }),
      })

    const version = (id: string) =>
      t.db.selectFrom('versions').selectAll().where('id', '=', id).executeTakeFirst()

    it('is when it got the vault, however long it waited for it', async () => {
      const { first, op } = await overwrite()
      let release!: () => void
      const held = new Promise<void>((resolve) => (release = resolve))
      let holds!: () => void
      const holding = new Promise<void>((resolve) => (holds = resolve))
      const other = withVaultLock(t.db, dialect, vaultId, async () => {
        holds()
        await held
      })
      await holding
      const waiting = run([op], {
        keyed: {
          actorId: deviceId,
          key: 'k',
          hash: 'h',
          ttlMs: DAY,
          answer: (response) => response,
          filed: false,
        },
      })
      clock = LANDED
      release()
      await other
      const result = (await waiting).results[0]!
      if (result.status === 'rejected') throw new Error(result.message)

      // The row that ends the first version's window, and everything else dated with it. The
      // device's own time for the bytes is not the server's to move.
      expect(await version(result.version_id)).toMatchObject({ created_at: landed })
      expect(Number((await version(result.version_id))!.mtime)).toBe(7)
      const audit = await t.db
        .selectFrom('audit')
        .select('at')
        .where('vault_id', '=', vaultId)
        .where('action', '=', 'modify')
        .execute()
      expect(audit).toEqual([{ at: landed }])
      const answer = await t.db
        .selectFrom('idempotency')
        .select('created_at')
        .where('actor_id', '=', deviceId)
        .where('key', '=', 'k')
        .executeTakeFirstOrThrow()
      expect(answer.created_at).toBe(landed)
      const blob = await t.db
        .selectFrom('blobs')
        .select('last_referenced_at')
        .where('sha', '=', shaOf('a mistake'))
        .executeTakeFirstOrThrow()
      expect(blob.last_referenced_at).toBe(landed)

      // Ten minutes of the fourteen days are left here.
      await sweepAt(LANDED + 14 * DAY - 10 * 60 * 1000)
      expect(await version(first)).toBeDefined()
      expect(await t.store.has(shaOf('old scan'))).toBe(true)
      await sweepAt(LANDED + 14 * DAY + HOUR)
      expect(await version(first)).toBeUndefined()
    })

    // Only SQLite runs a transaction again.
    it.skipIf(dialect === 'pg')('is taken again when the transaction is run again', async () => {
      const { op } = await overwrite()
      let attempts = 0
      const answer = await run([op], {
        before: async () => {
          attempts += 1
          if (attempts > 1) return
          clock = LANDED
          throw Object.assign(new Error('busy'), { code: 'SQLITE_BUSY' })
        },
      })
      expect(attempts).toBe(2)
      const result = answer.results[0]!
      if (result.status === 'rejected') throw new Error(result.message)
      expect(await version(result.version_id)).toMatchObject({ created_at: landed })
      const audit = await t.db
        .selectFrom('audit')
        .select('at')
        .where('vault_id', '=', vaultId)
        .where('action', '=', 'modify')
        .execute()
      expect(audit).toEqual([{ at: landed }])
    })
  })
}
