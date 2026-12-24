import { mkdtemp, rm } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import { Kysely, PostgresDialect, type PostgresPool } from 'kysely'
import { afterEach, beforeEach, expect, it } from 'vitest'
import { collectPurgedBlobs } from '../../src/access/vaultLifecycle.js'
import { collectUnreferenced } from '../../src/blobs/pending.js'
import { BlobStore } from '../../src/blobs/store.js'
import { UploadManager } from '../../src/blobs/uploads.js'
import type { Database } from '../../src/db/schema.js'
import { runRetention } from '../../src/history/retention.js'

/**
 * What is said to Postgres, and in which order, when stored bytes are removed or reused. That the
 * order holds two real sessions apart is `gcUploadRace.test.ts`, which needs a Postgres.
 */
let dir: string
let store: BlobStore
let said: string[]
let db: Kysely<Database>
let answers: (text: string) => object[]

beforeEach(async () => {
  dir = await mkdtemp(join(tmpdir(), 'blob-lock-'))
  said = []
  answers = () => []
  store = new (class extends BlobStore {
    override async delete(sha: string) {
      said.push('REMOVED')
      await super.delete(sha)
    }
    override async intact(sha: string) {
      said.push('LOOKED FOR')
      return super.intact(sha)
    }
  })(dir, Buffer.alloc(32, 1))
  const pool = {
    connect: async () => ({
      query: async (text: string) => {
        said.push(text)
        return { command: text.split(' ')[0]!.toUpperCase(), rowCount: 1, rows: answers(text) }
      },
      release: () => {},
    }),
    end: async () => {},
  } as unknown as PostgresPool
  db = new Kysely<Database>({ dialect: new PostgresDialect({ pool }) })
})
afterEach(async () => {
  await db.destroy()
  await rm(dir, { recursive: true, force: true })
})

/** The transaction around the one statement that `text` is, up to and including it. */
const upTo = (text: string) => {
  const at = said.indexOf(text)
  expect(at, said.join('\n')).toBeGreaterThan(-1)
  return said.slice(said.lastIndexOf('begin', at), at + 1)
}

const uploads = () => new UploadManager(db, store, join(dir, 'uploads'), 4, 100, undefined, 'pg')
it.each([
  ['an unreferenced blob', async () => void (await collectUnreferenced({ db, store }, new Date()))],
  ['a purged blob', async (sha: string) => void (await collectPurgedBlobs(db, store, [sha]))],
  [
    'a released blob',
    async (sha: string) => {
      answers = (text) => (/^select "sha" from "blobs"/.test(text) ? [{ sha }] : [])
      await runRetention({
        db,
        dialect: 'pg',
        store,
        uploads: uploads(),
        idempotencyTtlMs: 1,
        now: () => new Date(),
      })
    },
  ],
])('locks %s after claiming it and before the last look for uploads', async (_name, collect) => {
  const { sha } = await store.put(Buffer.from('to be collected'))
  said = []
  await collect(sha)
  const steps = upTo('REMOVED')
  const claim = steps.findIndex((text) => /^(insert into|update) "blobs"/.test(text))
  const lock = steps.findIndex((text) => text.includes('pg_advisory_xact_lock(1, hashtext('))
  const look = steps.map((text) => text.includes('"blob_uploads"')).lastIndexOf(true)
  expect(claim).toBeGreaterThan(0)
  expect(lock).toBeGreaterThan(claim)
  expect(look).toBeGreaterThan(lock)
})

it('waits for a collector once the completion is claimed, and holds no lock while joining', async () => {
  const bytes = Buffer.from('four')
  const { sha } = await store.put(bytes)
  const manager = uploads()
  const { upload_id } = await manager.begin(sha, bytes.length)
  answers = (text) =>
    /^select \* from "uploads"/.test(text)
      ? [
          {
            id: upload_id,
            sha,
            size: bytes.length,
            part_size: 4,
            parts_received: '[]',
            created_at: new Date().toISOString(),
            last_active_at: null,
            completing_at: null,
            vault_id: null,
            device_id: null,
          },
        ]
      : []
  await manager.putPart(upload_id, 0, bytes)
  said = []
  await manager.complete(upload_id)
  const claim = said.findIndex((text) => /^update "uploads" set "completing_at"/.test(text))
  const wait = said.findIndex((text) => text.includes('pg_advisory_xact_lock_shared(1, hashtext('))
  expect(claim).toBeGreaterThan(-1)
  expect(said.slice(claim + 1, wait)).toEqual(['begin'])
  expect(said.slice(wait + 1, wait + 3)).toEqual(['commit', 'LOOKED FOR'])
})

it.each([true, false])(
  'asks for no lock without a limit while recovering, parts complete=%s',
  async (complete) => {
    const bytes = Buffer.from('four')
    const { sha } = await store.put(bytes)
    const manager = uploads()
    const { upload_id: id } = await manager.begin(sha, bytes.length)
    const row = {
      id,
      sha,
      size: 4,
      part_size: 4,
      completing_at: null,
      vault_id: 'v',
      device_id: 'd',
    }
    answers = (text) =>
      /^select \* from "uploads"/.test(text)
        ? [{ ...row, parts_received: '[]', created_at: new Date().toISOString() }]
        : /returning/.test(text) || /^select .* from "uploads" where "completing_at"/.test(text)
          ? [row]
          : []
    if (complete) await manager.putPart(id, 0, bytes)
    const interrupted = await manager.interruptedCompletions()
    said = []
    await manager.recoverCompletions(interrupted)
    const locking = said.flatMap((text, at) =>
      /^(update|delete|insert)|advisory/.test(text) ? [at] : []
    )
    // Taken up, gc waited for, and then entered for its device or handed back.
    expect(locking.length).toBeGreaterThan(2)
    for (const at of locking) {
      const begun = said.slice(said.lastIndexOf('begin', at), at)
      expect(begun, said[at]).toContain("set local lock_timeout = '5s'")
      expect(begun, said[at]).not.toContain('commit')
    }
  }
)
