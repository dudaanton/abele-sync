import { mkdtemp, rm } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import { Kysely, PostgresDialect, type PostgresPool } from 'kysely'
import { afterEach, beforeEach, expect, it, vi } from 'vitest'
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

/** An upload of a device as Postgres would answer with it, whoever asks, claimed at `claim`. */
const owned = (id: string, sha: string, claim: () => string | null) => (text: string) => {
  const row = {
    id,
    sha,
    size: 4,
    part_size: 4,
    parts_received: '[]',
    created_at: new Date().toISOString(),
    last_active_at: null,
    vault_id: 'v',
    device_id: 'd',
  }
  if (text.includes('from "spaces"')) return [{ settings: '{}' }]
  return /^select .* from "uploads"/.test(text) ? [{ ...row, completing_at: claim() }] : []
}
const lockTimeout = () =>
  Object.assign(new Error('canceling statement due to lock timeout'), { code: '55P03' })
/** What the transaction around the statement at `at` had said before it. */
const before = (at: number) => said.slice(said.lastIndexOf('begin', at), at)
const VAULT_LOCK = 'select pg_advisory_xact_lock(hashtext($1))'

it('holds no vault while it tries again to let go of a claim, and gives up on a locked one', async () => {
  const logged = vi.spyOn(console, 'error').mockImplementation(() => undefined)
  const at = new Date()
  const manager = new UploadManager(db, store, join(dir, 'uploads'), 4, 100, () => at, 'pg')
  const sha = 'a'.repeat(64)
  const owner = { vaultId: 'v', deviceId: 'd' }
  let claim: string | null = null
  const isRelease = (text: string) =>
    /^update "uploads" set "completing_at" = \$1 where "id" = \$2 and "completing_at" = /.test(text)
  const row = owned('held', sha, () => claim)
  answers = (text) => {
    if (isRelease(text)) throw lockTimeout()
    return row(text)
  }
  // No part was sent, so it fails; and what it claimed is locked by somebody else.
  await expect(manager.complete('held', owner)).rejects.toMatchObject({ code: 'invalid_request' })
  claim = at.toISOString()
  said = []
  await expect(manager.begin(sha, 4, owner)).rejects.toMatchObject({ code: 'quota_waiting' })
  const tries = said.flatMap((text, index) => (isRelease(text) ? [index] : []))
  expect(tries).toHaveLength(1)
  expect(before(tries[0]!)).toContain("set local lock_timeout = '5s'")
  expect(before(tries[0]!)).not.toContain(VAULT_LOCK)
  expect(said[tries[0]! + 1]).toBe('rollback')
  expect(String(logged.mock.calls)).toContain('held could still not be released')
  logged.mockRestore()
})

it.each([
  ['hand back', 4],
  ['replace', 3],
])('gives up on an upload it is to %s when somebody keeps it locked', async (_name, size) => {
  const sha = 'b'.repeat(64)
  const row = owned('locked', sha, () => null)
  answers = (text) => {
    if (/^(update|delete from) "uploads"/.test(text)) throw lockTimeout()
    return row(text)
  }
  await expect(uploads().begin(sha, size, { vaultId: 'v', deviceId: 'd' })).rejects.toMatchObject({
    code: 'quota_waiting',
  })
  const locking = said.findIndex((text) => /^(update|delete from) "uploads"/.test(text))
  // The wait for the vault itself is a queue of requests, and is not cut short.
  const steps = before(locking)
  expect(steps.indexOf(VAULT_LOCK)).toBeGreaterThan(-1)
  expect(steps.indexOf("set local lock_timeout = '5s'")).toBeGreaterThan(steps.indexOf(VAULT_LOCK))
})
