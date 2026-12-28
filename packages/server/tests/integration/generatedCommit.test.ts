import { createHash } from 'node:crypto'
import { mkdir, mkdtemp, rm } from 'node:fs/promises'
import { join } from 'node:path'
import { decodeAccessToken, type V2CommitOp } from '@abele/sync-protocol'
import { CompiledQuery } from 'kysely'
import { expect, it, vi } from 'vitest'
import { commitWithToken } from '../../src/access/commit.js'
import { authenticateToken, createUser, issueToken } from '../../src/access/tokens.js'
import { waitOn } from '../../src/blobs/pending.js'
import { BlobStore } from '../../src/blobs/store.js'
import { createDb } from '../../src/db/connect.js'
import { runMigrations } from '../../src/db/migrate.js'
import { EventHub } from '../../src/events/hub.js'
import { withVaultLock } from '../../src/oplog/lock.js'
import { success } from '../helpers/tokenFixture.js'

const ids = vi.hoisted(() => ({ next: 0 }))
vi.mock('node:crypto', async (original) => ({
  ...(await original<typeof import('node:crypto')>()),
  randomUUID: () => `00000000-0000-4000-8000-${(++ids.next).toString(16).padStart(12, '0')}`,
}))

it.each([false, true])(
  'matches full authorization for 100 generated batches with shares=%s',
  async (shared) => {
    await mkdir('.scratch', { recursive: true })
    const directory = await mkdtemp(join('.scratch', 'generated-commit-'))
    try {
      async function run(full: boolean) {
        ids.next = 0
        const { db, close, dialect } = createDb('sqlite::memory:')
        const now = () => new Date('2026-01-01T00:00:00Z')
        const store = new BlobStore(directory, Buffer.alloc(32, 1))
        const deps = { db, dialect, store, hub: new EventHub(), pepper: 'synthetic', now }
        try {
          await runMigrations(db)
          const owner = await createUser(deps, 'Owner', 'http://localhost:3000')
          const { key } = decodeAccessToken(owner.token)
          const principal = await authenticateToken(deps, key)
          const payloads = [Buffer.from('one'), Buffer.from('two')]
          const [first, second] = await Promise.all(
            payloads.map(async (bytes) => {
              const sha = createHash('sha256').update(bytes).digest('hex')
              await store.put(bytes, sha)
              await withVaultLock(db, dialect, principal.space.id, (trx) =>
                waitOn(trx, {
                  vaultId: principal.space.id,
                  deviceId: principal.token.id,
                  sha,
                  size: bytes.length,
                  at: now(),
                })
              )
              return { sha, size: bytes.length }
            })
          )
          const commit = (ops: V2CommitOp[], receipt?: string) =>
            commitWithToken(deps, key, ops, receipt, full ? async () => ops : undefined)
          const create = (path: string, blob = first!) => ({
            op: 'create' as const,
            path,
            ...blob,
            mtime: 1,
          })
          const setup = await commit([create('Shared/Seed.md'), create('Sibling/Seed.md', second)])
          if (shared) {
            const folders = await db
              .selectFrom('directories')
              .select('id')
              .where('path', '!=', '/')
              .orderBy('path')
              .execute()
            for (const folder of folders)
              await issueToken(deps, key, {
                label: 'Share',
                scope: { kind: 'folder', id: folder.id },
              })
          }
          success(setup.results[0]!)
          success(setup.results[1]!)
          const receipts = []
          let previous = success(setup.results[0]!)
          for (let seed = 1; seed <= 100; seed++) {
            let state = Math.imul(seed, 0x9e3779b9)
            const draw = (n: number) => {
              state ^= state << 13
              state ^= state >>> 17
              state ^= state << 5
              return (state >>> 0) % n
            }
            const prefix = draw(2) ? 'Shared' : 'Sibling'
            const path = `${prefix}/New-${seed}/Deep`
            const nested = draw(4) !== 0
            const path1 = nested ? `${path}/One.md` : `Top-${seed}.md`
            const ops: V2CommitOp[] = [create(path1)]
            const change = { file_id: previous.file_id, base_version_id: previous.version_id }
            switch (draw(5)) {
              case 0:
                ops.push({ op: 'delete', ...change })
                break
              case 1:
                ops.push({ op: 'move', ...change, to_path: `${path}/Moved.md` })
                break
              case 2:
                ops.push(create(`${path}/Guessed.md`, { sha: '0'.repeat(64), size: 3 }))
                break
              default:
                ops.push({ op: 'modify', ...change, ...second!, mtime: 2 })
                break
            }
            if (nested && seed % 4 === 0) ops.push(create(`${path}/Two.md`))
            const key = `batch-${seed}`
            const receipt = await commit(ops, key)
            previous = success(receipt.results[0]!)
            if (seed % 4 === 0) expect(await commit(ops, key)).toEqual(receipt)
            receipts.push(receipt)
          }
          const rows = await Promise.all(
            (
              [
                'files',
                'versions',
                'directories',
                'scope_members',
                'scope_changes',
                'scope_versions',
                'blobs',
                'blob_uploads',
                'usage_daily',
                'vault_seq',
                'idempotency',
              ] as const
            ).map(async (table) =>
              (await db.executeQuery(CompiledQuery.raw(`select * from "${table}"`))).rows
                .map((row) => JSON.stringify(row))
                .sort()
            )
          )
          return { receipts, rows }
        } finally {
          await close()
        }
      }
      const full = await run(true)
      const optimized = await run(false)
      expect(optimized).toEqual(full)
      // Capture the same seed corpus before either optimization, including the
      // old version readback. Only the temporary blob directory is normalized.
      const original = shared
        ? '3ed402e6be5468630e16d81cb71a3b4926dce789c4447b9dc21ab8df00277de4'
        : '559f02a2b9efdce73f57346d54b4eec39aee8c7022943186e33ec03ccd1ce8b3'
      expect(
        createHash('sha256')
          .update(JSON.stringify(full).replaceAll(directory, 'fixture'))
          .digest('hex')
      ).toBe(original)
    } finally {
      await rm(directory, { recursive: true, force: true })
    }
  },
  180_000
)
