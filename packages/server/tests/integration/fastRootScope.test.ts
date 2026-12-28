import { sql, TableNode } from 'kysely'
import { expect, it, vi } from 'vitest'
import { commitWithToken } from '../../src/access/commit.js'
import { primaryItemId } from '../../src/access/items.js'
import { authenticateToken, createUser, issueFromPrincipal } from '../../src/access/tokens.js'
import { createDb } from '../../src/db/connect.js'
import { withoutSqliteStatementCache } from '../../src/db/sqliteStatements.js'
import * as merge from '../../src/merge/index.js'
import { withVaultLock } from '../../src/oplog/lock.js'
import { success, tokenFixture } from '../helpers/tokenFixture.js'
import { V2SyncClient } from '../helpers/v2SyncClient.js'
import { v2Server } from '../helpers/v2Server.js'

it('matches full root authorization and projection across two vaults', async () => {
  const now = () => new Date('2026-01-01T00:00:00Z')
  const t = await v2Server('sqlite', { now })
  try {
    async function run(full: boolean) {
      const deps = {
        db: t.db,
        dialect: t.dialect,
        store: t.store,
        hub: t.hub,
        pepper: t.config.tokenPepper,
        now,
      }
      const issued = await createUser(deps, 'Owner', t.address)
      const root = new V2SyncClient(issued.token)
      const { space_id: vault } = await root.json('/connection')
      const scope = await t.db
        .selectFrom('access_scopes')
        .select('id')
        .where('space_id', '=', vault)
        .executeTakeFirstOrThrow()
      const blob = await root.upload(Buffer.from('shared content'))
      const ops = [
        { op: 'create' as const, path: 'One.md', ...blob, mtime: 1 },
        { op: 'create' as const, path: 'Guess.md', ...blob, sha: '0'.repeat(64), mtime: 1 },
        { op: 'create' as const, path: '.obsidian', ...blob, mtime: 1 },
      ]
      const commit = () =>
        full
          ? withoutSqliteStatementCache(() =>
              commitWithToken(deps, root.key, ops, 'same-request', async () => ops)
            )
          : commitWithToken(deps, root.key, ops, 'same-request')
      const before = await root.manifest()
      await sql
        .raw(
          "create trigger reject_create before insert on scope_changes when new.event like '%obsidian%' begin select raise(abort, 'synthetic projection fault'); end"
        )
        .execute(t.db)
      try {
        await expect(commit()).rejects.toThrow('synthetic projection fault')
        expect(await root.manifest()).toEqual(before)
        expect((await root.changes(before.cursor)).items).toEqual([])
      } finally {
        await sql`drop trigger reject_create`.execute(t.db)
      }

      await sql
        .raw(
          "create trigger reject_receipt before insert on idempotency begin select raise(abort, 'synthetic receipt fault'); end"
        )
        .execute(t.db)
      try {
        await expect(commit()).rejects.toThrow('synthetic receipt fault')
        expect(await root.manifest()).toEqual(before)
        expect((await root.changes(before.cursor)).items).toEqual([])
        expect(
          await t.db
            .selectFrom('blob_uploads')
            .select('sha')
            .where('vault_id', '=', vault)
            .execute()
        ).toEqual([{ sha: blob.sha }])
      } finally {
        await sql`drop trigger reject_receipt`.execute(t.db)
      }

      const receipt = await commit()
      const counters = async () => ({
        blob: await t.db
          .selectFrom('blobs')
          .select('refs')
          .where('sha', '=', blob.sha)
          .executeTakeFirstOrThrow(),
        usage: await t.db
          .selectFrom('usage_daily')
          .selectAll()
          .where('vault_id', '=', vault)
          .execute(),
        sequence: await t.db
          .selectFrom('vault_seq')
          .select('head_seq')
          .where('vault_id', '=', vault)
          .executeTakeFirstOrThrow(),
      })
      const beforeReplay = await counters()
      expect(await commit()).toEqual(receipt)
      expect(await counters()).toEqual(beforeReplay)
      expect(receipt.results.map((result) => result.status)).toEqual([
        'applied',
        'rejected',
        'applied',
      ])
      expect(receipt.results[1]).toMatchObject({ code: 'not_found' })

      const ids = new Map<string, string>()
      for (const result of receipt.results) {
        if (result.status === 'rejected') continue
        ids.set(result.file_id, `file:${result.path}`)
        ids.set(result.version_id, `version:${result.path}`)
      }
      const heads = await t.db
        .selectFrom('files')
        .select(['id', 'path', 'head_version_id'])
        .where('vault_id', '=', vault)
        .orderBy('path')
        .execute()
      const versions = await t.db
        .selectFrom('versions')
        .select(['id', 'file_id', 'seq', 'path', 'blob_sha', 'mtime', 'size'])
        .where('vault_id', '=', vault)
        .orderBy('seq')
        .execute()
      const membership = await t.db
        .selectFrom('scope_members')
        .select('item')
        .where('scope_id', '=', scope.id)
        .execute()
      const feed = (await root.changes(before.cursor)).items
      expect(feed).toHaveLength(2)
      return JSON.parse(
        JSON.stringify(
          {
            receipt,
            heads,
            versions,
            membership: membership
              .map(({ item }) => JSON.parse(item))
              .sort((a, b) => a.path.localeCompare(b.path)),
            feed,
          },
          (_key, value: unknown) => (typeof value === 'string' ? (ids.get(value) ?? value) : value)
        )
      )
    }
    const fast = await run(false)
    expect(await run(true)).toEqual(fast)
  } finally {
    await t.close()
  }
})

it('rolls back earlier writes and the receipt when a conflict output escapes a share', async () => {
  const f = await tokenFixture()
  try {
    success(await f.root.create('Agents/Original.md', 'original'))
    const blob = await f.guest.upload(Buffer.from('divergent'))
    const before = await f.root.manifest()
    const ops = ['Agents/First.md', 'Agents/Original.md'].map((path) => ({
      op: 'create' as const,
      path,
      ...blob,
      mtime: 1,
    }))
    const commit = () => f.guest.commit(ops, 'conflict-rollback')
    const outside = vi.spyOn(merge, 'conflictCopyName').mockReturnValue('Outside.md')
    try {
      await expect(commit()).rejects.toMatchObject({ status: 500 })
      expect(outside).toHaveBeenCalled()
    } finally {
      outside.mockRestore()
    }
    expect(await f.root.manifest()).toEqual(before)
    expect((await f.root.changes(before.cursor)).items).toEqual([])
    const receipt = await commit()
    expect(receipt.results.map((result) => result.status)).toEqual(['applied', 'conflict'])
    expect(await commit()).toEqual(receipt)
  } finally {
    await f.close()
  }
})

it('consumes only the committing token upload when two devices upload the same SHA', async () => {
  const f = await tokenFixture()
  try {
    const bytes = Buffer.from('same bytes on two devices')
    const blob = await f.root.upload(bytes)
    expect(await f.guest.upload(bytes)).toEqual(blob)
    const pending = () =>
      f.t.db.selectFrom('blob_uploads').select('device_id').where('sha', '=', blob.sha).execute()
    expect(await pending()).toHaveLength(2)
    const ops = ['Agents/One.md', 'Agents/Two.md'].map((path) => ({
      op: 'create' as const,
      path,
      ...blob,
      mtime: 1,
    }))
    const result = await f.guest.commit(ops, 'same-sha')
    expect(result.results.map((entry) => entry.status)).toEqual(['applied', 'applied'])
    expect(await f.guest.commit(ops, 'same-sha')).toEqual(result)
    expect(await pending()).toEqual([
      {
        device_id: (await f.root.json('/connection')).token_id,
      },
    ])
  } finally {
    await f.close()
  }
})

it('projects successive edits of the same file before applying the next operation', async () => {
  const f = await tokenFixture()
  try {
    const base = success(await f.root.create('Agents/Lines.md', 'one\ntwo\n'))
    const first = await f.guest.upload(Buffer.from('ONE\ntwo\n'))
    const second = await f.guest.upload(Buffer.from('one\nTWO\n'))
    const cursor = (await f.guest.manifest()).cursor
    const ops = [first, second].map((blob) => ({
      op: 'modify' as const,
      file_id: base.file_id,
      base_version_id: base.version_id,
      ...blob,
      mtime: 2,
    }))
    const receipt = await f.guest.commit(ops, 'successive-edits')
    const [one, two] = receipt.results.map(success)
    // The merge records the incoming bytes before publishing the merged head.
    expect(two!.seq).toBe(one!.seq + 2)
    expect((await f.guest.content(base.file_id)).toString()).toBe('ONE\nTWO\n')
    const feed = (await f.guest.changes(cursor)).items
    expect(feed.map((event) => event.cursor)).toEqual([one!.seq, one!.seq + 1, two!.seq])
    expect(await f.guest.commit(ops, 'successive-edits')).toEqual(receipt)
  } finally {
    await f.close()
  }
})

it('refreshes the scope inventory after a busy SQLite snapshot', async () => {
  const t = await v2Server()
  const writer = createDb(t.databaseUrl)
  try {
    const deps = { db: t.db, pepper: t.config.tokenPepper, dialect: t.dialect }
    const root = new V2SyncClient((await createUser(deps, 'Owner', t.address)).token)
    const folder = success((await root.commit([{ op: 'mkdir', path: 'Folder' }])).results[0]!)
    const principal = await authenticateToken(deps, root.key)
    const blob = await root.upload(Buffer.from('created after a scope grant'))
    const cursor = (await root.manifest()).cursor
    const inventoryQueries = new Set<object>()
    const scopeCounts: number[] = []
    let guest: V2SyncClient | undefined
    const db = t.db.withPlugin({
      transformQuery({ node, queryId }) {
        if (
          node.kind === 'SelectQueryNode' &&
          node.limit &&
          node.from?.froms.some(
            (from) => TableNode.is(from) && from.table.identifier.name === 'access_scopes'
          )
        )
          inventoryQueries.add(queryId)
        return node
      },
      async transformResult({ result, queryId }) {
        if (inventoryQueries.delete(queryId)) {
          scopeCounts.push(result.rows.length)
          if (scopeCounts.length === 1) {
            // Hold the original read snapshot while a separate connection commits
            // the grant, bypassing the mutex just as an independent process would.
            const grant = await writer.db.transaction().execute((trx) =>
              issueFromPrincipal({ ...deps, db: trx }, principal, {
                scope: { kind: 'folder', id: folder.file_id },
                label: 'Folder',
              })
            )
            guest = new V2SyncClient(grant.token)
          }
        }
        return result
      },
    })
    const receipt = await commitWithToken(
      { ...deps, db, store: t.store, hub: t.hub },
      root.key,
      [{ op: 'create', path: 'Folder/New.md', ...blob, mtime: 1 }],
      'busy-snapshot'
    )
    expect(scopeCounts).toEqual([1, 2])
    const file = success(receipt.results[0]!)
    const expected = [{ type: 'content', file_id: file.file_id, cursor: file.seq }]
    expect((await root.changes(cursor)).items).toMatchObject(expected)
    expect((await guest!.changes(cursor)).items).toMatchObject(expected)
  } finally {
    await writer.close()
    await t.close()
  }
})

it('reauthenticates a root item removed while its create is queued', async () => {
  const t = await v2Server()
  const connection = createDb(t.databaseUrl)
  try {
    const deps = { db: t.db, pepper: t.config.tokenPepper }
    const root = new V2SyncClient((await createUser(deps, 'Owner', t.address)).token)
    const principal = await authenticateToken(deps, root.key)
    const itemId = primaryItemId(principal.token.id)
    const blob = await root.upload(Buffer.from('queued'))
    let markDiscovered!: () => void
    const discovered = new Promise<void>((resolve) => {
      markDiscovered = resolve
    })
    const scopeQueries = new Set<object>()
    const db = connection.db.withPlugin({
      transformQuery({ node, queryId }) {
        if (
          node.kind === 'SelectQueryNode' &&
          node.from?.froms.some(
            (from) => TableNode.is(from) && from.table.identifier.name === 'access_scopes'
          )
        )
          scopeQueries.add(queryId)
        return node
      },
      async transformResult({ result, queryId }) {
        if (scopeQueries.delete(queryId)) markDiscovered()
        return result
      },
    })
    let response: Promise<unknown> | undefined
    await withVaultLock(t.db, t.dialect, principal.space.id, async (trx) => {
      response = commitWithToken(
        { db, dialect: t.dialect, store: t.store, hub: t.hub, pepper: deps.pepper, itemId },
        root.key,
        [{ op: 'create', path: 'Queued.md', ...blob, mtime: 1 }],
        'queued'
      ).catch((error: unknown) => error)
      await Promise.race([
        discovered,
        response.then((value) => {
          throw value
        }),
      ])
      await trx
        .insertInto('access_token_items')
        .values({
          id: itemId,
          token_id: principal.token.id,
          scope_id: principal.scope.id,
          added_by_token_id: null,
          added_at: principal.token.created_at,
          removed_at: new Date().toISOString(),
        })
        .execute()
    })
    expect(await response).toMatchObject({ code: 'forbidden', message: 'scope_removed' })
    expect(await t.db.selectFrom('versions').select('id').execute()).toEqual([])
  } finally {
    await connection.close()
    await t.close()
  }
})
