import { CompiledQuery, type KyselyPlugin, type RootOperationNode } from 'kysely'
import { afterEach, beforeEach, expect, it } from 'vitest'
import type { Actor, CommitOp } from '@abele/sync-protocol'
import { commit } from '../../src/oplog/commit.js'
import { liveBytes } from '../../src/oplog/commitHead.js'
import { usage } from '../../src/history/usage.js'
import { create, putBlob, shaOf } from '../helpers/ops.js'
import { buildTestApp, type TestApp } from '../helpers/testApp.js'

/** What one op of a batch costs may not grow with the files the vault already holds. */

let t: TestApp
let tok: string
let vaultId: string
const actor: Actor = { kind: 'system', id: 'test', name: 'test' }

beforeEach(async () => {
  t = await buildTestApp()
  const { accountToken } = await t.account()
  vaultId = (await t.vault(accountToken)).vaultId
  tok = (await t.device(accountToken, vaultId)).deviceToken
})
afterEach(async () => {
  await t.close()
})

/** The quota straight into the row: this file is about counting, not about who may set one. */
async function setQuota(quotaBytes: number): Promise<void> {
  const row = await t.db
    .selectFrom('vaults')
    .select('settings')
    .where('id', '=', vaultId)
    .executeTakeFirstOrThrow()
  const settings = JSON.stringify({ ...JSON.parse(row.settings), quota_bytes: quotaBytes })
  await t.db.updateTable('vaults').set({ settings }).where('id', '=', vaultId).execute()
}

/** Commit the ops, answering with them and with every select the commit ran. */
async function watched(ops: CommitOp[]) {
  const nodes: RootOperationNode[] = []
  const recording: KyselyPlugin = {
    transformQuery: ({ node }) => {
      nodes.push(node)
      return node
    },
    transformResult: async ({ result }) => result,
  }
  const answer = await commit(
    { db: t.db.withPlugin(recording), dialect: 'sqlite', store: t.store, hub: t.hub },
    vaultId,
    actor,
    ops
  )
  const executor = t.db.getExecutor()
  const queries = nodes.flatMap((node) =>
    node.kind === 'SelectQueryNode' ? [executor.compileQuery(node, { queryId: 'plan' })] : []
  )
  return { answer, queries }
}

it('sums the live files once for a whole batch under a quota', async () => {
  await setQuota(1000)
  await putBlob(t.app, tok, 'text')
  const ops = Array.from({ length: 50 }, (_, at) => create(`n-${at}.md`, 'text') as CommitOp)

  const { answer, queries } = await watched(ops)

  expect(answer.results.every((one) => one.status === 'applied')).toBe(true)
  const sums = queries.filter(({ sql }) => /sum\(/.test(sql) && /from "files"/.test(sql))
  expect(sums).toHaveLength(1)
})

it('carries every kind of op into the live bytes the quota is checked against', async () => {
  await putBlob(t.app, tok, '1234')
  await putBlob(t.app, tok, '12345678')
  const made = await watched([
    create('a.bin', '1234') as CommitOp,
    create('b.bin', '1234') as CommitOp,
  ])
  const [a, b] = made.answer.results
  if (a?.status !== 'applied' || b?.status !== 'applied') throw new Error('not created')
  await setQuota(12)

  const { answer } = await watched([
    // 8 live; 4 more fill the quota, and nothing else fits.
    create('c.bin', '1234') as CommitOp,
    create('d.bin', '1234') as CommitOp,
    // A move weighs nothing; the delete frees 4, which the growing modify then takes.
    { op: 'move', file_id: a.file_id, base_version_id: a.version_id, to_path: 'moved.bin' },
    { op: 'delete', file_id: b.file_id, base_version_id: b.version_id },
    {
      op: 'modify',
      file_id: a.file_id,
      base_version_id: a.version_id,
      sha: shaOf('12345678'),
      size: 8,
      mtime: 9,
    },
    { op: 'restore', file_id: b.file_id, version_id: b.version_id },
  ])

  expect(answer.results.map((one) => (one.status === 'rejected' ? one.code : one.status))).toEqual([
    'applied',
    'quota_exceeded',
    'applied',
    'applied',
    'applied',
    'quota_exceeded',
  ])
  expect((await usage(t.db, vaultId)).live_bytes).toBe(12)
})

it('holds the carried live bytes equal to a fresh count after every way a head can change', async () => {
  const texts = [
    'a\n\nb\n\nc\n',
    'A1\n\nb\n\nc\n',
    'a\n\nb\n\nC22\n',
    'old',
    'newer',
    'loser!!',
    'clash',
  ]
  for (const text of texts) await putBlob(t.app, tok, text)
  const made = await watched([
    create('merged.md', texts[0]!) as CommitOp,
    create('picked.bin', 'old') as CommitOp,
    create('revived.bin', 'old') as CommitOp,
  ])
  const [merged, picked, revived] = made.answer.results.map((one) => {
    if (one.status !== 'applied') throw new Error('not created')
    return one
  })
  await setQuota(1000)
  const write = (one: { file_id: string; version_id: string }, text: string, mtime: number) =>
    ({
      op: 'modify',
      file_id: one.file_id,
      base_version_id: one.version_id,
      sha: shaOf(text),
      size: Buffer.byteLength(text),
      mtime,
    }) as CommitOp
  const carried: Array<number | undefined> = []
  const counted: number[] = []

  const answer = await commit(
    {
      db: t.db,
      dialect: 'sqlite',
      store: t.store,
      hub: t.hub,
      afterOp: async (ctx) => {
        carried.push(ctx.live)
        counted.push(await liveBytes({ ...ctx, live: undefined }))
      },
    },
    vaultId,
    actor,
    [
      write(merged!, texts[1]!, 2),
      write(merged!, texts[2]!, 3),
      write(picked!, 'newer', 9),
      write(picked!, 'loser!!', 2),
      { op: 'delete', file_id: revived!.file_id, base_version_id: revived!.version_id },
      write(revived!, 'newer', 9),
      create('picked.bin', 'clash') as CommitOp,
      write({ ...merged!, version_id: 'a version long gone' }, 'clash', 9),
    ]
  )

  expect(answer.results.map((one) => one.status)).toEqual([
    'applied',
    'merged',
    'applied',
    'merged',
    'applied',
    'applied',
    'merged',
    'conflict',
  ])
  expect(carried).toEqual(counted)
})

it('looks for a folder in the way by the path index alone', async () => {
  await putBlob(t.app, tok, 'text')
  const { queries } = await watched([create('Folder/Sub/n.md', 'text') as CommitOp])

  const onPaths = queries.filter(({ sql }) => /from "files"[\s\S]*where[\s\S]*path_ci/.test(sql))
  expect(onPaths.length).toBeGreaterThan(0)
  for (const query of onPaths) {
    const { rows } = await t.db.executeQuery<{ detail: string }>(
      CompiledQuery.raw(`explain query plan ${query.sql}`, [...query.parameters])
    )
    const reads = rows.map((row) => row.detail).filter((detail) => /^(SEARCH|SCAN) /.test(detail))
    expect(reads.length).toBeGreaterThan(0)
    for (const read of reads) expect(read, query.sql).toMatch(/path_ci[=<>]/)
  }
})

it.each([
  ['a file where a folder is', 'Folder', 'path_taken'],
  ['a file inside a file', 'plain.md/inner.md', 'path_taken'],
  ['a name the folder name only begins', 'Folde', 'applied'],
  ['a name that only begins like the folder', 'Folder0', 'applied'],
  ['a name with a wildcard in it', 'F_lder', 'applied'],
])('still tells %s', async (_what, path, outcome) => {
  await putBlob(t.app, tok, 'text')
  await watched([create('FOLDER/n.md', 'text') as CommitOp, create('plain.md', 'text') as CommitOp])

  const { answer } = await watched([create(path, 'text') as CommitOp])

  const [one] = answer.results
  expect(one?.status === 'rejected' ? one.code : one?.status).toBe(outcome)
})
