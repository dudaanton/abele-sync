import { CompiledQuery, type KyselyPlugin, type RootOperationNode } from 'kysely'
import { afterEach, beforeEach, describe, expect, it } from 'vitest'
import type { V2CommitOp } from '@abele/sync-protocol'
import { commitWithToken } from '../../src/access/commit.js'
import { success, tokenFixture } from '../helpers/tokenFixture.js'

/** What one op of a token's batch costs may not grow with what the vault already holds. */

let f: Awaited<ReturnType<typeof tokenFixture>>
beforeEach(async () => {
  f = await tokenFixture()
})
afterEach(async () => {
  await f.close()
})

/** Commit as the root token, answering with the results and every select the commit ran. */
async function watched(ops: V2CommitOp[]) {
  const nodes: RootOperationNode[] = []
  const recording: KyselyPlugin = {
    transformQuery: ({ node }) => {
      nodes.push(node)
      return node
    },
    transformResult: async ({ result }) => result,
  }
  const answer = await commitWithToken(
    {
      db: f.t.db.withPlugin(recording),
      dialect: f.t.dialect,
      store: f.t.store,
      hub: f.t.hub,
      pepper: f.t.config.tokenPepper,
    },
    f.root.key,
    ops
  )
  const executor = f.t.db.getExecutor()
  const queries = nodes.flatMap((node) =>
    node.kind === 'SelectQueryNode' ? [executor.compileQuery(node, { queryId: 'plan' })] : []
  )
  return { results: answer.results, queries }
}

const outcome = (result: Awaited<ReturnType<typeof watched>>['results'][number] | undefined) =>
  result?.status === 'rejected' ? result.code : result?.status

/** The queries that list every live file, by the plan SQLite makes for them. */
async function listsEveryFile(queries: CompiledQuery[]): Promise<string[]> {
  const found: string[] = []
  for (const query of queries) {
    if (!/from "files"/.test(query.sql)) continue
    const { rows } = await f.t.db.executeQuery<{ detail: string }>(
      CompiledQuery.raw(`explain query plan ${query.sql}`, [...query.parameters])
    )
    const reads = rows.map((row) => row.detail).filter((one) => /^(SEARCH|SCAN) files/.test(one))
    if (reads.some((read) => !/(path_ci|path|id)[=<>]/.test(read.replace('vault_id=', ''))))
      found.push(query.sql)
  }
  return found
}

it('places a batch without listing the files of the vault, and lists its folders once', async () => {
  const blob = await f.root.upload(Buffer.from('text'))
  const moving = success(await f.root.create('Agents/moving.md', 'text'))
  const { results, queries } = await watched([
    ...Array.from({ length: 20 }, (_, at) => ({
      op: 'create' as const,
      path: `Agents/n-${at}.md`,
      ...blob,
      mtime: 1,
    })),
    {
      op: 'move',
      file_id: moving.file_id,
      base_version_id: moving.version_id,
      to_path: 'Agents/moved.md',
    },
  ])

  expect(results.map(outcome)).toEqual(Array(21).fill('applied'))
  expect(await listsEveryFile(queries)).toEqual([])
  expect(
    queries.filter(({ sql }) => /from "directories"/.test(sql) && !/"id" = /.test(sql))
  ).toHaveLength(1)
})

it('brings a deleted file back to its free name without listing the files of the vault', async () => {
  const file = success(await f.root.create('Agents/back.md', 'text'))
  await f.root.commit([{ op: 'delete', file_id: file.file_id, base_version_id: file.version_id }])
  const { results, queries } = await watched([
    { op: 'restore', file_id: file.file_id, version_id: file.version_id },
  ])
  expect(results[0]).toMatchObject({ status: 'applied', path: 'Agents/back.md' })
  expect(await listsEveryFile(queries)).toEqual([])
})

describe('still finds what is in the way', () => {
  it.each([
    ['a file where a folder is', 'Agents', 'path_taken'],
    ['another spelling of a folder', 'agents/n.md', 'path_taken'],
    ['a file inside a file', 'plain.md/inner.md', 'path_taken'],
    ['a name that only begins like the folder', 'Agents0', 'applied'],
    ['a name with a wildcard in it', 'Agent_', 'applied'],
  ])('%s', async (_what, path, expected) => {
    success(await f.root.create('plain.md', 'text'))
    expect(outcome((await f.root.create(path, 'text')) as never)).toBe(expected)
  })

  it('a folder an earlier op of the same batch made, moved or deleted', async () => {
    const blob = await f.root.upload(Buffer.from('text'))
    const file = (path: string): V2CommitOp => ({ op: 'create', path, ...blob, mtime: 1 })
    const old = success((await f.root.commit([{ op: 'mkdir', path: 'Old' }])).results[0]!)
    const gone = success((await f.root.commit([{ op: 'mkdir', path: 'Gone' }])).results[0]!)
    const { results } = await watched([
      { op: 'mkdir', path: 'Made' },
      file('made'),
      file('Deep/Er/n.md'),
      file('deep'),
      file('Deep/er'),
      {
        op: 'move_directory',
        file_id: old.file_id,
        base_version_id: old.version_id,
        to_path: 'New',
      },
      file('new'),
      file('Old'),
      { op: 'delete_directory', file_id: gone.file_id, base_version_id: gone.version_id },
      file('gone'),
    ])
    expect(results.map(outcome)).toEqual([
      'applied',
      'path_taken',
      'applied',
      'path_taken',
      'path_taken',
      'applied',
      'path_taken',
      'applied',
      'applied',
      'applied',
    ])
  })

  it('a folder renamed to another case of its own name keeps its files', async () => {
    success(await f.root.create('Agents/n.md', 'text'))
    const dir = (await f.root.manifest()).items.find((item) => item.path === 'Agents')!
    const { results } = await watched([
      {
        op: 'move_directory',
        file_id: dir.file_id,
        base_version_id: dir.version_id,
        to_path: 'agents',
      },
    ])
    expect(results.map(outcome)).toEqual(['applied'])
    expect((await f.root.manifest()).items.map((item) => item.path).sort()).toEqual([
      'agents',
      'agents/n.md',
    ])
  })
})
