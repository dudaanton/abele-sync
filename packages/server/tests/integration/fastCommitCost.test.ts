import pg from 'pg'
import { PG_TEST_URL } from '../helpers/tempDb.js'
import { performance } from 'node:perf_hooks'
import { expect, it, vi } from 'vitest'
import { createUser } from '../../src/access/tokens.js'
import { v2Server } from '../helpers/v2Server.js'
import { V2SyncClient } from '../helpers/v2SyncClient.js'

const counts = vi.hoisted(() => ({ prepares: 0, executions: 0 }))
vi.mock('better-sqlite3', async (importOriginal) => {
  const { default: Database } = await importOriginal<typeof import('better-sqlite3')>()
  const prepare = Database.prototype.prepare
  Database.prototype.prepare = function (sql: string) {
    counts.prepares++
    const statement = prepare.call(this, sql)
    for (const method of ['all', 'run'] as const) {
      const execute = statement[method]
      statement[method] = (...args) => {
        counts.executions++
        return execute.apply(statement, args)
      }
    }
    return statement
  }
  return { default: Database }
})

it.each(PG_TEST_URL ? (['sqlite', 'pg'] as const) : (['sqlite'] as const))(
  'bounds native prepares and executions for 100 root creates on %s',
  async (dialect) => {
    const queries = vi.spyOn(pg.Client.prototype, 'query')
    const t = await v2Server(dialect)
    try {
      const issued = await createUser(
        { db: t.db, pepper: t.config.tokenPepper },
        'Owner',
        t.address
      )
      const root = new V2SyncClient(issued.token)
      const blob = await root.upload(Buffer.alloc(4096, 65))
      const batch = (prefix: string) =>
        Array.from({ length: 100 }, (_, index) => ({
          op: 'create' as const,
          path: `${prefix}-${index}.md`,
          ...blob,
          mtime: 1,
        }))
      await root.commit(batch('warm'))
      const before = { ...counts, queries: queries.mock.calls.length }
      const cpu = process.cpuUsage()
      const start = performance.now()
      const answer = await root.commit(batch('measured'))
      const wallMs = performance.now() - start
      const elapsed = process.cpuUsage(cpu)
      const prepares = counts.prepares - before.prepares
      const executions =
        dialect === 'pg'
          ? queries.mock.calls.length - before.queries
          : counts.executions - before.executions
      console.info({ prepares, executions, wallMs, cpuMs: (elapsed.user + elapsed.system) / 1000 })
      expect(answer.results.map((result) => result.status)).toEqual(Array(100).fill('applied'))
      expect(executions).toBeLessThanOrEqual(4650)
      if (dialect === 'sqlite') expect(prepares).toBeLessThanOrEqual(64)
    } finally {
      queries.mockRestore()
      await t.close()
    }
  }
)
