import Database from 'better-sqlite3'
import pg from 'pg'
import { PG_TEST_URL } from '../helpers/tempDb.js'
import { performance } from 'node:perf_hooks'
import { expect, it, vi } from 'vitest'
import { createUser } from '../../src/access/tokens.js'
import { v2Server } from '../helpers/v2Server.js'
import { V2SyncClient } from '../helpers/v2SyncClient.js'

const dialects = PG_TEST_URL ? (['sqlite', 'pg'] as const) : (['sqlite'] as const)
const shapes = ['root', 'nested', 'modify'] as const
it.each(dialects.flatMap((dialect) => shapes.map((shape) => [dialect, shape] as const)))(
  'bounds native prepares and executions for 100 operations on %s (%s)',
  async (dialect, shape) => {
    let executionsOnSqlite = 0
    const prepare = Database.prototype.prepare
    const preparesOnSqlite = vi.spyOn(Database.prototype, 'prepare').mockImplementation(function (
      this: Database.Database,
      sql
    ) {
      const statement = prepare.call(this, sql) as Database.Statement<unknown[]>
      const all = statement.all.bind(statement)
      const run = statement.run.bind(statement)
      statement.all = (...args) => {
        executionsOnSqlite++
        return all(...args)
      }
      statement.run = (...args) => {
        executionsOnSqlite++
        return run(...args)
      }
      return statement
    })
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
          path: `${shape === 'nested' ? 'Existing/Deep/' : ''}${prefix}-${index}.md`,
          ...blob,
          mtime: 1,
        }))
      const warm = await root.commit(batch('warm'))
      const measured =
        shape === 'modify'
          ? await root.upload(Buffer.alloc(4096, 66)).then((changed) =>
              warm.results.map((result) => {
                if (result.status !== 'applied') throw new Error('warm create failed')
                return {
                  op: 'modify' as const,
                  file_id: result.file_id,
                  base_version_id: result.version_id,
                  ...changed,
                  mtime: 2,
                }
              })
            )
          : batch('measured')
      const before = {
        prepares: preparesOnSqlite.mock.calls.length,
        executions: executionsOnSqlite,
        queries: queries.mock.calls.length,
      }
      const cpu = process.cpuUsage()
      const start = performance.now()
      const answer = await root.commit(measured)
      const wallMs = performance.now() - start
      const elapsed = process.cpuUsage(cpu)
      const prepares = preparesOnSqlite.mock.calls.length - before.prepares
      const executions =
        dialect === 'pg'
          ? queries.mock.calls.length - before.queries
          : executionsOnSqlite - before.executions
      console.info({ prepares, executions, wallMs, cpuMs: (elapsed.user + elapsed.system) / 1000 })
      expect(answer.results.map((result) => result.status)).toEqual(Array(100).fill('applied'))
      expect(executions).toBeGreaterThan(0)
      expect(executions).toBeLessThanOrEqual(
        shape === 'modify' ? 3150 : shape === 'nested' ? 3650 : 3450
      )
      if (dialect === 'sqlite') expect(prepares).toBeLessThanOrEqual(64)
    } finally {
      preparesOnSqlite.mockRestore()
      queries.mockRestore()
      await t.close()
    }
  },
  120_000
)
