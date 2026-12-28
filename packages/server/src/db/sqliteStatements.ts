import { AsyncLocalStorage } from 'node:async_hooks'
import type BetterSqlite from 'better-sqlite3'
import type { SqliteDatabase } from 'kysely'

const MAX_STATEMENTS = 128
const MAX_SQL_LENGTH = 4096
const migration = new AsyncLocalStorage<boolean>()

export function withoutSqliteStatementCache<T>(run: () => T): T {
  return migration.run(true, run)
}

/** The Kysely SQLite interface only needs prepare and close. Keep the native
 * statement private so a caller cannot mutate its bindings or result mode. */
export function cachedSqlite(sqlite: BetterSqlite.Database): SqliteDatabase {
  const statements = new Map<string, BetterSqlite.Statement>()
  return {
    prepare(sql) {
      // Unknown commands include schema changes and connection pragmas. Clear
      // before executing them, even if they fail or are later rolled back.
      // SQLite itself reparses native statements after external schema changes.
      const cacheable =
        /^(select|insert|update|delete|begin|commit|rollback)\b/i.test(sql) &&
        sql.length <= MAX_SQL_LENGTH &&
        !migration.getStore()
      if (!cacheable && (!/^(select|insert|update|delete)\b/i.test(sql) || migration.getStore()))
        statements.clear()

      let statement: BetterSqlite.Statement | undefined
      const get = () => {
        if (statement && !statement.busy) return statement
        if (!cacheable) return sqlite.prepare(sql)
        const cached = statements.get(sql)
        if (cached?.busy) return sqlite.prepare(sql)
        statement = cached ?? sqlite.prepare(sql)
        if (cached) statements.delete(sql)
        else if (statements.size === MAX_STATEMENTS) {
          const oldest = statements.keys().next()
          if (!oldest.done) statements.delete(oldest.value)
        }
        statements.set(sql, statement)
        return statement
      }

      return {
        get reader() {
          statement = get()
          return statement.reader
        },
        all: (parameters) => get().all(parameters),
        run: (parameters) => get().run(parameters),
        // An iterator may outlive this call. Its statement never enters the cache.
        iterate: (parameters) => sqlite.prepare(sql).iterate(parameters),
      }
    },
    close() {
      statements.clear()
      sqlite.close()
    },
  }
}
