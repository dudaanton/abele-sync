import Sqlite from 'better-sqlite3'
import { expect, it, vi } from 'vitest'
import { cachedSqlite, withoutSqliteStatementCache } from '../../src/db/sqliteStatements.js'

it('binds fresh values and preserves affected counts, returning rows, and rollback', () => {
  const native = new Sqlite(':memory:')
  const db = cachedSqlite(native)
  try {
    db.prepare('create table counters (id integer primary key, n integer)').run([])
    const insert = 'insert into counters values (?, ?)'
    expect(db.prepare(insert).run([1, 10]).changes).toBe(1)
    expect(db.prepare(insert).run([2, 20]).changes).toBe(1)
    const update = 'update counters set n = n + ? where id = ? returning n'
    db.prepare('begin').run([])
    expect(db.prepare(update).all([3, 1])).toEqual([{ n: 13 }])
    expect(db.prepare(update).all([4, 2])).toEqual([{ n: 24 }])
    db.prepare('rollback').run([])
    const read = 'select n from counters where id = ?'
    expect(db.prepare(read).all([2])).toEqual([{ n: 20 }])
    expect(db.prepare(read).all([1])).toEqual([{ n: 10 }])
  } finally {
    db.close()
  }
})

it('bypasses iterators and migrations and evicts old statements', () => {
  const native = new Sqlite(':memory:')
  const prepare = vi.spyOn(native, 'prepare')
  const db = cachedSqlite(native)
  try {
    const sql = 'select ? as value union all select ?'
    const first = db.prepare(sql).iterate([1, 2])
    const second = db.prepare(sql).iterate([3, 4])
    expect(first.next().value).toEqual({ value: 1 })
    expect(second.next().value).toEqual({ value: 3 })
    expect(db.prepare(sql).all([5, 6])).toEqual([{ value: 5 }, { value: 6 }])
    expect(first.next().value).toEqual({ value: 2 })
    expect(second.next().value).toEqual({ value: 4 })
    first.return?.()
    second.return?.()
    expect(prepare).toHaveBeenCalledTimes(3)
    db.prepare(sql).all([7, 8])
    expect(prepare).toHaveBeenCalledTimes(3)

    for (let n = 0; n < 128; n++) db.prepare(`select ${n}`).all([])
    prepare.mockClear()
    db.prepare(sql).all([9, 10])
    expect(prepare).toHaveBeenCalledTimes(1)
    db.prepare('create table migrated (id integer)').run([])
    db.prepare(sql).all([11, 12])
    expect(prepare).toHaveBeenCalledTimes(3)
    withoutSqliteStatementCache(() => {
      db.prepare(sql).all([1, 2])
      db.prepare(sql).all([1, 2])
    })
    expect(prepare).toHaveBeenCalledTimes(5)
  } finally {
    db.close()
  }
})
