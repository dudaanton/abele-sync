import { afterEach, beforeEach, describe, expect, it } from 'vitest'
import { createUser } from '../../src/access/tokens.js'
import type { Dialect } from '../../src/db/connect.js'
import { PG_TEST_URL } from '../helpers/tempDb.js'
import { v2Server, type V2Server } from '../helpers/v2Server.js'
import { V2SyncClient } from '../helpers/v2SyncClient.js'

/**
 * A lost conflict answer whose copy has changed since. A client that says it knows the code is
 * told exactly that; any other parses the codes it was built with and gets the answer it always had.
 */
const KNOWS = { 'abele-client-capabilities': 'read-only, conflict-outcome' }
const OLDER = { 'abele-client-capabilities': 'read-only,token-item-count' }

function outcomeCode(dialect: Dialect): void {
  let server: V2Server
  let owner: V2SyncClient
  let ops: unknown[]

  const commit = (key: string, headers: Record<string, string>, body = ops) =>
    owner.request('/commit', 'POST', { ops: body }, { 'idempotency-key': key, ...headers })

  beforeEach(async () => {
    server = await v2Server(dialect)
    const deps = { db: server.db, pepper: server.config.tokenPepper, dialect }
    owner = new V2SyncClient((await createUser(deps, 'Owner', server.address)).token)
    await owner.create('N.md', 'base\n')
    const base = (await owner.manifest()).items.find((item) => item.path === 'N.md')!
    const modify = async (text: string, file = base.file_id, version = base.version_id) => ({
      op: 'modify' as const,
      file_id: file,
      base_version_id: version,
      ...(await owner.upload(Buffer.from(text))),
      mtime: 5,
    })
    await owner.commit([await modify('head\n')])
    ops = [await modify('incoming\n')]
    const lost = await commit('lost', OLDER)
    const copy = (await lost.json()).results[0]
    expect(copy.status).toBe('conflict')
    await owner.commit([await modify('edited\n', copy.conflict_file_id, copy.conflict_version_id)])
  })
  afterEach(async () => {
    await server.close()
  })

  it('names the refusal of a replayed request', async () => {
    for (const headers of [OLDER, {}]) {
      const older = await commit('lost', headers)
      expect(older.status).toBe(404)
      expect(older.headers.get('x-abele-error-code')).toBe('not_found')
      expect((await older.json()).error).toEqual({
        code: 'not_found',
        message: 'recorded conflict outcome unavailable',
        details: {},
      })
    }
    const knows = await commit('lost', KNOWS)
    expect(knows.status).toBe(404)
    expect(knows.headers.get('x-abele-error-code')).toBe('conflict_outcome_unavailable')
    expect((await knows.json()).error.code).toBe('conflict_outcome_unavailable')
  })

  it('names the refusal of the same edit sent again, whoever first got the receipt', async () => {
    const result = async (key: string, headers: Record<string, string>) => {
      const response = await commit(key, headers)
      expect(response.status).toBe(200)
      return (await response.json()).results[0]
    }
    const older = {
      status: 'rejected',
      code: 'not_found',
      message: 'existing conflict outcome unavailable',
    }
    const knows = { ...older, code: 'conflict_outcome_unavailable' }
    expect(await result('older first', OLDER)).toEqual(older)
    expect(await result('older first', KNOWS)).toEqual(knows)
    expect(await result('newer first', KNOWS)).toEqual(knows)
    expect(await result('newer first', OLDER)).toEqual(older)
    // What is kept is readable by a server that never heard of the code.
    const { response } = await server.db
      .selectFrom('idempotency')
      .select('response')
      .where('key', '=', 'newer first')
      .executeTakeFirstOrThrow()
    expect(JSON.parse(response).results[0]).toEqual(older)
  })

  it('leaves every other missing thing not_found', async () => {
    const response = await commit('other', KNOWS, [
      { op: 'delete', file_id: 'nothing', base_version_id: 'nothing' },
    ])
    expect((await response.json()).results[0]).toMatchObject({
      status: 'rejected',
      code: 'not_found',
    })
  })
}

describe('unavailable conflict outcome (sqlite)', () => outcomeCode('sqlite'))
describe.skipIf(!PG_TEST_URL)('unavailable conflict outcome (pg)', () => outcomeCode('pg'))
