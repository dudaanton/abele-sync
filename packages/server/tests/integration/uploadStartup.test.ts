import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { createUser } from '../../src/access/tokens.js'
import type { Dialect } from '../../src/db/connect.js'
import { shaOf } from '../helpers/ops.js'
import { PG_TEST_URL } from '../helpers/tempDb.js'
import { v2Server, type V2Server } from '../helpers/v2Server.js'
import { V2SyncClient } from '../helpers/v2SyncClient.js'

/** The server dies between claiming a completion and finishing it; the next one picks it up. */
function uploadStartup(dialect: Dialect): void {
  const PART = 1024
  let server: V2Server
  let owner: V2SyncClient

  beforeEach(async () => {
    server = await v2Server(dialect)
    const deps = { db: server.db, pepper: server.config.tokenPepper, dialect }
    owner = new V2SyncClient((await createUser(deps, 'Owner', server.address)).token)
  })
  afterEach(async () => {
    vi.restoreAllMocks()
    await server.close()
  })

  const begin = (bytes: Buffer) =>
    owner.json(`/uploads/${shaOf(bytes)}/begin`, 'POST', {
      size: bytes.length,
      max_part_bytes: PART,
    })
  /** An upload that was claimed for completion with only these parts on disk. */
  const interrupted = async (bytes: Buffer, parts: number[]) => {
    const { upload_id } = await begin(bytes)
    for (const part of parts) {
      const response = await owner.request(
        `/uploads/${shaOf(bytes)}/${upload_id}/${part}`,
        'PUT',
        bytes.subarray(part * PART, (part + 1) * PART)
      )
      expect(response.status).toBe(204)
    }
    await server.db
      .updateTable('uploads')
      .set({ completing_at: new Date().toISOString() })
      .where('id', '=', upload_id)
      .execute()
    return upload_id as string
  }
  const uploads = () => server.db.selectFrom('uploads').select(['id', 'completing_at']).execute()

  it('hands the same upload back after a restart, with the parts it has', async () => {
    const bytes = Buffer.alloc(2 * PART, 6)
    const id = await interrupted(bytes, [0])
    await server.restart()
    expect(await begin(bytes)).toMatchObject({ upload_id: id, received: [0] })
    expect(await uploads()).toHaveLength(1)
  })

  it('finishes an upload whose parts are all there, counted once against the quota', async () => {
    const bytes = Buffer.alloc(2 * PART, 7)
    await interrupted(bytes, [0, 1])
    await server.restart()
    expect(await uploads()).toEqual([])
    expect(await server.db.selectFrom('blob_uploads').select(['sha', 'size']).execute()).toEqual([
      { sha: shaOf(bytes), size: bytes.length },
    ])
    expect((await owner.request(`/uploads/${shaOf(bytes)}`, 'HEAD')).status).toBe(200)
  })

  it('starts when an upload cannot be finished, and leaves it to its device', async () => {
    const stuck = Buffer.alloc(2 * PART, 8)
    const fine = Buffer.alloc(2 * PART, 9)
    const id = await interrupted(stuck, [0, 1])
    await interrupted(fine, [0, 1])
    const logged = vi.spyOn(console, 'error').mockImplementation(() => undefined)
    const put = server.store.putChunks.bind(server.store)
    const full = vi.spyOn(server.store, 'putChunks').mockImplementation(async (sha, source) => {
      if (sha === shaOf(stuck))
        throw Object.assign(new Error('ENOSPC: no space left on device'), { code: 'ENOSPC' })
      return put(sha, source)
    })
    await server.restart()
    expect(await uploads()).toEqual([{ id, completing_at: null }])
    expect(await server.store.has(shaOf(fine))).toBe(true)
    expect(String(logged.mock.calls)).toContain('ENOSPC')
    full.mockRestore()
    // Every part is still there, so the device only has to ask for the end of it again.
    expect(await begin(stuck)).toMatchObject({ upload_id: id, received: [0, 1] })
    const done = await owner.request(`/uploads/${shaOf(stuck)}/${id}/complete`, 'POST', {})
    expect(done.status).toBe(201)
  })
}

describe('upload recovery at start (sqlite)', () => uploadStartup('sqlite'))
describe.skipIf(!PG_TEST_URL)('upload recovery at start (pg)', () => uploadStartup('pg'))
