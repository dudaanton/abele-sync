import type { KyselyPlugin } from 'kysely'
import { expect, it } from 'vitest'
import { stats } from '../../src/admin-cli/operator.js'
import { success, tokenFixture } from '../helpers/tokenFixture.js'

it('counts a file deleted during the count as live or as trash, never as both', async () => {
  const f = await tokenFixture()
  try {
    const file = success(await f.root.create('Agents/a.md', 'hello'))
    let deleted = false
    const deleting: KyselyPlugin = {
      transformQuery: ({ node }) => node,
      transformResult: async ({ result }) => {
        if (!deleted) {
          deleted = true
          success(
            (
              await f.root.commit([
                { op: 'delete', file_id: file.file_id, base_version_id: file.version_id },
              ])
            ).results[0]!
          )
        }
        return result
      },
    }

    expect(await stats({ db: f.t.db.withPlugin(deleting) }, f.space)).toMatchObject({
      file_count: 1,
      bytes: 5,
      trash_bytes: 0,
    })
    expect(deleted).toBe(true)
    expect(await stats({ db: f.t.db }, f.space, 'Agents')).toMatchObject({
      file_count: 0,
      bytes: 0,
      trash_bytes: 5,
    })
  } finally {
    await f.close()
  }
})
