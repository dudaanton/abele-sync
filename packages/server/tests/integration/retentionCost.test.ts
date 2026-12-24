import type { KyselyPlugin } from 'kysely'
import { afterEach, beforeEach, expect, it } from 'vitest'
import { createUploadManager } from '../../src/blobs/uploads.js'
import { loadConfig } from '../../src/config.js'
import { runRetainedEngineRetention as runRetention } from '../helpers/retainedRetention.js'
import { commit as post, create, putBlob } from '../helpers/ops.js'
import { buildTestApp, TEST_TOKEN_PEPPER, type TestApp } from '../helpers/testApp.js'

/** The trash is kept for good, so what a sweep costs may not multiply it by all of history. */

let t: TestApp
let tok: string
let vaultId: string

beforeEach(async () => {
  t = await buildTestApp()
  const { accountToken } = await t.account()
  vaultId = (await t.vault(accountToken)).vaultId
  tok = (await t.device(accountToken, vaultId)).deviceToken
})
afterEach(async () => {
  await t.close()
})

async function deletedFiles(from: number, to: number): Promise<void> {
  const names = Array.from({ length: to - from }, (_, at) => `gone-${from + at}.md`)
  const made = await post(
    t.app,
    tok,
    vaultId,
    names.map((name) => create(name, 'text'))
  )
  await post(
    t.app,
    tok,
    vaultId,
    made.results.map((one: { file_id: string; version_id: string }) => ({
      op: 'delete',
      file_id: one.file_id,
      base_version_id: one.version_id,
    }))
  )
}

/** One sweep, answering how many times it looked at which file a version belongs to. */
async function visits(): Promise<number> {
  let count = 0
  const counting: KyselyPlugin = {
    transformQuery: ({ node }) => node,
    transformResult: async ({ result }) => {
      for (const row of result.rows) {
        if (!('file_id' in row) || !('retention_class' in row)) continue
        const fileId = row['file_id']
        Object.defineProperty(row, 'file_id', {
          get: () => {
            count += 1
            return fileId
          },
        })
      }
      return result
    },
  }
  const config = loadConfig({
    ABELE_MASTER_KEY: 'ab'.repeat(32),
    ABELE_TOKEN_PEPPER: TEST_TOKEN_PEPPER,
    ABELE_BLOB_DIR: t.store.dir,
  })
  await runRetention({
    db: t.db.withPlugin(counting),
    dialect: 'sqlite',
    store: t.store,
    uploads: createUploadManager({ config, db: t.db, store: t.store }),
    idempotencyTtlMs: 1,
    now: () => new Date(),
  })
  return count
}

it('looks at each version a fixed number of times, however many files are deleted', async () => {
  await putBlob(t.app, tok, 'text')
  await deletedFiles(0, 100)
  const small = await visits()
  await deletedFiles(100, 400)
  const large = await visits()

  expect(small).toBeGreaterThan(0)
  expect(large).toBeLessThanOrEqual(4 * small)
})
