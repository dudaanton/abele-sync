import type { KyselyPlugin } from 'kysely'
import { expect, it } from 'vitest'
import { usage } from '../../src/history/usage.js'
import { updateVaultSettings } from '../legacy/src/vault/vaults.js'
import { commit, create, putBlob } from '../helpers/ops.js'
import { buildTestApp } from '../helpers/testApp.js'

it('counts one moment of the vault when a delete lands while it is counting', async () => {
  const t = await buildTestApp()
  try {
    const { accountToken } = await t.account()
    const { vaultId } = await t.vault(accountToken)
    const { deviceToken } = await t.device(accountToken, vaultId)
    await putBlob(t.app, deviceToken, 'a large file')
    const made = await commit(t.app, deviceToken, vaultId, [create('big.bin', 'a large file')])

    let deleted = false
    const deleting: KyselyPlugin = {
      transformQuery: ({ node }) => node,
      transformResult: async ({ result }) => {
        if (!deleted) {
          deleted = true
          const gone = await commit(t.app, deviceToken, vaultId, [
            {
              op: 'delete',
              file_id: made.results[0].file_id,
              base_version_id: made.results[0].version_id,
            },
          ])
          expect(gone.results[0].status).toBe('applied')
        }
        return result
      },
    }

    // The delete lands after the first read: the answer is the vault before it, whole.
    expect(await usage(t.db.withPlugin(deleting), vaultId)).toEqual({
      live_bytes: 12,
      history_bytes: 0,
      trash_bytes: 0,
      quota_bytes: null,
      by_kind: { attachment: { live_bytes: 12, count: 1 } },
    })
    expect(deleted).toBe(true)
    expect(await usage(t.db, vaultId)).toMatchObject({
      live_bytes: 0,
      history_bytes: 0,
      trash_bytes: 12,
      by_kind: {},
    })
  } finally {
    await t.close()
  }
})

it('counts the bytes against the quota of the same moment', async () => {
  const t = await buildTestApp()
  try {
    const { accountToken } = await t.account()
    const { vaultId } = await t.vault(accountToken)
    const { deviceToken } = await t.device(accountToken, vaultId)
    const deps = { db: t.db, dialect: 'sqlite' as const }
    await updateVaultSettings(deps, vaultId, { quota_bytes: 200 })
    await putBlob(t.app, deviceToken, 'a large file')
    await commit(t.app, deviceToken, vaultId, [create('big.bin', 'a large file')])

    let lowered = false
    const lowering: KyselyPlugin = {
      transformQuery: ({ node }) => node,
      transformResult: async ({ result }) => {
        if (!lowered) {
          lowered = true
          await updateVaultSettings(deps, vaultId, { quota_bytes: 5 })
        }
        return result
      },
    }

    expect(await usage(t.db.withPlugin(lowering), vaultId)).toMatchObject({
      live_bytes: 12,
      quota_bytes: 200,
    })
    expect(lowered).toBe(true)
    expect((await usage(t.db, vaultId)).quota_bytes).toBe(5)
  } finally {
    await t.close()
  }
})

it('refuses to count a vault that is not there', async () => {
  const t = await buildTestApp()
  try {
    await expect(usage(t.db, 'no-such-vault')).rejects.toMatchObject({ code: 'not_found' })
  } finally {
    await t.close()
  }
})
