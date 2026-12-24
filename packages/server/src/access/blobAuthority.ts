import type { Kysely } from 'kysely'
import type { Database } from '../db/schema.js'
import { AbeleError } from '@abele/sync-protocol'
import type { UploadOwner } from '../blobs/pending.js'
import {
  authenticateTokenId,
  requireWrite,
  type AccessDeps,
  type TokenPrincipal,
} from './tokens.js'
import { activeScope } from './visibility.js'

/** The same byte entitlement for commit and upload deduplication; SHA alone grants none. */
export async function ownsBlob(db: Kysely<Database>, principal: TokenPrincipal, sha: string) {
  const uploaded = await db
    .selectFrom('blob_uploads')
    .select('sha')
    .where('vault_id', '=', principal.space.id)
    .where('device_id', '=', principal.token.id)
    .where('sha', '=', sha)
    .executeTakeFirst()
  const named = uploaded
    ? uploaded
    : await db
        .selectFrom('scope_versions')
        .innerJoin('versions', 'versions.id', 'scope_versions.version_id')
        .innerJoin('scope_members', (join) =>
          join
            .onRef('scope_members.file_id', '=', 'scope_versions.file_id')
            .onRef('scope_members.scope_id', '=', 'scope_versions.scope_id')
        )
        .select('versions.id')
        .where('scope_versions.scope_id', '=', principal.scope.id)
        .where('versions.vault_id', '=', principal.space.id)
        .where('versions.blob_sha', '=', sha)
        .executeTakeFirst()

  return named !== undefined
}

/**
 * What an upload's owner must still be when the upload is opened, sent, completed or recovered: a
 * live token that may write, in the space of the upload, with its scope still there.
 */
export function authorizeUploads(access: Omit<AccessDeps, 'db'>) {
  return async (db: Kysely<Database>, owner: UploadOwner): Promise<void> => {
    const deps = { ...access, db }
    const principal = await authenticateTokenId(deps, owner.deviceId)
    requireWrite(principal)
    if (principal.space.id !== owner.vaultId)
      throw new AbeleError('not_found', 'no upload in this space')
    await activeScope(deps, principal)
  }
}
