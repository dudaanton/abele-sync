import type { Actor, CommitOp, MergeInfo, VaultSettings, VersionOp } from '@abele/sync-protocol'
import type { Selectable, Transaction } from 'kysely'
import type { BlobStore } from '../blobs/store.js'
import type { Database } from '../db/schema.js'
import type { DirectoriesTable } from '../db/schemaAccess.js'
import type { BaseKnowledge, HeadState } from './resolve.js'

/**
 * What every step of one commit shares (see `commit.ts`): the batch's context, the head an op
 * meets as it was loaded, the version row about to be written, and the faults that are the
 * server's own rather than the client's.
 */

/** The ops that carry bytes of their own. */
export type ContentOp = Extract<CommitOp, { sha: string }>

/** A live folder, with the case-folded path the table has no column for. */
export type LiveDirectory = Selectable<DirectoriesTable> & { path_ci: string }

/** What every step of one batch shares: the transaction, the vault and who is committing. */
export interface Ctx {
  trx: Transaction<Database>
  store: BlobStore
  vaultId: string
  actor: Actor
  settings: VaultSettings
  at: Date
  /**
   * The bytes the live files hold, once something has asked (`liveBytes`): counted once under
   * the vault's lock and moved along by every head written after it (`pointFile`). Undefined
   * until then.
   */
  live?: number
  /**
   * The vault's live folders, once something has asked (`liveDirectories`). Whoever writes a
   * folder row sets it back to undefined; nobody else writes one under the vault's lock.
   */
  directories?: readonly LiveDirectory[]
  configurationDirectories?: readonly string[]
  /** Token output boundary, applied before versions can become visible. */
  authorizeOutput?: (version: NewVersion, versionId: string) => Promise<void>
  /** Null means this candidate cannot be committed as an authorized conflict copy. */
  conflictDestination?: (wanted: string) => Promise<string | null>
  /** Resolve current scoped visibility, never another principal's historical response. */
  conflictVisible?: (fileId: string, versionId: string) => Promise<boolean>
  restoreDestination?: (wanted: string) => Promise<string>
  /** Consume only the committing token's entitlement, never another token's upload. */
  consumeUpload?: (sha: string, versionId: string) => Promise<void>
}

/** `HeadState` plus the head version's seq, which the results that write nothing report. */
export interface LoadedHead extends HeadState {
  seq: number
}

/** A version row about to be written, in the words of the pipeline rather than the table. */
export interface NewVersion {
  fileId: string
  op: VersionOp
  path: string
  prevPath: string | null
  sha: string | null
  size: number
  mtime: number
  no: number
  prevVersionId: string | null
  merge: MergeInfo | null
  /** Explicit restore/copy/base lineage, not inferred from the output actor or SHA. */
  securitySourceVersionIds?: readonly string[]
}

/**
 * The base a merge/pick records: the op's own, when the vault still has it.
 * Null is metadata, not permission to text-merge a modify from an empty base:
 * creates and keepLoser's head-preserving picks can record null; mergeOp guards modifies.
 */
export const mergeBase = (op: CommitOp, baseIsKnown: BaseKnowledge): string | null =>
  op.op === 'modify' && baseIsKnown === 'yes' ? op.base_version_id : null

/**
 * A row the server cannot make sense of. A plain error, not an `AbeleError`:
 * the handler logs the reason and answers the bare `internal` envelope, so the
 * client learns nothing about the rows and the batch is rolled back whole.
 */
export const corrupt = (reason: string): Error => new Error(reason)

/** A live head always has bytes; one without is a broken row, not a client mistake. */
export function requireSha(head: LoadedHead): string {
  if (head.sha === null) throw corrupt(`version ${head.versionId} has no blob`)
  return head.sha
}

/** A decision that names the head cannot have been made without one. */
export function mustExist(head: LoadedHead | null): LoadedHead {
  if (head === null) throw corrupt('a decision about a head that was not loaded')
  return head
}
