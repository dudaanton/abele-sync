import { VaultSettingsSchema, type VaultSettings } from '@abele/sync-protocol'
import type { Kysely, Transaction } from 'kysely'
import { purgeAfter, purgeVault } from '../access/vaultLifecycle.js'
import {
  collectCheckpointTemporaries,
  generationPath,
  pruneRestoreCheckpoint,
} from '../restoreGeneration.js'
import { sweepIdempotency } from './receipts.js'
import { collectTemporaries, collectUnreferenced, hasWaitingEntitlement } from '../blobs/pending.js'
import { releaseRef, TOMBSTONE } from '../blobs/refs.js'
import type { BlobStore } from '../blobs/store.js'
import type { UploadManager } from '../blobs/uploads.js'
import type { Dialect } from '../db/connect.js'
import { readJson } from '../db/json.js'
import type { Database, RetentionClass } from '../db/schema.js'
import { lockBlobForRemoval, withVaultLock } from '../oplog/lock.js'

/**
 * The nightly sweep: history older than its vault's window goes, the blobs
 * nothing points at any more go with it, and abandoned uploads are cleared out.
 *
 * A version's window runs from when it was replaced, not from when it was
 * written: a file untouched for a year and overwritten by mistake today has its
 * old bytes for the whole window from today.
 *
 * A vault is swept under its own lock, so a commit and a sweep never touch the
 * same file at once: a commit writes its version and only then stats the blob
 * it names, and a deletion landing between those two steps would leave a
 * version pointing at nothing.
 *
 * `versions.no` is never renumbered. A file that loses versions 1 and 2 still
 * has version 3 called 3, and a kept version's `prev_version_id` may name a
 * version that is gone — history reads as "this is where it came from, and that
 * far back is no longer kept" rather than as a lie about what happened.
 *
 * One vault's history is not another's: a vault that cannot be swept is logged
 * and stepped over, and the report counts what did come off.
 */
export interface RetentionReport {
  versions_removed: number
  blobs_removed: number
  /** Blobs no row stood for: uploads nobody committed within the day, and older strays. */
  unreferenced_removed: number
  uploads_swept: number
  idempotency_swept: number
  /** Temporary files a power cut or a full disk left behind. */
  temporaries_removed: number
  /** The steps that did not finish, by name; the log has why. Empty when all of them did. */
  failed: string[]
}

export interface RetentionCatalog {
  list(db: Kysely<Database>): Promise<Array<{ id: string }>>
  settings(db: Kysely<Database>, spaceId: string): Promise<VaultSettings>
}
const spaceCatalog: RetentionCatalog = {
  list: (db) => db.selectFrom('spaces').select('id').orderBy('created_at').execute(),
  async settings(db, spaceId) {
    const row = await db
      .selectFrom('spaces')
      .select('settings')
      .where('id', '=', spaceId)
      .executeTakeFirstOrThrow()
    return VaultSettingsSchema.parse(JSON.parse(row.settings))
  },
}

export interface RetentionDeps {
  /** Portable engine catalog. Production defaults to token spaces; retained regressions inject their fixture catalog. */
  catalog?: RetentionCatalog
  /** Test/host-owned actors to retain; undefined uses live access_tokens in the database. */
  liveReceiptActors?: readonly string[]
  db: Kysely<Database>
  dialect: Dialect
  store: BlobStore
  uploads: UploadManager
  /** How long a stored answer is worth replaying; past it, the row is only weight. */
  idempotencyTtlMs: number
  now: () => Date
}

const HOUR_MS = 60 * 60 * 1000
const DAY_MS = 24 * HOUR_MS
/** How long a blob nothing references waits before its bytes go. */
const BLOB_GRACE_MS = HOUR_MS
/** How long an upload nobody finished waits before its parts go. */
const UPLOAD_GRACE_MS = 24 * HOUR_MS
/** How long nothing may have written to a temporary file before it goes. */
const TEMPORARY_GRACE_MS = DAY_MS
/** `delete ... in (?)` is a bind parameter per id; large sweeps go in batches. */
const DELETE_BATCH = 500

/**
 * Sweep every vault, then the blobs that fell out of them, then the stale
 * uploads, then the idempotency keys no retry can use any more. Temporary files
 * go before any of it: on a full disk they are room the rest may need.
 *
 * Each step stands on its own: one that fails is logged and named in the report,
 * and the rest still run, because what a later step frees may be the very thing
 * the failed one was short of. The restore checkpoint comes last for the same
 * reason: it is the one step that writes a file, on the disk the others make room on.
 */
export async function runRetention(deps: RetentionDeps): Promise<RetentionReport> {
  const now = deps.now()
  const uploadCutoff = new Date(now.getTime() - UPLOAD_GRACE_MS)
  const failed: string[] = []
  const step = async (
    name: string,
    run: (incomplete: (error: unknown) => void) => Promise<number>
  ): Promise<number> => {
    // A step may also go on past what it could not do: what it did still counts, and it is named.
    const incomplete = (error: unknown): void => {
      console.error(`retention could not finish with the ${name}:`, error)
      if (!failed.includes(name)) failed.push(name)
    }
    try {
      return await run(incomplete)
    } catch (error) {
      incomplete(error)
      return 0
    }
  }

  const temporaryCutoff = new Date(now.getTime() - TEMPORARY_GRACE_MS)
  const temporaries_removed =
    (await step('temporary files', (incomplete) =>
      collectTemporaries(deps.store, temporaryCutoff, incomplete)
    )) +
    (await step('temporary checkpoints', () =>
      collectCheckpointTemporaries(generationPath(deps.store.dir), temporaryCutoff)
    ))
  const versions_removed = await step('history', () => sweepHistory(deps, now))
  const blobs_removed = await step('blobs', () =>
    collectBlobs(deps, new Date(now.getTime() - BLOB_GRACE_MS))
  )
  const unreferenced_removed = await step('unreferenced blobs', (incomplete) =>
    collectUnreferenced(deps, uploadCutoff, incomplete)
  )
  const uploads_swept = await step('uploads', () => deps.uploads.sweep(uploadCutoff))
  const idempotency_swept = await step('idempotency keys', () =>
    sweepIdempotency(
      deps.db,
      new Date(now.getTime() - deps.idempotencyTtlMs),
      deps.liveReceiptActors
    )
  )
  await step('restore checkpoint', async () => {
    await pruneRestoreCheckpoint(deps.db, generationPath(deps.store.dir))
    return 0
  })
  return {
    versions_removed,
    blobs_removed,
    unreferenced_removed,
    uploads_swept,
    idempotency_swept,
    temporaries_removed,
    failed,
  }
}

/** Every vault's history, each under its own lock; one that cannot be swept is stepped over. */
async function sweepHistory(deps: RetentionDeps, now: Date): Promise<number> {
  const catalog = deps.catalog ?? spaceCatalog
  let removed = 0
  for (const { id } of await catalog.list(deps.db)) {
    try {
      removed += await withVaultLock(deps.db, deps.dialect, id, (trx) =>
        sweepVault(trx, id, now, catalog)
      )
    } catch (error) {
      console.error(`retention could not sweep vault ${id}:`, error)
    }
  }
  return removed
}

/** One vault's history, inside its lock: what may go, goes, and its references are let go. */
async function sweepVault(
  trx: Transaction<Database>,
  vaultId: string,
  now: Date,
  catalog: RetentionCatalog
): Promise<number> {
  if (catalog === spaceCatalog) {
    const space = await trx
      .selectFrom('spaces')
      .select(['settings', 'deleted_at'])
      .where('id', '=', vaultId)
      .executeTakeFirstOrThrow()
    if (space.deleted_at !== null) {
      if (now.getTime() >= purgeAfter(space.settings, space.deleted_at))
        return purgeVault(trx, vaultId)
      return 0
    }
  }
  const settings = await catalog.settings(trx, vaultId)
  // No legacy admission/snapshot pins. Unified authorized retention references land with history in stage 4.
  const pins = new Set<string>()
  const files = await trx
    .selectFrom('files')
    .select(['id', 'head_version_id', 'deleted_at'])
    .where('vault_id', '=', vaultId)
    .execute()
  if (files.length === 0) return 0

  const versions = await trx
    .selectFrom('versions')
    .select([
      'id',
      'file_id',
      'no',
      'op',
      'blob_sha',
      'created_at',
      'prev_version_id',
      'merge',
      'retention_class',
    ])
    .where('vault_id', '=', vaultId)
    .execute()

  const keep = kept(files, versions, settings, now, pins)

  const expired = versions.filter((version) => !keep.has(version.id))
  for (const version of expired) {
    if (version.blob_sha !== null) await releaseRef(trx, version.blob_sha)
  }
  for (let from = 0; from < expired.length; from += DELETE_BATCH) {
    const batch = expired.slice(from, from + DELETE_BATCH).map((version) => version.id)
    await trx.deleteFrom('versions').where('id', 'in', batch).execute()
  }
  return expired.length
}

interface VersionRow {
  id: string
  file_id: string
  no: number
  op: string
  blob_sha: string | null
  created_at: string
  prev_version_id: string | null
  merge: string | null
  retention_class: RetentionClass | null
}

/**
 * When the versions `after` it took `version` away from the user. That is when the next one was
 * written, but a delete takes nothing away: the trash goes on offering the bytes under it, so
 * they are replaced only by whatever replaces the delete. The latest of the dates passed, so a
 * clock set back between them does not shorten the window.
 */
function replacedBy(
  version: VersionRow,
  after: readonly [VersionRow, VersionRow | undefined]
): string {
  const [next, second] = after
  const dates = [version.created_at, next.created_at]
  if (next.op === 'delete' && second !== undefined) dates.push(second.created_at)
  return dates.reduce((latest, date) => (date > latest ? date : latest))
}

/** The versions of each file, in the order they were written. */
function historiesOf(versions: VersionRow[]): VersionRow[][] {
  const byFile = new Map<string, VersionRow[]>()
  for (const version of versions) {
    const own = byFile.get(version.file_id)
    if (own === undefined) byFile.set(version.file_id, [version])
    else own.push(version)
  }
  for (const own of byFile.values()) own.sort((a, b) => a.no - b.no)
  return [...byFile.values()]
}

/**
 * When each version stopped being its file's head. A version with none after it has not been
 * replaced and is not in the map. While a version is inside its window the sweep keeps what
 * dates its replacement (`datesToKeep`), so the date stands still. Where the versions after it
 * are gone all the same (it was kept for another's sake, or an older server swept them), the
 * next one left dates it: later than the truth, and from then on that one is kept.
 */
function replacedAt(histories: VersionRow[][]): Map<string, string> {
  const replaced = new Map<string, string>()
  for (const own of histories) {
    for (let at = 0; at + 1 < own.length; at += 1) {
      const version = own[at]!
      replaced.set(version.id, replacedBy(version, [own[at + 1]!, own[at + 2]]))
    }
  }
  return replaced
}

/**
 * The versions about to go that still say when one inside its window was replaced. With them
 * swept, the window would run from the next ones left. Those are usually dated later, and each
 * sweep could move the end on again, so a note renamed to an attachment that keeps changing
 * would never go; when the clock was set back they are dated earlier, and it would go too soon.
 * So the versions that date it stay for as long as the window does.
 */
function datesToKeep(
  histories: VersionRow[][],
  keep: ReadonlySet<string>,
  inWindow: ReadonlySet<string>
): string[] {
  const needed: string[] = []
  for (const own of histories) {
    /** The first two versions after `at` that stay. */
    let left: VersionRow | undefined
    let second: VersionRow | undefined
    for (let at = own.length - 1; at >= 0; at -= 1) {
      const version = own[at]!
      const next = own[at + 1]
      if (!keep.has(version.id)) continue
      if (
        next !== undefined &&
        left !== undefined &&
        inWindow.has(version.id) &&
        replacedBy(version, [left, second]) !== replacedBy(version, [next, own[at + 2]])
      ) {
        for (const dating of [next, next.op === 'delete' ? own[at + 2] : undefined]) {
          if (dating !== undefined && !keep.has(dating.id)) needed.push(dating.id)
        }
      }
      second = left
      left = version
    }
  }
  return needed
}

/**
 * Which versions this sweep leaves behind: everything inside its window, every
 * file's head, the last version a deleted file had bytes in, and — following
 * that set until it stops growing — whatever a kept version needs to be read
 * or to have its window counted right.
 */
function kept(
  files: { id: string; head_version_id: string | null; deleted_at: string | null }[],
  versions: VersionRow[],
  settings: VaultSettings,
  now: Date,
  pins: ReadonlySet<string>
): Set<string> {
  const byId = new Map(versions.map((version) => [version.id, version]))
  const keep = new Set<string>()
  const add = (id: string | null | undefined): void => {
    if (id !== null && id !== undefined && byId.has(id)) keep.add(id)
  }

  const cutoffs = new Map<RetentionClass, string>()
  const cutoffFor = (category: RetentionClass): string => {
    let cutoff = cutoffs.get(category)
    if (cutoff === undefined) {
      const days = settings.retention[`${category}_days`]
      cutoff = new Date(now.getTime() - days * DAY_MS).toISOString()
      cutoffs.set(category, cutoff)
    }
    return cutoff
  }

  const histories = historiesOf(versions)
  const replaced = replacedAt(histories)
  const inWindow = new Set<string>()
  const fileIds = new Set(files.map((file) => file.id))
  for (const version of versions) {
    // Path changes, restores and scripts_folder changes cannot shorten older versions' windows.
    // Only the current numeric setting for the version's immutable class controls its age.
    const category = version.retention_class
    if (
      category !== null &&
      (replaced.get(version.id) ?? version.created_at) >= cutoffFor(category)
    ) {
      inWindow.add(version.id)
    }
    if (
      pins.has(version.id) ||
      !fileIds.has(version.file_id) ||
      category === null ||
      inWindow.has(version.id)
    ) {
      keep.add(version.id)
    }
  }
  const lastContent = lastWithContent(versions)
  for (const file of files) {
    add(file.head_version_id)
    if (file.deleted_at !== null) add(lastContent.get(file.id))
  }

  // The closure: a version kept for its own sake keeps what it is read through.
  const queue = [...keep]
  for (let at = 0; at < queue.length; at += 1) {
    const version = byId.get(queue[at]!)
    if (version === undefined) continue
    const needs = [mergeBase(version), version.op === 'restore' ? version.prev_version_id : null]
    for (const id of needs) {
      if (id === null || !byId.has(id) || keep.has(id)) continue
      keep.add(id)
      queue.push(id)
    }
    if (at < queue.length - 1) continue
    // Everything read so far: what this leaves of a history may need a date kept, and so on.
    for (const id of datesToKeep(histories, keep, inWindow)) {
      keep.add(id)
      queue.push(id)
    }
  }
  return keep
}

/**
 * File id → the newest version of it that had bytes: what the trash shows and a restore brings
 * back. One pass for the whole vault: the trash is kept for good, so a pass per deleted file
 * would multiply it by all of history, under the vault's lock.
 */
function lastWithContent(versions: VersionRow[]): Map<string, string> {
  const best = new Map<string, VersionRow>()
  for (const version of versions) {
    if (version.blob_sha === null) continue
    const fileId = version.file_id
    const known = best.get(fileId)
    if (known === undefined || version.no > known.no) best.set(fileId, version)
  }
  return new Map([...best].map(([fileId, version]) => [fileId, version.id]))
}

/** The version a merge was made against, from the provenance the merge wrote. */
function mergeBase(version: VersionRow): string | null {
  if (version.merge === null) return null
  const merge = readJson<{ base_version_id?: string | null }>(version.merge)
  return merge.base_version_id ?? null
}

/**
 * The blobs no version names any more. `last_referenced_at` moves whenever a
 * commit references a sha, so the hour's grace keeps a blob a commit has just
 * taken out of the scan altogether.
 *
 * Claim, deletion and row removal share one transaction. Other collectors and
 * commits cannot pass the claim until deletion finishes. A crash rolls back
 * the row, so absent bytes can be collected again. Tombstones left by older
 * builds are candidates too, regardless of age; the same row lock makes their
 * recovery exclusive. No timed lease can safely replace that exclusion.
 */
async function collectBlobs(deps: RetentionDeps, cutoff: Date): Promise<number> {
  const at = cutoff.toISOString()
  const candidates = await deps.db
    .selectFrom('blobs')
    .select('sha')
    .where((eb) =>
      eb.or([
        eb('refs', '=', TOMBSTONE),
        eb.and([eb('refs', '=', 0), eb('last_referenced_at', '<', at)]),
      ])
    )
    // A stable order, so that a sweep does the same thing twice over the same rows.
    .orderBy('sha')
    .execute()

  let removed = 0
  for (const { sha } of candidates) {
    try {
      const collected = await deps.db.transaction().execute(async (trx) => {
        // Hold the row through deletion. A second collector waits, then finds
        // no row; it can never delete a new upload after the first lets go.
        const claimed = await trx
          .updateTable('blobs')
          .set({ refs: TOMBSTONE })
          .where('sha', '=', sha)
          .where((eb) =>
            eb.or([
              eb('refs', '=', TOMBSTONE),
              eb.and([eb('refs', '=', 0), eb('last_referenced_at', '<', at)]),
            ])
          )
          .executeTakeFirst()
        if (Number(claimed.numUpdatedRows ?? 0n) === 0) return false
        await lockBlobForRemoval(trx, sha)
        if (await hasWaitingEntitlement(trx, sha, deps.now())) {
          await trx.updateTable('blobs').set({ refs: 0 }).where('sha', '=', sha).execute()
          return false
        }
        await deps.store.delete(sha)
        await trx.deleteFrom('blobs').where('sha', '=', sha).execute()
        return true
      })
      if (collected) removed++
    } catch (error) {
      // Rollback leaves the candidate recoverable, including when bytes went
      // but the DB commit did not. Deleting absent bytes is idempotent.
      console.error(`retention could not remove the bytes of blob ${sha}:`, error)
    }
  }
  return removed
}
