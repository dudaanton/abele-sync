import { mkdir, opendir, readdir, readFile, rm, stat, writeFile } from 'node:fs/promises'
import { join } from 'node:path'
import { AbeleError, type UploadBeginResponse } from '@abele/sync-protocol'
import { sql, type Kysely, type Transaction } from 'kysely'
import type { Config } from '../config.js'
import type { Dialect } from '../db/connect.js'
import { readJson, writeJson } from '../db/json.js'
import type { Database } from '../db/schema.js'
import { newId } from '../ids.js'
import { keepBlob, withVaultLock } from '../oplog/lock.js'
import { getVaultSettings } from '../access/spaceSettings.js'
import { hasRoom, waitOn, type UploadOwner } from './pending.js'
import { SEAL_OVERHEAD, type BlobStore } from './store.js'

/** A claim on an upload, known by the moment it was made: nobody touches one that is not theirs. */
export interface Claim {
  id: string
  at: string
}

/**
 * Claims this process is through with but could not let go: when each was made, by upload. `begin`
 * tries them again. Any other claim may be another process at work, and is never taken back.
 * Shared by every manager of the process, as the vault locks are: one is made per request.
 */
const unreleased = new Map<string, string>()

/** How long an upload somebody keeps locked is waited for on Postgres, and any lock of recovery. */
const LOCK_TIMEOUT = '5s'
/** What Postgres says when that time is up. */
const LOCK_NOT_AVAILABLE = '55P03'

/**
 * Resumable uploads. A client that loses its connection halfway through a large
 * attachment comes back, sends the parts it still owes, and completes; nothing
 * it already sent is sent twice.
 *
 * Each part is a file under `<tmpDir>/<uploadId>/<index>`, and those files are
 * what an upload knows about itself: parts arrive in parallel, so completing
 * asks the directory which indexes are there at the size they should be rather
 * than trusting a column two concurrent writers could have raced over.
 * `parts_received` is kept as a hint for a client asking what it still owes.
 *
 * A part is sealed before it touches the volume, as a blob is (`BlobStore.sealPart`), under a
 * key bound to its upload and index: the volume without the master key reads nothing of an
 * upload in progress, and a part moved to another place does not open there. Completing opens
 * the parts in order, one at a time, and hands them to the store as a stream (`putChunks`),
 * which hashes them, checks the sha the client named, and encrypts them into place. Nothing
 * joined is ever written out in plaintext.
 *
 * An upload opened for a device (`owner`) belongs to it: only it may send parts or complete it,
 * it counts against the vault's quota at its declared size from the moment it opens (its parts
 * are on the volume long before a blob is), and it goes when the device is revoked. A device
 * opening the same bytes again replaces its earlier upload of them. Once completion begins, no
 * part may change: what is joined is what was there when it began.
 */
export class UploadManager {
  constructor(
    private readonly db: Kysely<Database>,
    private readonly store: BlobStore,
    private readonly tmpDir: string,
    private readonly partBytes: number,
    private readonly maxFileBytes: number,
    private readonly now: () => Date = () => new Date(),
    private readonly dialect: Dialect = 'sqlite',
    private readonly authorizeOwner?: (db: Kysely<Database>, owner: UploadOwner) => Promise<void>
  ) {}

  /**
   * Open an upload of a known size, and say how it is to be cut into parts. With an owner the
   * upload is counted against its vault, under the vault's lock, and replaces any upload of the
   * same bytes that device has open. One of them being completed is waited for, not doubled.
   */
  async begin(
    sha: string,
    size: number,
    owner?: UploadOwner,
    maxPartBytes?: number
  ): Promise<UploadBeginResponse> {
    if (
      maxPartBytes !== undefined &&
      (!Number.isInteger(maxPartBytes) || maxPartBytes < 1 || maxPartBytes > 1024 * 1024)
    )
      throw new AbeleError('invalid_request', 'invalid client part size')
    const partBytes = Math.min(this.partBytes, maxPartBytes ?? this.partBytes)
    if (!Number.isInteger(size) || size <= 0) {
      throw new AbeleError('invalid_request', 'an upload needs a positive whole size')
    }
    if (size > this.maxFileBytes) {
      throw new AbeleError('too_large', 'that file is larger than this server accepts', {
        size,
        max_bytes: this.maxFileBytes,
      })
    }

    const id = newId()
    const row = {
      id,
      sha,
      size,
      part_size: partBytes,
      parts_received: writeJson([]),
      created_at: this.now().toISOString(),
      last_active_at: this.now().toISOString(),
      vault_id: owner?.vaultId ?? null,
      device_id: owner?.deviceId ?? null,
      completing_at: null,
    }
    // The row first: a directory the sweep cannot see is a directory nobody ever removes.
    if (owner === undefined) {
      await this.db.insertInto('uploads').values(row).execute()
    } else {
      await this.retryReleases(owner, sha)
      const result = await withVaultLock(this.db, this.dialect, owner.vaultId, async (trx) => {
        // The vault is had by now. An upload somebody keeps locked is not waited for with it.
        await this.boundLocks(trx)
        await this.authorizeOwner?.(trx, owner)
        const settings = await getVaultSettings({ db: trx }, owner.vaultId)
        if (size > settings.max_file_bytes)
          throw new AbeleError('too_large', 'file exceeds the space limit')
        const own = await trx
          .selectFrom('uploads')
          .select(['id', 'size', 'part_size', 'created_at', 'last_active_at', 'completing_at'])
          .where('vault_id', '=', owner.vaultId)
          .where('device_id', '=', owner.deviceId)
          .where('sha', '=', sha)
          .execute()
        for (const upload of own) {
          if (upload.completing_at !== null) throw stillFinishing()
        }
        // Re-open the same upload after a client restart rather than discarding the bytes it
        // already sent. An upload of another size is replaced under the same vault lock.
        const same = own.find((upload) => Number(upload.size) === size)
        if (same !== undefined && same.part_size !== partBytes)
          throw new AbeleError('conflict', 'cannot resume an upload with a different part layout')
        if (same !== undefined) {
          // Written even when there is nothing to renew: a completion does not ask for the vault to
          // claim an upload, so only the row can say that it is still unclaimed, and stay so.
          const kept = await trx
            .updateTable('uploads')
            .set({
              last_active_at: this.needsRenewal(same)
                ? this.now().toISOString()
                : same.last_active_at,
            })
            .where('id', '=', same.id)
            .where('completing_at', 'is', null)
            .executeTakeFirst()
          if (Number(kept.numUpdatedRows) === 0) throw stillFinishing()
          return { same, replaced: [] as string[] }
        }
        const ids = own.map((upload) => upload.id)
        if (ids.length > 0) {
          const dropped = await trx
            .deleteFrom('uploads')
            .where('id', 'in', ids)
            .where('completing_at', 'is', null)
            .executeTakeFirst()
          // One was claimed since it was read. Thrown, this gives back any other it did remove.
          if (Number(dropped.numDeletedRows) < ids.length) throw stillFinishing()
        }
        await hasRoom(trx, owner.vaultId, sha, size, this.authorizeOwner === undefined)
        await trx.insertInto('uploads').values(row).execute()
        return { same: null, replaced: ids }
      }).catch((error: unknown) => {
        throw (error as { code?: unknown } | null)?.code === LOCK_NOT_AVAILABLE
          ? stillFinishing()
          : error
      })
      if (result.same !== null) {
        const existing = result.same
        const parts = partCount(size, existing.part_size)
        return {
          upload_id: existing.id,
          part_size: existing.part_size,
          parts,
          received: await this.receivedParts(this.dirFor(existing.id), size, existing.part_size),
        }
      }
      for (const earlier of result.replaced) {
        await rm(this.dirFor(earlier), { recursive: true, force: true })
      }
    }
    await mkdir(this.dirFor(id), { recursive: true })
    return {
      upload_id: id,
      part_size: partBytes,
      parts: partCount(size, partBytes),
      received: [],
    }
  }

  /**
   * Try again to let go of the claims this process could not release on a device's uploads of
   * `sha`. On its own, before the vault is asked for: whoever keeps such an upload locked is
   * waited for by its own device, and by nobody else in the vault.
   */
  private async retryReleases(owner: UploadOwner, sha: string): Promise<void> {
    if (unreleased.size === 0) return
    const own = await this.db
      .selectFrom('uploads')
      .select('id')
      .where('vault_id', '=', owner.vaultId)
      .where('device_id', '=', owner.deviceId)
      .where('sha', '=', sha)
      .execute()
    for (const { id } of own) {
      const at = unreleased.get(id)
      if (at === undefined) continue
      try {
        await this.release({ id, at })
      } catch (error) {
        // Still claimed, so `begin` answers to ask again; the next one tries once more.
        console.error(`upload ${id} could still not be released:`, error)
      }
    }
  }

  /**
   * Let go of this very claim, and of no other the upload may have by now. Remembered as not
   * released until the database has said that it is.
   */
  private async release(claim: Claim): Promise<void> {
    await this.db.transaction().execute(async (trx) => {
      await this.boundLocks(trx)
      await trx
        .updateTable('uploads')
        .set({ completing_at: null })
        .where('id', '=', claim.id)
        .where('completing_at', '=', claim.at)
        .execute()
    })
    if (unreleased.get(claim.id) === claim.at) unreleased.delete(claim.id)
  }

  /**
   * Take one part. Every part but the last is exactly the part size, and the
   * last is exactly the remainder: a part of any other length is a client that
   * has lost count, and taking it would only fail the hash later.
   */
  async putPart(
    uploadId: string,
    index: number,
    bytes: Uint8Array,
    owner?: UploadOwner
  ): Promise<void> {
    const upload = await this.row(uploadId, owner)
    if (upload.completing_at !== null) {
      throw new AbeleError('conflict', 'this upload is being completed; its parts cannot change')
    }
    const parts = partCount(upload.size, upload.part_size)
    if (!Number.isInteger(index) || index < 0 || index >= parts) {
      throw new AbeleError('invalid_request', `this upload has no part ${index}`, { parts })
    }

    const expected = expectedPartBytes(index, upload.size, upload.part_size)
    if (bytes.length !== expected) {
      throw new AbeleError('invalid_request', `part ${index} is not the size this upload expects`, {
        expected_bytes: expected,
        actual_bytes: bytes.length,
      })
    }

    await mkdir(this.dirFor(uploadId), { recursive: true })
    await writeFile(
      join(this.dirFor(uploadId), String(index)),
      this.store.sealPart(bytes, partLabel(uploadId, index))
    )

    // A hint, not the record: two parts in flight at once can each write what the
    // other has not seen. The file on disk is what `complete` counts.
    const received = new Set(readJson<number[]>(upload.parts_received))
    received.add(index)
    await this.db
      .updateTable('uploads')
      .set({ parts_received: writeJson([...received].sort((a, b) => a - b)) })
      .where('id', '=', uploadId)
      .execute()
  }

  /**
   * Join the parts and store the result. The upload is gone afterwards, row and directory both,
   * and the bytes wait for a commit as a simple upload's do (`blob_uploads`), counted in place
   * of the upload that brought them.
   *
   * Completion is claimed first, so no part changes while the parts are joined; a completion
   * that fails lets the claim go, and the client may send parts again.
   *
   * The claim is also what keeps gc off the stored bytes, until the entitlement takes its place.
   * A collector that looked before the claim may still be removing them; it is waited for once,
   * here (`keepBlob`), and no lock is held while the parts are joined.
   */
  async complete(uploadId: string, owner?: UploadOwner): Promise<{ sha: string; size: number }> {
    const upload = await this.row(uploadId, owner)
    const claim: Claim = { id: uploadId, at: this.now().toISOString() }
    // An answer lost on the way may be of a claim that was made: that one is let go too.
    const claimed = await this.orRelease(claim, () =>
      this.db
        .updateTable('uploads')
        .set({ completing_at: claim.at })
        .where('id', '=', uploadId)
        .where('completing_at', 'is', null)
        .executeTakeFirst()
    )
    if (Number(claimed.numUpdatedRows ?? 0n) === 0) {
      throw new AbeleError('conflict', 'this upload is already being completed')
    }
    return this.orRelease(claim, async () => {
      await this.db.transaction().execute((trx) => keepBlob(trx, upload.sha))
      const stored = await this.join(uploadId, upload.sha, Number(upload.size), upload.part_size)
      const vaultId = upload.vault_id ?? owner?.vaultId
      const deviceId = upload.device_id ?? owner?.deviceId
      if (vaultId === undefined || deviceId === undefined) {
        await this.db.transaction().execute((trx) => this.close(trx, claim))
      } else {
        await withVaultLock(this.db, this.dialect, vaultId, async (trx) => {
          await this.authorizeOwner?.(trx, { vaultId, deviceId, sha: stored.sha })
          await waitOn(trx, {
            vaultId,
            deviceId,
            sha: stored.sha,
            size: stored.size,
            at: this.now(),
          })
          // Dropped or let go meanwhile, the claim kept gc off nothing: the bytes may be gone.
          await this.close(trx, claim)
        })
      }
      await rm(this.dirFor(uploadId), { recursive: true, force: true })
      return stored
    })
  }

  /** Run what a claimed completion still has to do; whatever fails of it lets the claim go. */
  private async orRelease<T>(claim: Claim, run: () => Promise<T>): Promise<T> {
    try {
      return await run()
    } catch (error) {
      try {
        await this.release(claim)
      } catch (failure) {
        // The first failure is what went wrong; the claim waits for `begin`, or the next start.
        unreleased.set(claim.id, claim.at)
        console.error(`upload ${claim.id} could not be released:`, failure)
      }
      throw error
    }
  }

  /** Wait only so long for any lock this transaction asks for. SQLite's busy timeout does it there. */
  private async boundLocks(trx: Transaction<Database>): Promise<void> {
    if (this.dialect === 'pg')
      await sql`set local lock_timeout = ${sql.lit(LOCK_TIMEOUT)}`.execute(trx)
  }

  /**
   * The uploads a process died completing. Ask before listening: from then on a claim may be a
   * completion of this process, which is nobody else's to finish. Until `recoverCompletions` is
   * through with one, its device is told to ask again.
   */
  async interruptedCompletions(): Promise<Claim[]> {
    const claimed = await this.db
      .selectFrom('uploads')
      .select(['id', 'completing_at'])
      .where('completing_at', 'is not', null)
      .execute()
    return claimed.map(({ id, completing_at }) => ({ id, at: completing_at! }))
  }

  /**
   * Finish what an interrupted completion began, or release its claim so the original device can
   * send missing parts again. One upload at a time, beside a server that already answers; once
   * `stopping` says so, the rest is left claimed for the next start.
   *
   * An upload that cannot be finished for a reason of the server's own, a full disk say, is
   * logged and released as well: its parts stay, its device can ask again, and the other uploads
   * do not wait on it. Nor do they, or a shutdown, wait on a lock somebody else keeps: every
   * lock recovery asks for is given up on after a while.
   */
  async recoverCompletions(
    interrupted?: readonly Claim[],
    stopping: () => boolean = () => false
  ): Promise<void> {
    const claims = interrupted ?? (await this.interruptedCompletions())
    for (const claim of claims) {
      try {
        if (!stopping()) await this.orRelease(claim, () => this.recoverCompletion(claim))
      } catch (error) {
        // Parts missing or wrong are the device's to send again, and nothing for the log.
        if (
          !(error instanceof AbeleError) ||
          (error.code !== 'invalid_request' && error.code !== 'hash_mismatch')
        )
          console.error(`upload ${claim.id} could not be recovered:`, error)
      }
    }
  }

  private async recoverCompletion(claim: Claim): Promise<void> {
    // Active from here on: the server may have been down for longer than gc lets an upload lie.
    const upload = await this.db.transaction().execute(async (trx) => {
      await this.boundLocks(trx)
      return trx
        .updateTable('uploads')
        .set({ last_active_at: this.now().toISOString() })
        .where('id', '=', claim.id)
        .where('completing_at', '=', claim.at)
        .returning(['id', 'sha', 'size', 'part_size', 'vault_id', 'device_id'])
        .executeTakeFirst()
    })
    // Its token was revoked, or gc gave it up, while it waited its turn.
    if (upload === undefined) return
    // As in `complete`: a gc that looked before the claim is done before the bytes are looked for.
    await this.db.transaction().execute(async (trx) => {
      await this.boundLocks(trx)
      await keepBlob(trx, upload.sha)
    })
    // The claim precedes hashing the parts. A shared blob from another vault
    // cannot stand in for proof that this upload supplied its own bytes.
    await this.join(upload.id, upload.sha, Number(upload.size), upload.part_size, 1)
    if (upload.vault_id !== null && upload.device_id !== null) {
      const { vault_id: vaultId, device_id: deviceId } = upload
      await withVaultLock(
        this.db,
        this.dialect,
        vaultId,
        async (trx) => {
          // Revoked meanwhile, its token is owed nothing; still good, it can complete this itself.
          // Asked of the token's first item, not the one it was sent for: no column says which.
          // With several items the wrong one may answer, and at worst the device completes it.
          await this.authorizeOwner?.(trx, { vaultId, deviceId, sha: upload.sha })
          await this.close(trx, claim)
          await waitOn(trx, {
            vaultId,
            deviceId,
            sha: upload.sha,
            size: Number(upload.size),
            at: this.now(),
          })
        },
        (trx) => this.boundLocks(trx)
      )
    } else {
      await this.db.transaction().execute(async (trx) => {
        await this.boundLocks(trx)
        await this.close(trx, claim)
      })
    }
    await rm(this.dirFor(upload.id), { recursive: true, force: true })
  }

  /**
   * Take a joined upload's row away, while it is still claimed by who joined it. One dropped or
   * claimed by another meanwhile is owed nothing, and the device opens it again.
   */
  private async close(trx: Transaction<Database>, claim: Claim): Promise<void> {
    const gone = await trx
      .deleteFrom('uploads')
      .where('id', '=', claim.id)
      .where('completing_at', '=', claim.at)
      .executeTakeFirst()
    if (Number(gone.numDeletedRows) === 0)
      throw new AbeleError('not_found', `no upload ${claim.id}`)
  }

  /** The parts opened in order and handed to the store, which hashes them as it seals them. */
  private async join(
    uploadId: string,
    sha: string,
    size: number,
    partSize: number,
    nameMissing = MISSING_NAMED
  ): Promise<{ sha: string; size: number }> {
    const parts = partCount(size, partSize)
    const dir = this.dirFor(uploadId)
    const missing = await this.missingParts(dir, size, partSize, nameMissing)
    if (missing.length > 0) {
      throw new AbeleError('invalid_request', 'the upload is still missing parts', { missing })
    }

    const opened = async function* (store: BlobStore): AsyncIterable<Uint8Array> {
      for (let index = 0; index < parts; index++) {
        const bytes = store.openPart(
          await readFile(join(dir, String(index))),
          partLabel(uploadId, index)
        )
        if (bytes === null) {
          // Changed on the volume since it was sealed, or sealed for another place: it is
          // gone, and the client is told to send it again.
          await rm(join(dir, String(index)), { force: true })
          throw new AbeleError('invalid_request', 'the upload is still missing parts', {
            missing: [index],
          })
        }
        yield bytes
      }
    }
    // The store hashes what it is given as it seals it: a wrong sha throws before anything is filed.
    const stored = await this.store.putChunks(sha, () => opened(this.store))
    return { sha: stored.sha, size: stored.size }
  }

  /** Every upload a device has open, with its parts: for a device that has been revoked. */
  async dropOwnedBy(deviceId: string): Promise<number> {
    const owned = await this.db
      .selectFrom('uploads')
      .select('id')
      .where('device_id', '=', deviceId)
      .execute()
    if (owned.length === 0) return 0
    const ids = owned.map((upload) => upload.id)
    await this.db.deleteFrom('uploads').where('id', 'in', ids).execute()
    for (const id of ids) await rm(this.dirFor(id), { recursive: true, force: true })
    return ids.length
  }

  /** What an upload is of: the sha it was opened under and its size. */
  async describe(uploadId: string): Promise<{ sha: string; size: number }> {
    const { sha, size } = await this.row(uploadId)
    return { sha, size: Number(size) }
  }

  /** Drop inactive uploads, with their parts. Active uploads remain quota-accounted. */
  async sweep(olderThan: Date): Promise<number> {
    const stale = await this.db
      .deleteFrom('uploads')
      .where((sql) =>
        sql(sql.fn.coalesce('last_active_at', 'created_at'), '<', olderThan.toISOString())
      )
      .returning('id')
      .execute()
    await this.sweepStrays()
    if (stale.length === 0) return 0

    for (const { id } of stale) await rm(this.dirFor(id), { recursive: true, force: true })
    return stale.length
  }

  /**
   * Part folders no upload names: a part that landed as its upload was being swept, or a
   * folder whose removal failed. Nothing can finish them, so they go.
   */
  private async sweepStrays(): Promise<void> {
    const names = await readdir(this.tmpDir).catch((error: NodeJS.ErrnoException) => {
      // Made by the first upload in parts; until then there is nothing to sweep.
      if (error.code === 'ENOENT') return []
      throw error
    })
    if (names.length === 0) return
    const known = new Set(
      (await this.db.selectFrom('uploads').select('id').execute()).map((row) => row.id)
    )
    for (const name of names) {
      if (!known.has(name)) await rm(join(this.tmpDir, name), { recursive: true, force: true })
    }
  }

  private dirFor(uploadId: string): string {
    return join(this.tmpDir, uploadId)
  }

  /**
   * The first part indexes, `atMost` of them, that are not on disk at the size they should be.
   * This, and not the row, is what an upload has: parts are written in parallel, and a part
   * half-written or removed under us must count as missing rather than fail the join with a disk
   * error the client cannot read.
   *
   * One look at a time: an upload may declare a part for every byte, and what it declared must
   * not decide how much memory the look takes.
   */
  private async missingParts(
    dir: string,
    size: number,
    partSize: number,
    atMost: number
  ): Promise<number[]> {
    const missing: number[] = []
    const parts = partCount(size, partSize)
    for (let index = 0; index < parts && missing.length < atMost; index++) {
      if (!(await this.hasPart(dir, index, size, partSize))) missing.push(index)
    }
    return missing
  }

  /** The part indexes that are there: the folder is read, not the parts the upload declared. */
  private async receivedParts(dir: string, size: number, partSize: number): Promise<number[]> {
    const received: number[] = []
    const entries = await opendir(dir).catch((error: NodeJS.ErrnoException) => {
      if (error.code === 'ENOENT') return []
      throw error
    })
    for await (const { name } of entries) {
      const index = Number(name)
      if (!/^\d+$/.test(name) || index >= partCount(size, partSize)) continue
      if (await this.hasPart(dir, index, size, partSize)) received.push(index)
    }
    return received.sort((a, b) => a - b)
  }

  private async hasPart(
    dir: string,
    index: number,
    size: number,
    partSize: number
  ): Promise<boolean> {
    const info = await stat(join(dir, String(index))).catch((error: NodeJS.ErrnoException) => {
      // A part that is not there is missing; a disk that will not answer is not the same thing.
      if (error.code === 'ENOENT') return null
      throw error
    })
    return (
      info !== null &&
      info.isFile() &&
      info.size === expectedPartBytes(index, size, partSize) + SEAL_OVERHEAD
    )
  }

  /** The upload, if there is one this owner may touch: another device's is not found either. */
  private async row(uploadId: string, owner?: UploadOwner) {
    if (owner) await this.authorizeOwner?.(this.db, owner)
    const upload = await this.db
      .selectFrom('uploads')
      .selectAll()
      .where('id', '=', uploadId)
      .executeTakeFirst()
    if (
      !upload ||
      (owner !== undefined &&
        (upload.device_id !== owner.deviceId ||
          upload.vault_id !== owner.vaultId ||
          (owner.sha !== undefined && upload.sha !== owner.sha)))
    ) {
      throw new AbeleError('not_found', `no upload ${uploadId}`)
    }
    if (this.needsRenewal(upload))
      await this.db
        .updateTable('uploads')
        .set({ last_active_at: this.now().toISOString() })
        .where('id', '=', uploadId)
        .execute()
    return upload
  }

  // Retention is 24 hours. Reuse the row already read instead of issuing an UPDATE
  // (even a conditional one) on every describe, part or completion request.
  private needsRenewal(upload: { created_at: string; last_active_at: string | null }): boolean {
    return (
      this.now().getTime() - Date.parse(upload.last_active_at ?? upload.created_at) >= 12 * 3600000
    )
  }
}

/**
 * The bytes are here and about to be the device's, or its parts to be asked for again. Of the codes
 * every released client knows, this is the one it asks again after.
 */
const stillFinishing = (): AbeleError =>
  new AbeleError(
    'quota_waiting',
    'the server is still finishing an upload of this file; ask again shortly'
  )

/** Build an upload manager outside the app: retention sweeps expired uploads without an HTTP request. */
export function createUploadManager(deps: {
  config: Config
  db: Kysely<Database>
  store: BlobStore
  now?: () => Date
  dialect?: Dialect
  authorizeOwner?: (db: Kysely<Database>, owner: UploadOwner) => Promise<void>
}): UploadManager {
  return new UploadManager(
    deps.db,
    deps.store,
    join(deps.config.blobDir, 'uploads'),
    deps.config.partBytes,
    deps.config.maxFileBytes,
    deps.now,
    deps.dialect,
    deps.authorizeOwner
  )
}

/** How many missing parts a refused completion names. Beginning again tells the client the rest. */
const MISSING_NAMED = 1000

/** How many parts a file of that size is cut into. The last one is short unless it divides evenly. */
const partCount = (size: number, partBytes: number): number => Math.ceil(size / partBytes)

/** How long part `index` must be: the part size, or the remainder for the last one. */
const expectedPartBytes = (index: number, size: number, partBytes: number): number =>
  index === partCount(size, partBytes) - 1 ? size - index * partBytes : partBytes

/** What a part is sealed under: its upload and its place in it. */
const partLabel = (uploadId: string, index: number): string => `${uploadId}/${index}`
