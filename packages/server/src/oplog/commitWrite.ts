import { AbeleError, caseKey, type CommitOpResult } from '@abele/sync-protocol'
import { sql } from 'kysely'
import { forgetUpload } from '../blobs/pending.js'
import { addRef } from '../blobs/refs.js'
import { writeJson } from '../db/json.js'
import { bumpUsage } from '../history/usage.js'
import { retentionClass } from '../history/retentionClass.js'
import { newId } from '../ids.js'
import { conflictCopyName, frontmatterIsValid, mergeText } from '../merge/index.js'
import { MAX_TEXT_MERGE_BYTES } from './resolve.js'
import {
  corrupt,
  mergeBase,
  requireSha,
  type ContentOp,
  type Ctx,
  type LoadedHead,
  type NewVersion,
} from './commitCtx.js'
import { liveBytes, pathTakenFor, storedBlob } from './commitHead.js'
import { fileKind } from './kinds.js'
import type { Decision } from './resolve.js'
import { conflictResult, recordDivergence, replayDivergence } from './conflictDedup.js'

/**
 * A decision carried out (see `commit.ts`): the versions it writes, the file row pointed at the
 * new head, and the result the device is answered with.
 */

/* ── Carrying decisions out ────────────────────────────────────────────── */

/** Write the version the decision describes and point the file at it. */
export async function applyOp(
  ctx: Ctx,
  head: LoadedHead | null,
  decision: Extract<Decision, { kind: 'apply' }>,
  inputSourceVersionId?: string
): Promise<CommitOpResult> {
  // Revival placement was checked before any writes in resolveOp.
  const path = decision.path
  const fileId = head?.fileId ?? newId()
  const { versionId, seq } = await writeVersion(ctx, head, {
    fileId,
    op: decision.op,
    path,
    prevPath: decision.op === 'move' && head !== null ? head.path : null,
    sha: decision.sha,
    size: decision.size,
    mtime: decision.mtime,
    no: (head?.no ?? 0) + 1,
    prevVersionId: head?.versionId ?? null,
    merge: null,
    // Direct application still depends on the incoming edit's actual base (or restore
    // source), which can differ from the current head used by prevVersionId.
    securitySourceVersionIds: inputSourceVersionId === undefined ? [] : [inputSourceVersionId],
  })
  await pointFile(
    ctx,
    head,
    fileId,
    versionId,
    path,
    decision.op === 'delete' ? null : decision.size
  )
  return {
    status: 'applied',
    file_id: fileId,
    version_id: versionId,
    seq,
    path,
    sha: decision.sha,
    size: decision.size,
    mtime: decision.mtime,
  }
}

/**
 * Three-way merge of a note: the base the device edited from (nothing only for a
 * create), the head it did not see, and what it sent. A modify without known base
 * content cannot be merged, even if a caller bypassed the decision table. Its bytes,
 * like a merge that breaks the frontmatter, go to a conflict copy instead.
 *
 * When the merge is not exactly what was sent, the sent text is first written as
 * a version of its own, as a losing binary is (`keepLoser`), and the merge after
 * it. The sender's text is then restorable as itself, and a device that cannot
 * take the merged head (over its size cap) has a version its disk really holds to
 * record its copy against: a create has no base of its own, and a copy recorded
 * against any other version reads, at its next edit, as deleting what that
 * version holds and the copy does not.
 */
export async function mergeOp(ctx: Ctx, op: ContentOp, head: LoadedHead): Promise<CommitOpResult> {
  if (op.sha === head.sha) return applied(head)
  if (op.op === 'modify' && (head.baseIsKnown !== 'yes' || head.baseSha === null))
    return keepBothSides(ctx, op, head)
  const baseSha = op.op === 'modify' ? head.baseSha : null
  for (const [sha, what] of [
    [baseSha, 'base'],
    [head.sha, 'head'],
    [op.sha, 'incoming'],
  ] as const) {
    if (sha === null) continue
    let size: number
    try {
      size = await ctx.store.size(sha)
    } catch (error) {
      if (what !== 'incoming' && error instanceof AbeleError && error.code === 'not_found')
        throw corrupt(`the ${what} blob ${sha} is not in the store`)
      throw error
    }
    if (size > MAX_TEXT_MERGE_BYTES) return keepBothSides(ctx, op, head)
  }
  const base = baseSha === null ? '' : (await storedBlob(ctx, baseSha, 'base')).toString('utf8')
  const current = (await storedBlob(ctx, requireSha(head), 'head')).toString('utf8')
  const incoming = await ctx.store.get(op.sha)
  const merged = mergeText(base, current, incoming.toString('utf8'))
  if (!merged.clean || merged.conflictCopy || !frontmatterIsValid(merged.text))
    return keepBothSides(ctx, op, head)

  const bytes = Buffer.from(merged.text, 'utf8')
  // The limits were checked against what was sent; a merge is bytes nobody sent.
  if (await overLimits(ctx, head, bytes.length)) return keepBothSides(ctx, op, head)
  const { sha, size } = await ctx.store.put(bytes)
  // Content time comes only from the edits, never receipt/publication time.
  // Use the actual head, not the auxiliary incoming version written below.
  const mtime = Math.max(head.mtime, op.mtime)
  const before = bytes.equals(incoming) ? head : await keepIncoming(ctx, op, head)
  const { versionId, seq } = await writeVersion(ctx, before, {
    fileId: head.fileId,
    op: 'merge',
    path: head.path,
    prevPath: null,
    sha,
    size,
    mtime,
    no: before.no + 1,
    prevVersionId: before.versionId,
    merge: {
      // A text merge has no base version only for a create, never for a stale modify.
      base_version_id: mergeBase(op, head.baseIsKnown),
      head_version_id: head.versionId,
      incoming_sha: op.sha,
      clean: merged.clean,
    },
    securitySourceVersionIds: op.op === 'modify' ? [op.base_version_id] : [],
  })
  await pointFile(ctx, head, head.fileId, versionId, head.path, size)

  const ids = { file_id: head.fileId, version_id: versionId, seq, path: head.path }
  // The merge landed exactly on what the device sent: it already has the result.
  if (bytes.equals(incoming)) return { status: 'applied', ...ids, sha, size, mtime }
  return { status: 'merged', ...ids, sha, size, mtime }
}

/**
 * Whether a merged head of `size` bytes in place of `head` would break the file limit or the
 * vault's quota. The incoming bytes passed both on their own (`checkLimits`), but a merge holds
 * both sides' edits and can be larger than either.
 */
async function overLimits(ctx: Ctx, head: LoadedHead, size: number): Promise<boolean> {
  const { max_file_bytes, quota_bytes } = ctx.settings
  if (size > max_file_bytes) return true
  if (quota_bytes === null) return false
  const replaced = head.deleted ? 0 : head.size
  return (await liveBytes(ctx)) + size - replaced > quota_bytes
}

/**
 * Both sides kept, where a modify has no base content, a merge is too large to write,
 * breaks the frontmatter, or the vault copies conflicts aside: neither side is lost and
 * nothing over a limit is written. The head stays where it is, and the incoming text
 * goes into a conflict copy beside it — a file
 * the user sees — provided the copy fits the quota. Otherwise refuse explicitly, before
 * consuming the upload or writing history: history alone is not successful Markdown delivery.
 */
export async function keepBothSides(
  ctx: Ctx,
  op: ContentOp,
  head: LoadedHead
): Promise<CommitOpResult> {
  const replay = await replayDivergence(ctx, op, head)
  if (replay) return replay
  const { quota_bytes } = ctx.settings
  const copyFits = quota_bytes === null || (await liveBytes(ctx)) + op.size <= quota_bytes
  if (!copyFits)
    return { status: 'rejected', code: 'quota_exceeded', message: 'no room for a conflict copy' }
  return conflictCopyOp(ctx, op, head)
}

/**
 * Keep the head and put the incoming bytes in a conflict copy beside it. Only through
 * `keepBothSides`: the limits were checked with the incoming bytes in place of the head, and a
 * copy puts them beside it instead, so whether the copy fits the quota is asked there. The
 * result carries the head's bytes as well, so a device that never pulled the
 * head can put it at the path without waiting for the feed.
 */
async function conflictCopyOp(ctx: Ctx, op: ContentOp, head: LoadedHead): Promise<CommitOpResult> {
  // Bounded opaque candidates do not disclose how many hidden files occupy a name.
  let path: string | null = null
  for (let attempt = 0; attempt < 8; attempt++) {
    const wanted = conflictCopyName(
      head.path,
      ctx.actor.name,
      ctx.at,
      attempt === 0 ? '' : newId().replace(/-/g, '').slice(0, 12)
    )
    if (ctx.conflictDestination) path = await ctx.conflictDestination(wanted)
    else {
      try {
        const occupied = await pathTakenFor(
          ctx,
          { op: 'move', file_id: '', base_version_id: '', to_path: wanted },
          { fileId: '', path: wanted } as LoadedHead
        )
        path = occupied ? null : wanted
      } catch (error) {
        if (!(error instanceof AbeleError && error.code === 'path_taken')) throw error
        path = null
      }
    }
    if (path !== null) break
  }
  if (path === null)
    return {
      status: 'rejected',
      code: 'not_found',
      message: 'authorized conflict placement unavailable',
    }
  const fileId = newId()
  const { versionId } = await writeVersion(ctx, null, {
    fileId,
    op: 'conflict',
    path,
    securitySourceVersionIds: [head.versionId, ...(op.op === 'modify' ? [op.base_version_id] : [])],
    prevPath: null,
    sha: op.sha,
    size: op.size,
    mtime: op.mtime,
    no: 1,
    prevVersionId: null,
    merge: null,
  })
  await pointFile(ctx, null, fileId, versionId, path, op.size)
  await recordDivergence(ctx, op, head, { fileId, versionId, path })
  return conflictResult(head, fileId, versionId, path)
}

/**
 * Opaque bytes that lost to a newer head (§6): they are not thrown away but
 * written as a version of the file, so *Version history* can bring them back,
 * and the head is written once more after them, so it is still what the file
 * holds and what every device's feed ends on. The device that sent the loser is
 * handed that re-written head, which it fetches as it would any merge.
 */
export async function keepLoser(
  ctx: Ctx,
  op: ContentOp,
  head: LoadedHead
): Promise<CommitOpResult> {
  const sha = requireSha(head)
  const between = await keepIncoming(ctx, op, head)
  const { versionId, seq } = await writeVersion(ctx, between, {
    fileId: head.fileId,
    op: 'merge',
    path: head.path,
    prevPath: null,
    sha,
    size: head.size,
    mtime: head.mtime,
    no: between.no + 1,
    prevVersionId: between.versionId,
    merge: {
      base_version_id: mergeBase(op, head.baseIsKnown),
      head_version_id: head.versionId,
      incoming_sha: op.sha,
      // Nothing of the incoming bytes is in the result: a pick, not a merge.
      clean: false,
    },
    securitySourceVersionIds: op.op === 'modify' ? [op.base_version_id] : [],
  })
  await pointFile(ctx, head, head.fileId, versionId, head.path, head.size)
  return {
    status: 'merged',
    file_id: head.fileId,
    version_id: versionId,
    seq,
    path: head.path,
    sha,
    size: head.size,
    mtime: head.mtime,
  }
}

/**
 * The op's own bytes written as a version on top of the head, for a merge or a pick to be
 * written after. Returns what the file held for that one seq, as `writeVersion` counts the
 * next row against it.
 */
async function keepIncoming(ctx: Ctx, op: ContentOp, head: LoadedHead): Promise<LoadedHead> {
  const kept = await writeVersion(ctx, head, {
    fileId: head.fileId,
    op: 'modify',
    path: head.path,
    prevPath: null,
    sha: op.sha,
    size: op.size,
    mtime: op.mtime,
    no: head.no + 1,
    prevVersionId: head.versionId,
    merge: null,
    securitySourceVersionIds: op.op === 'modify' ? [op.base_version_id] : [],
  })
  return {
    ...head,
    deleted: false,
    versionId: kept.versionId,
    seq: kept.seq,
    sha: op.sha,
    size: op.size,
    mtime: op.mtime,
    no: head.no + 1,
  }
}

/** Nothing written: the device is told what the head is and fetches it. */
export function headWins(head: LoadedHead): CommitOpResult {
  return {
    status: 'merged',
    file_id: head.fileId,
    version_id: head.versionId,
    seq: head.seq,
    path: head.path,
    sha: requireSha(head),
    size: head.size,
    mtime: head.mtime,
  }
}

/** Nothing written: the file is already as the op wanted it, so the head is the result. */
export function applied(head: LoadedHead): CommitOpResult {
  return {
    status: 'applied',
    file_id: head.fileId,
    version_id: head.versionId,
    seq: head.seq,
    path: head.path,
    sha: head.sha,
    size: head.size,
    mtime: head.mtime,
  }
}

/* ── Rows ──────────────────────────────────────────────────────────────── */

/** Take the vault's next sequence number. Gap-free because the lock is held. */
async function nextSeq(ctx: Ctx): Promise<number> {
  const row = await ctx.trx
    .updateTable('vault_seq')
    .set({ head_seq: sql<number>`head_seq + 1` })
    .where('vault_id', '=', ctx.vaultId)
    .returning('head_seq')
    .executeTakeFirst()
  if (row === undefined) throw corrupt(`vault ${ctx.vaultId} has no sequence row`)
  return row.head_seq
}

/** Insert a version at the next seq, count its blob reference and its usage. */
async function writeVersion(
  ctx: Ctx,
  head: LoadedHead | null,
  v: NewVersion
): Promise<{ versionId: string; seq: number }> {
  const seq = await nextSeq(ctx)
  const versionId = newId()
  const at = ctx.at.toISOString()
  await ctx.trx
    .insertInto('versions')
    .values({
      id: versionId,
      file_id: v.fileId,
      vault_id: ctx.vaultId,
      seq,
      no: v.no,
      op: v.op,
      path: v.path,
      path_ci: caseKey(v.path),
      prev_path: v.prevPath,
      blob_sha: v.sha,
      size: v.size,
      mtime: v.mtime,
      actor_kind: ctx.actor.kind,
      actor_id: ctx.actor.id,
      actor_name: ctx.actor.name,
      created_at: at,
      prev_version_id: v.prevVersionId,
      merge: v.merge === null ? null : writeJson(v.merge),
      retention_class: retentionClass(fileKind(v.path, ctx.settings)),
    })
    .execute()
  await ctx.authorizeOutput?.(v, versionId)
  if (v.sha !== null) {
    await addRef(ctx.trx, ctx.store, v.sha, v.size, at)
    if (ctx.consumeUpload) await ctx.consumeUpload(v.sha, versionId)
    else await forgetUpload(ctx.trx, ctx.vaultId, v.sha)
  }

  const wasLive = head !== null && !head.deleted
  const isLive = v.op !== 'delete'
  await bumpUsage(ctx.trx, ctx.vaultId, at.slice(0, 10), {
    live: (isLive ? v.size : 0) - (wasLive ? head.size : 0),
    history: wasLive ? head.size : 0,
    trash: 0,
    kind: fileKind(v.path, ctx.settings),
    countDelta: (isLive ? 1 : 0) - (wasLive ? 1 : 0),
  })
  return { versionId, seq }
}

/**
 * Make the file row point at its new head, at its (possibly new) path: live with `size` bytes,
 * or deleted for null. `head` is the head it replaces, as loaded before the op wrote anything.
 */
async function pointFile(
  ctx: Ctx,
  head: LoadedHead | null,
  fileId: string,
  versionId: string,
  path: string,
  size: number | null
): Promise<void> {
  if (ctx.live !== undefined) {
    ctx.live += (size ?? 0) - (head === null || head.deleted ? 0 : head.size)
  }
  const columns = {
    path,
    path_ci: caseKey(path),
    kind: fileKind(path, ctx.settings),
    head_version_id: versionId,
    deleted_at: size === null ? ctx.at.toISOString() : null,
  }
  if (head === null) {
    await ctx.trx
      .insertInto('files')
      .values({ id: fileId, vault_id: ctx.vaultId, ...columns })
      .execute()
    return
  }
  await ctx.trx.updateTable('files').set(columns).where('id', '=', fileId).execute()
  if (size === null)
    await ctx.trx
      .updateTable('conflict_divergences')
      .set({ disposition: 'deleted' })
      .where('vault_id', '=', ctx.vaultId)
      .where('conflict_file_id', '=', fileId)
      .execute()
}
