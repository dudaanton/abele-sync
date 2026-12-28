import { randomUUID } from 'node:crypto'
import { sql, type Selectable } from 'kysely'
import {
  AbeleError,
  caseKey,
  validatePath,
  type V2CommitOp,
  type CommitOp,
  type CommitOpResult,
} from '@abele/sync-protocol'
import type { Ctx } from '../oplog/commitCtx.js'
import { runEngineOp } from '../oplog/commit.js'
import { filesInTheWay, liveDirectories } from '../oplog/commitHead.js'
import { recordItem, type StableRootScope } from './visibility.js'
import type { AccessDeps } from './tokens.js'
import type { DirectoriesTable } from '../db/schemaAccess.js'

type DirectoryOp = Exclude<V2CommitOp, CommitOp>
type Directory = Selectable<DirectoriesTable>
const atPath = (path: string, prefix: string) => path === prefix || path.startsWith(prefix + '/')
const parentPath = (path: string) =>
  path.includes('/') ? path.slice(0, path.lastIndexOf('/')) : '/'
/** All collision checks happen before directory/tree writes. Exact case spelling is stable. */
export async function validateDestination(
  ctx: Ctx,
  path: string,
  directory: boolean,
  exceptPrefix?: string
) {
  validatePath(path)
  const key = caseKey(path)
  const dirs = await liveDirectories(ctx)
  for (const dir of dirs) {
    if (dir.path === '/' || (exceptPrefix && atPath(dir.path, exceptPrefix))) continue
    const other = dir.path_ci
    if (
      (other === key && (!directory || dir.path !== path)) ||
      (key.startsWith(other + '/') && !path.startsWith(dir.path + '/')) ||
      other.startsWith(key + '/')
    )
      throw new AbeleError(
        'path_taken',
        'a directory or case-folded path occupies that destination'
      )
  }
  const occupied =
    directory &&
    (await ctx.trx
      .selectFrom('files')
      .select('path')
      .where('vault_id', '=', ctx.vaultId)
      .where('path_ci', '=', key)
      .where('deleted_at', 'is', null)
      .executeTakeFirst())
  if (
    (occupied && !(exceptPrefix && atPath(occupied.path, exceptPrefix))) ||
    (await filesInTheWay(ctx, path, exceptPrefix ? { exceptPrefix } : {}))
  )
    throw new AbeleError('path_taken', 'a file occupies that destination or its ancestry')
}
export async function nextSequence(ctx: Ctx) {
  return (
    await ctx.trx
      .updateTable('vault_seq')
      .set({ head_seq: sql<number>`head_seq + 1` })
      .where('vault_id', '=', ctx.vaultId)
      .returning('head_seq')
      .executeTakeFirstOrThrow()
  ).head_seq
}
const wire = (d: Directory) => ({
  file_id: d.id,
  path: d.path,
  version_id: d.version_id,
  kind: 'directory' as const,
  mtime: d.mtime,
})
async function record(
  ctx: Ctx,
  deps: AccessDeps,
  dir: Directory,
  deleted = false,
  stableRoot?: StableRootScope
) {
  const seq = await nextSequence(ctx)
  await ctx.trx.updateTable('directories').set({ seq }).where('id', '=', dir.id).execute()
  ctx.directories = undefined
  await recordItem(
    { ...deps, db: ctx.trx },
    ctx.vaultId,
    wire(dir),
    seq,
    ctx.at.toISOString(),
    deleted,
    stableRoot
  )
  return seq
}
export async function ensureParents(
  ctx: Ctx,
  deps: AccessDeps,
  path: string,
  mtime: number,
  stableRoot?: StableRootScope
) {
  const parent = parentPath(path)
  if (parent === '/') return
  await mkdir(ctx, deps, parent, mtime, stableRoot)
}
async function mkdir(
  ctx: Ctx,
  deps: AccessDeps,
  path: string,
  mtime: number,
  stableRoot?: StableRootScope
): Promise<CommitOpResult> {
  const existing = (await liveDirectories(ctx)).find((d) => d.path === path)
  if (existing)
    return answer(existing, existing.seq || (await record(ctx, deps, existing, false, stableRoot)))
  await ensureParents(ctx, deps, path, mtime, stableRoot)
  const parent = (await liveDirectories(ctx)).find((d) => d.path === parentPath(path))!
  const dir: Directory = {
    id: randomUUID(),
    space_id: ctx.vaultId,
    parent_id: parent.id,
    path,
    version_id: randomUUID(),
    seq: 0,
    mtime,
    deleted_at: null,
  }
  await ctx.trx.insertInto('directories').values(dir).execute()
  ctx.directories = undefined
  return answer(dir, await record(ctx, deps, dir, false, stableRoot))
}
function answer(dir: Directory, seq: number): CommitOpResult {
  return {
    status: 'applied',
    file_id: dir.id,
    version_id: dir.version_id,
    path: dir.path,
    sha: null,
    size: 0,
    mtime: dir.mtime,
    seq,
  }
}
export async function validateDirectoryOp(ctx: Ctx, op: DirectoryOp) {
  if (op.op === 'mkdir') {
    validatePath(op.path)
    if ((await liveDirectories(ctx)).some((d) => d.path === op.path)) return
    await validateDestination(ctx, op.path, true)
    return
  }
  const dir = (await liveDirectories(ctx)).find((d) => d.id === op.file_id)
  if (!dir || dir.path === '/')
    throw new AbeleError('not_found', 'no mutable directory in this scope')
  if (dir.version_id !== op.base_version_id)
    throw new AbeleError('invalid_request', 'directory base version is stale')
  // The directory version does not change when another client adds a child.
  // Check emptiness inside the same transaction that performs the tree operation.
  if (op.empty_only) {
    const descendants = (await liveDirectories(ctx)).some(
      (child) => child.id !== dir.id && atPath(child.path, dir.path)
    )
    const files = await ctx.trx
      .selectFrom('files')
      .select('path')
      .where('vault_id', '=', ctx.vaultId)
      .where('deleted_at', 'is', null)
      .execute()
    if (descendants || files.some((file) => atPath(file.path, dir.path)))
      throw new AbeleError('conflict', 'directory is not empty')
  }
  if (op.op === 'move_directory') {
    if (op.to_path === dir.path) return
    if (atPath(op.to_path, dir.path))
      throw new AbeleError('invalid_request', 'cannot move a folder into itself')
    await validateDestination(ctx, op.to_path, true, dir.path)
    // An existing target folder is an obstacle, not a merge of directory identities.
    if (
      (await liveDirectories(ctx)).some(
        (d) => d.id !== dir.id && caseKey(d.path) === caseKey(op.to_path)
      )
    )
      throw new AbeleError('path_taken', 'destination directory already exists')
  }
}
export async function runDirectory(
  ctx: Ctx,
  deps: AccessDeps,
  op: DirectoryOp
): Promise<CommitOpResult> {
  if (op.op === 'mkdir') return mkdir(ctx, deps, op.path, op.mtime ?? ctx.at.getTime())
  const dirs = await liveDirectories(ctx)
  const source = dirs.find((d) => d.id === op.file_id)!
  if (op.op === 'move_directory' && source.path === op.to_path) return answer(source, source.seq)
  const descendants = dirs
    .filter((d) => atPath(d.path, source.path))
    .sort((a, b) => a.path.length - b.path.length)
  const files = await ctx.trx
    .selectFrom('files')
    .select(['id', 'path', 'head_version_id'])
    .where('vault_id', '=', ctx.vaultId)
    .where('deleted_at', 'is', null)
    .execute()
  if (op.op === 'move_directory') await ensureParents(ctx, deps, op.to_path, source.mtime)
  const parent =
    op.op === 'move_directory'
      ? (await liveDirectories(ctx)).find((d) => d.path === parentPath(op.to_path))!
      : undefined
  let result: CommitOpResult = answer(source, source.seq)
  // First update all identities, so their scopes follow the renamed root when file events land.
  for (const dir of descendants) {
    const updated = {
      ...dir,
      path: op.op === 'move_directory' ? op.to_path + dir.path.slice(source.path.length) : dir.path,
      version_id: randomUUID(),
      parent_id: dir.id === source.id && parent ? parent.id : dir.parent_id,
      deleted_at: op.op === 'delete_directory' ? ctx.at.toISOString() : null,
    }
    await ctx.trx
      .updateTable('directories')
      .set({
        path: updated.path,
        version_id: updated.version_id,
        parent_id: updated.parent_id,
        deleted_at: updated.deleted_at,
      })
      .where('id', '=', dir.id)
      .execute()
  }
  ctx.directories = undefined
  for (const file of files.filter((f) => atPath(f.path, source.path))) {
    const result = await runEngineOp(
      ctx,
      op.op === 'move_directory'
        ? {
            op: 'move',
            file_id: file.id,
            base_version_id: file.head_version_id!,
            to_path: op.to_path + file.path.slice(source.path.length),
          }
        : { op: 'delete', file_id: file.id, base_version_id: file.head_version_id! }
    )
    // Prevalidated tree writes must be all-or-nothing, not a partially applied directory.
    if (result.status === 'rejected')
      throw new Error(`prevalidated tree operation failed: ${result.code}`)
  }
  for (const dir of descendants) {
    const updated = await ctx.trx
      .selectFrom('directories')
      .selectAll()
      .where('id', '=', dir.id)
      .executeTakeFirstOrThrow()
    const seq = await record(ctx, deps, updated, op.op === 'delete_directory')
    if (dir.id === source.id) result = answer(updated, seq)
  }
  return result
}
