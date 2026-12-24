import { AbeleError, neutralPath, validatePath } from '@abele/sync-protocol'
import { checkCancellation } from './cancellation.js'
import type { FileInfo, FileSystem } from './fs.js'
import type { WaitingFile } from './fileRetry.js'
import { isEngineOwn } from './selective.js'
import type { ScanWork } from './scanWork.js'
import type { StateEntry } from './state.js'

/**
 * Files under a name the wire refuses — a space before it, a backslash, more bytes than a name
 * may have — and the synced files they used to be.
 *
 * Such a file is never sent. But when it is a synced file somebody has just renamed, its old
 * name is gone from the disk, and read as usual that is a delete, on every device, of a file
 * that is still here. So a missing file is held, not deleted, while a file under such a name
 * has its very bytes, or has its path but for what the wire refuses in it (`neutralPath`). It
 * stays on the server under its old name, and the host is told which name to change.
 *
 * Nothing else is a reason to hold one, and nothing is remembered: each scan decides from the
 * disk and the state as they are, so a decision cannot outlive what it was made on. A file both
 * edited and given another name altogether is therefore a delete, which the server's history
 * can undo; a real delete is held only while such a file is there to be seen.
 *
 * A name only some hosts refuse (`a?.md`) is not one of these: it syncs, and a host that cannot
 * hold it keeps its own copy waiting (`pathAdmission.ts`).
 */

/** A file or a folder whose name the wire refuses. */
export interface UnsyncableName {
  /** The on-disk path, as the host spelled it, down to the first name that is refused. */
  path: string
  /** What is wrong with the name. */
  reason: string
  /** Wire paths of the missing synced files held for it, which the server keeps. */
  keeps: string[]
}

/** A file under such a name, as the listing met it. */
export interface Misnamed {
  info: FileInfo
  /** Whether the host is told of it even when it holds nothing; false for a path it ignores. */
  told: boolean
}

interface Candidate extends Misnamed {
  /** Its digest; null when no missing file has its size, or it could not be read. */
  sha: string | null
  unreadable: boolean
  holds: StateEntry[]
}

const byPath = (a: string, b: string): number => (a < b ? -1 : a > b ? 1 : 0)

/**
 * The first part of an on-disk path the wire refuses, and why; null for a path it takes. The
 * folder, when it is a folder's name that is wrong, so that is what the person is told about.
 */
export function refusedName(path: string): { path: string; reason: string } | null {
  try {
    // What the wire takes whole it takes in every part: one check for an ordinary path.
    validatePath(path.normalize('NFC'))
    return null
  } catch {
    // Which part it is.
  }
  const segments = path.split('/')
  for (let n = 1; n <= segments.length; n++) {
    const part = segments.slice(0, n).join('/')
    try {
      validatePath(part.normalize('NFC'))
    } catch (error) {
      const reason = error instanceof AbeleError ? error.details['reason'] : undefined
      return { path: part, reason: typeof reason === 'string' ? reason : String(error) }
    }
  }
  return null
}

/**
 * Whether a path the wire refuses is a name to put right. A hidden one was put out of the vault
 * instead: a `.git`, a file manager's trash, a marker inside a plugin's folder.
 */
export const isMisnamed = (path: string): boolean =>
  !isEngineOwn(path) &&
  !path.split('/').some((name, n) => name.startsWith('.') && !(n === 0 && name === '.obsidian'))

/** Finder keeps a folder's own icon in a file named `Icon` and a carriage return. */
export const isFolderIcon = (path: string): boolean => /(^|\/)Icon\r$/.test(path)

/** Every file under a name to put right, for a decision taken before the scan. */
export async function misnamedFiles(fs: FileSystem, work: ScanWork): Promise<Misnamed[]> {
  const names: Misnamed[] = []
  for await (const listed of fs.list()) {
    const checkpoint = work.step()
    if (checkpoint) await checkpoint
    // Dated as the scan dates it.
    const info = listed.mtime < 0 ? { ...listed, mtime: 0 } : listed
    if (refusedName(info.path) !== null && isMisnamed(info.path)) names.push({ info, told: false })
  }
  return names
}

/**
 * What stands for a file's bytes. Every empty file has the same ones, which say nothing about
 * where it came from, so an empty file has to have kept its mtime too, as a rename does.
 */
const bytesKey = (sha: string | null, { size, mtime }: { size: number; mtime: number }) =>
  size === 0 ? `empty:${mtime}` : sha

/** Which missing files are held behind `names`, and what to tell of every one of the names. */
export async function holdRenamed(
  names: readonly Misnamed[],
  /** Folders to tell of whether or not there is a file in them. */
  folders: readonly string[],
  missing: readonly StateEntry[],
  shaOf: (info: FileInfo) => Promise<string>,
  work: ScanWork,
  signal?: AbortSignal
): Promise<{ held: Set<StateEntry>; unsyncable: UnsyncableName[] }> {
  const held = new Set<StateEntry>()
  if (names.length === 0 && folders.length === 0) return { held, unsyncable: [] }
  const sizes = await work.set(await work.map(missing, (entry) => entry.size))
  const candidates: Candidate[] = []
  const sorted = await work.collect(names)
  await work.sort(sorted, (a, b) => byPath(a.info.path, b.info.path))
  for (const name of sorted) {
    const checkpoint = work.step()
    if (checkpoint) await checkpoint
    const one: Candidate = { ...name, sha: null, unreadable: false, holds: [] }
    candidates.push(one)
    if (one.info.size === 0 || !sizes.has(one.info.size)) continue
    try {
      one.sha = await shaOf(one.info)
    } catch {
      checkCancellation(signal)
      one.unreadable = true
    }
  }

  let left = await work.collect(missing)
  await work.sort(left, (a, b) => byPath(a.wirePath, b.wirePath))
  const hold = (one: Candidate, entry: StateEntry): void => {
    one.holds.push(entry)
    held.add(entry)
  }
  /** Give each candidate that holds nothing yet the first missing file of its key. */
  const pair = async (
    keyOf: (one: Candidate) => string | null,
    keyFor: (entry: StateEntry) => string | null
  ): Promise<void> => {
    const free = new Map<string, { next: number; all: Candidate[] }>()
    for (const one of candidates) {
      const checkpoint = work.step()
      if (checkpoint) await checkpoint
      const key = one.holds.length === 0 ? keyOf(one) : null
      if (key === null) continue
      const bucket = free.get(key)
      if (bucket) bucket.all.push(one)
      else free.set(key, { next: 0, all: [one] })
    }
    for (const entry of left) {
      const checkpoint = work.step()
      if (checkpoint) await checkpoint
      const key = keyFor(entry)
      const bucket = key === null ? undefined : free.get(key)
      const one = bucket?.all[bucket.next++]
      if (one) hold(one, entry)
    }
    left = await work.collect(left, (entry) => !held.has(entry))
  }
  const bytesOf = (one: Candidate): string | null => bytesKey(one.sha, one.info)
  const bytesFor = (entry: StateEntry): string | null => bytesKey(entry.sha, entry)
  const nameOf = (one: Candidate): string => neutralPath(one.info.path)
  const nameFor = (entry: StateEntry): string => neutralPath(entry.wirePath)
  // Bytes before names. Among files of the same bytes the name tells which is which, then the
  // mtime, which a rename keeps.
  const and = (bytes: string | null, more: string | number): string | null =>
    bytes === null ? null : `${bytes}:${more}`
  await pair(
    (one) => and(bytesOf(one), nameOf(one)),
    (entry) => and(bytesFor(entry), nameFor(entry))
  )
  await pair(
    (one) => and(bytesOf(one), one.info.mtime),
    (entry) => and(bytesFor(entry), entry.mtime)
  )
  await pair(bytesOf, bytesFor)
  await pair(nameOf, nameFor)

  // One that could not be read, and has no missing file's name, may be any of its size for
  // this scan.
  const unread = new Map<number, Candidate>()
  for (const one of candidates) {
    if (one.unreadable && one.holds.length === 0 && !unread.has(one.info.size))
      unread.set(one.info.size, one)
  }
  if (unread.size > 0)
    for (const entry of left) {
      const checkpoint = work.step()
      if (checkpoint) await checkpoint
      const one = unread.get(entry.size)
      if (one) hold(one, entry)
    }

  // One line for a folder, however many files are in it.
  const told = new Map<string, UnsyncableName>()
  for (const one of candidates) {
    const checkpoint = work.step()
    if (checkpoint) await checkpoint
    if (!one.told && one.holds.length === 0) continue
    const refused = refusedName(one.info.path)
    if (refused === null) continue
    const name = told.get(refused.path) ?? { ...refused, keeps: [] }
    for (const entry of one.holds) name.keeps.push(entry.wirePath)
    told.set(refused.path, name)
  }
  for (const folder of folders) {
    const checkpoint = work.step()
    if (checkpoint) await checkpoint
    const refused = refusedName(folder)
    if (refused !== null && !told.has(refused.path))
      told.set(refused.path, { ...refused, keeps: [] })
  }
  const unsyncable = [...told.values()]
  await work.sort(unsyncable, (a, b) => byPath(a.path, b.path))
  for (const name of unsyncable) await work.sort(name.keeps, byPath)
  return { held, unsyncable }
}

/**
 * The sizes of the files whose bytes may decide whether `ready` are held: their own, and, since
 * a candidate of their name is theirs only while no other file's bytes claim it, those of every
 * file linked to them by a size or a name.
 */
export async function decidingSizes(
  ready: readonly StateEntry[],
  missing: readonly StateEntry[],
  names: readonly Misnamed[],
  work: ScanWork
): Promise<Set<number>> {
  const sizes = await work.set(await work.map(ready, (entry) => entry.size))
  if (names.length === 0 || ready.length === 0) return sizes
  const called = await work.set(await work.map(ready, (entry) => neutralPath(entry.wirePath)))
  const files = await work.map(missing, ({ size, wirePath }) => ({
    size,
    name: neutralPath(wirePath),
  }))
  for (const { info } of names) files.push({ size: info.size, name: neutralPath(info.path) })
  for (let grew = true; grew;) {
    grew = false
    for (const { size, name } of files) {
      const checkpoint = work.step()
      if (checkpoint) await checkpoint
      if (sizes.has(size) === called.has(name)) continue
      sizes.add(size)
      called.add(name)
      grew = true
    }
  }
  return sizes
}

/** What to tell the person of such a name, in one line without the path itself. */
export function unsyncableReason({ reason, keeps }: UnsyncableName): string {
  const more = keeps.length > 1 ? ` and ${keeps.length - 1} more` : ''
  return (
    `this name cannot sync (${reason}); rename it` +
    (keeps.length === 0 ? '' : `; the server keeps ${JSON.stringify(keeps[0])}${more} until then`)
  )
}

/** The names of the last scan as rows beside the files that wait for something else. */
export const unsyncableWaiting = (names: readonly UnsyncableName[]): WaitingFile[] =>
  names.map((name) => ({
    path: name.path,
    phase: 'scan',
    attempts: 1,
    nextAt: 0,
    reason: unsyncableReason(name),
    quarantined: true,
    local: true,
  }))
