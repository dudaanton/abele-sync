import { ScanWork, scanScheduling, type ScanScheduling } from './scanWork.js'
import { transact } from './stateTransaction.js'
import { AbeleError, caseKey, validatePath } from '@abele/sync-protocol'
import type { FileSystem } from './fs.js'
import type { StateStore } from './state.js'
import { z } from 'zod'
import { checkCancellation } from './cancellation.js'
import type { StateEntry } from './state.js'

const CollisionSchema = z.array(
  z.tuple([z.string(), z.object({ winner: z.string(), losers: z.array(z.string()) }).strict()])
)
const DirectoryHoldSchema = z.array(
  z
    .object({ path: z.string(), winner: z.string().nullable(), aliases: z.array(z.string()) })
    .strict()
)
export async function rememberedCollisions(state: StateStore) {
  return new Map(
    CollisionSchema.parse(JSON.parse((await state.getMeta?.('normalization-collisions')) ?? '[]'))
  )
}

export async function resolveLocalFile(
  fs: FileSystem,
  state: StateStore,
  path: string,
  preferred?: string,
  snapshot?: LocalPaths
): Promise<string> {
  const inventory = snapshot ?? (await LocalPaths.forFile(fs, path, state))
  const target = inventory.resolve(path, 'file', preferred)
  const known = (await rememberedCollisions(state)).get(path)
  if (known?.losers.includes(target) && target !== known.winner)
    throw new AbeleError(
      'path_taken',
      `normalization collision: ${JSON.stringify(target)} is blocked by ${JSON.stringify(known.winner)}`
    )
  return target
}

/** Local enumeration is already relative and slash separated. Never repair its structure. */
export function wirePath(local: string): string {
  const path = local.normalize('NFC')
  validatePath(path)
  return path
}

/** Refresh only local keys; pending pull provenance remains immutable. */
export async function refreshLocalPaths(
  fs: FileSystem,
  state: StateStore,
  opts: ScanScheduling & { absentIntents?: ReadonlySet<string>; noPullIntents?: boolean } = {}
): Promise<void> {
  const work = new ScanWork(opts)
  const inventory = await LocalPaths.read(fs, state, opts)
  await inventory.rememberDirectories(state, opts)
  const known = await rememberedCollisions(state)
  const refresh = (
    entry: StateEntry,
    pending: string | null | undefined
  ): Promise<void> | undefined => {
    checkCancellation(opts.signal)
    if (pending || inventory.blocked(entry.wirePath)) return
    if (inventory.hasPhysicalFile(entry.wirePath, entry.path)) return
    let path: string
    try {
      path = inventory.resolve(entry.wirePath, 'file', entry.path)
    } catch {
      return
    }
    if (path === entry.path) return
    return (async () => {
      if ((await fs.stat(path)) === null) return
      // A batch can precede another writer's intent for a changed spelling.
      // Recheck only paths whose ledger row would actually move.
      if (state.getMetaMany && (await state.getMeta?.(`pull-write:${entry.fileId}`))) return
      if (known.get(entry.wirePath)?.losers.includes(path)) return
      const occupant = await state.get(path)
      if (occupant && occupant.fileId !== entry.fileId) return
      await transact(state, async (tx) => {
        await tx.delete(entry.path)
        await tx.put({ ...entry, path })
      })
    })()
  }
  if (state.getMetaMany && !opts.absentIntents && !opts.noPullIntents) {
    let batch: StateEntry[] = []
    const flush = async () => {
      if (!batch.length) return
      const keys = batch.map((entry) => `pull-write:${entry.fileId}`)
      const pending = await state.getMetaMany!(keys)
      for (let n = 0; n < batch.length; n++) {
        const pause = work.step()
        if (pause) await pause
        const key = keys[n]!
        const value = pending.has(key) ? pending.get(key) : await state.getMeta?.(key)
        const changed = refresh(batch[n]!, value)
        if (changed) await changed
      }
      batch = []
    }
    for await (const entry of state.all()) {
      batch.push(entry)
      if (batch.length === 256) await flush()
    }
    await flush()
    return
  }
  for await (const entry of state.all()) {
    const pause = work.step()
    if (pause) await pause
    const changed = refresh(
      entry,
      opts.noPullIntents || opts.absentIntents?.has(entry.fileId)
        ? undefined
        : await state.getMeta?.(`pull-write:${entry.fileId}`)
    )
    if (changed) await changed
  }
}

export interface Candidate {
  path: string
  kind: 'file' | 'directory'
  identity?: string
}

// ASCII canonical equivalents: Kelvin sign, Greek question mark and Greek varia.
const mayHaveAliases = (path: string): boolean => /[^\x00-\x7f]|[K;`]/.test(path)

/** Retains every physical spelling, including aliases hidden by insensitive hosts. */
export class LocalPaths {
  private readonly entries = new Map<string, Candidate[]>()
  private readonly heldDirectories: Array<{ path: string; wirePath: string; with: string }> = []
  private readonly directoryIdentities = new Map<string, Map<string, Candidate>>()
  private readonly blockedPrefixes = new Set<string>()
  /** Cache portable preflight enumeration for one pull, never the final write recheck. */
  static filePass(fs: FileSystem, state: StateStore): (path: string) => Promise<LocalPaths> {
    let inventory: Promise<LocalPaths> | undefined
    return (path) => {
      const key = wirePath(path)
      if (fs.trustedPathCandidates || fs.listChildren || !mayHaveAliases(key))
        return LocalPaths.forFile(fs, key, state)
      return (inventory ??= LocalPaths.read(fs, state))
    }
  }
  private spellings?: Map<string, string | null>

  recordInstalledFile(path: string): void {
    for (let end = path.indexOf('/'); end !== -1; end = path.indexOf('/', end + 1))
      this.add({ path: path.slice(0, end), kind: 'directory' })
    this.add({ path, kind: 'file' })
  }

  private add(entry: Candidate) {
    const key = entry.path.normalize('NFC')
    const candidates = this.entries.get(key) ?? []
    const existing = candidates.find((c) => c.path === entry.path && c.kind === entry.kind)
    if (existing) {
      if (existing.identity && entry.identity && existing.identity !== entry.identity)
        throw new AbeleError(
          'path_taken',
          `directory identity changed during inventory: ${entry.path}`
        )
      existing.identity ??= entry.identity
    } else candidates.push(entry)
    this.entries.set(key, candidates)
    if (this.spellings) {
      const folded = caseKey(entry.path)
      const previous = this.spellings.get(folded)
      this.spellings.set(
        folded,
        previous === undefined || previous === entry.path ? entry.path : null
      )
    }
    if (candidates.length > 1 && candidates.some((candidate) => candidate.kind === 'directory'))
      this.blockedPrefixes.add(key)
    if (entry.kind === 'directory' && entry.identity) {
      const identityKey = JSON.stringify([caseKey(entry.path), entry.identity])
      const group = this.directoryIdentities.get(identityKey) ?? new Map<string, Candidate>()
      group.set(entry.path, existing ?? entry)
      this.directoryIdentities.set(identityKey, group)
    }
  }
  /** File spelling needs raw enumeration only when a canonical alias is possible. */
  static async forFile(fs: FileSystem, path: string, state?: StateStore): Promise<LocalPaths> {
    const key = wirePath(path)
    // ASCII has no alternate canonical spellings except K, ; and `.
    // No raw inventory can change the spelling otherwise.
    // Keep loading persisted directory holds even on this fast path.
    if (!fs.trustedPathCandidates && !mayHaveAliases(key)) {
      const result = new LocalPaths()
      if (state) await result.loadDirectoryHolds(state)
      return result
    }
    return LocalPaths.forPath(fs, key, state)
  }
  /** Recheck only ancestors on capable hosts; portable adapters retain the safe fallback. */
  static async forPath(fs: FileSystem, path: string, state?: StateStore): Promise<LocalPaths> {
    const indexed = fs.trustedPathCandidates
    if (!fs.listChildren) return LocalPaths.read(fs, state)
    const result = new LocalPaths()
    const segments = wirePath(path).split('/')
    const scheduling = state ? scanScheduling(state) : {}
    const work = new ScanWork(scheduling)
    let parent = ''
    for (let n = 0; n < segments.length; n++) {
      checkCancellation(scheduling.signal)
      const candidates = indexed ? await indexed.lookup(parent, segments[n]!) : undefined
      // Unsupported components retain the full physical-spelling fallback.
      const children = candidates ?? (await fs.listChildren(parent))
      checkCancellation(scheduling.signal)
      for (const child of children) {
        const checkpoint = work.step()
        if (checkpoint) await checkpoint
        result.add(child)
      }
      const prefix = segments.slice(0, n + 1).join('/')
      const matches = result.entries.get(prefix) ?? []
      if (indexed && matches.length === 0 && n < segments.length - 1) {
        const physical = (parent ? parent + '/' : '') + segments[n]!
        const live = await indexed.lstat(physical)
        checkCancellation(scheduling.signal)
        if (live !== null)
          throw new AbeleError('path_taken', `directory changed outside the index: ${physical}`)
      }
      if (matches.length !== 1 || matches[0]!.kind !== 'directory') break
      const directory = matches[0]!
      if (indexed) {
        const live = await indexed.lstat(directory.path)
        checkCancellation(scheduling.signal)
        if (live?.kind !== 'directory')
          throw new AbeleError('path_taken', `not a real directory: ${directory.path}`)
        if (directory.identity !== undefined && directory.identity !== live.identity)
          throw new AbeleError('path_taken', `directory identity changed: ${directory.path}`)
      }
      parent = directory.path
    }
    if (state) await result.loadDirectoryHolds(state)
    return result
  }
  *filePaths(): Iterable<string> {
    for (const [path, candidates] of this.entries)
      if (candidates.some((entry) => entry.kind === 'file')) yield path
  }
  /** Every directory as the disk spells it, those the wire refuses included. */
  *directoryPaths(): Iterable<string> {
    for (const candidates of this.entries.values())
      for (const entry of candidates) if (entry.kind === 'directory') yield entry.path
  }
  /** An exact physical file in this inventory needs no spelling resolution. */
  hasPhysicalFile(wirePath: string, physicalPath: string): boolean {
    return (
      this.entries
        .get(wirePath.normalize('NFC'))
        ?.some((candidate) => candidate.kind === 'file' && candidate.path === physicalPath) ?? false
    )
  }
  hasOnlyAccountedFileAliases(
    path: string,
    aliases: readonly string[],
    key: (name: string) => string
  ): boolean {
    const candidates = this.entries.get(path.normalize('NFC')) ?? []
    return (
      candidates.some((candidate) => candidate.path === path && candidate.kind === 'file') &&
      new Set(candidates.map((candidate) => key(candidate.path))).size === candidates.length &&
      candidates.every(
        (candidate) =>
          candidate.kind === 'file' &&
          (candidate.path === path ||
            (aliases.includes(candidate.path) && key(candidate.path) !== key(path)))
      )
    )
  }
  directory(path: string): Candidate | undefined {
    return this.entries
      .get(path.normalize('NFC'))
      ?.find((c) => c.path === path && c.kind === 'directory')
  }
  directoryCaseAlias(path: string, identity: string): Candidate | undefined {
    const matches = this.directoryIdentities.get(JSON.stringify([caseKey(path), identity]))
    return matches?.size === 1 ? matches.values().next().value : undefined
  }
  /** Inspect only the parents needed by this page. A failed parent cannot
   * prove any of its children for settlement. */
  static async forPage(
    paths: readonly string[],
    state: StateStore,
    children: (parent: string) => Promise<Candidate[]>,
    cache: Map<string, Map<string, Candidate[]> | null>,
    unavailable: (error: unknown) => boolean,
    signal?: AbortSignal
  ): Promise<LocalPaths> {
    const result = new LocalPaths()
    const work = new ScanWork({ ...scanScheduling(state), signal })
    const parents = new Map<string, Set<string>>()
    for (const path of paths) {
      let parent = ''
      for (const part of path.split('/')) {
        const name = parent ? parent + '/' + part : part
        const names = parents.get(parent) ?? new Set()
        names.add(caseKey(name))
        parents.set(parent, names)
        parent = name
      }
    }
    for (const [parent, names] of parents) {
      checkCancellation(signal)
      if (
        parent &&
        !result.entries
          .get(parent.normalize('NFC'))
          ?.some((entry) => entry.kind === 'directory' && entry.path === parent)
      )
        continue
      let indexed = cache.get(parent)
      if (indexed === undefined) {
        try {
          indexed = new Map()
          for (const entry of await children(parent)) {
            const checkpoint = work.step()
            if (checkpoint) await checkpoint
            const key = caseKey(entry.path)
            const bucket = indexed.get(key) ?? []
            bucket.push(entry)
            indexed.set(key, bucket)
          }
        } catch (error) {
          if (!unavailable(error)) throw error
          indexed = null
        }
        cache.set(parent, indexed)
      }
      for (const name of names) for (const entry of indexed?.get(name) ?? []) result.add(entry)
    }
    await result.loadDirectoryHolds(state, { signal })
    return result
  }

  static async read(
    fs: FileSystem,
    state?: StateStore,
    opts: ScanScheduling = {}
  ): Promise<LocalPaths> {
    opts = { ...(state ? scanScheduling(state) : {}), ...opts }
    const result = new LocalPaths()
    const work = new ScanWork(opts)
    const parents = (path: string) => {
      const segments = path.split('/')
      for (let n = 1; n < segments.length; n++)
        result.add({ path: segments.slice(0, n).join('/'), kind: 'directory' })
    }
    if (fs.listDirectories)
      for await (const dir of fs.listDirectories()) {
        result.add({ ...dir, kind: 'directory' })
        parents(dir.path)
        const checkpoint = work.step()
        if (checkpoint) await checkpoint
      }
    for await (const file of fs.list()) {
      result.add({ path: file.path, kind: 'file' })
      parents(file.path)
      const checkpoint = work.step()
      if (checkpoint) await checkpoint
    }
    if (state) await result.loadDirectoryHolds(state, opts)
    return result
  }
  private async loadDirectoryHolds(state: StateStore, opts: ScanScheduling = {}) {
    opts = { ...scanScheduling(state), ...opts }
    const work = new ScanWork(opts)
    const holds = DirectoryHoldSchema.parse(
      JSON.parse((await state.getMeta?.('normalization-directory-collisions')) ?? '[]')
    )
    for (const hold of holds) {
      const checkpoint = work.step()
      if (checkpoint) await checkpoint
      const candidates = this.entries.get(hold.path) ?? []
      if (hold.winner && !candidates.some((c) => c.path === hold.winner))
        for (const candidate of candidates)
          if (hold.aliases.includes(candidate.path)) {
            this.blockedPrefixes.add(hold.path)
            this.heldDirectories.push({
              path: candidate.path,
              wirePath: hold.path,
              with: hold.winner,
            })
          }
    }
  }
  /** A tracked physical directory never yields its canonical subtree to a former twin. */
  async rememberDirectories(state: StateStore, opts: ScanScheduling = {}) {
    opts = { ...scanScheduling(state), ...opts }
    const work = new ScanWork(opts)
    const previous = DirectoryHoldSchema.parse(
      JSON.parse((await state.getMeta?.('normalization-directory-collisions')) ?? '[]')
    )
    const holds = new Map<string, (typeof previous)[number]>()
    for (const hold of previous) {
      const checkpoint = work.step()
      if (checkpoint) await checkpoint
      holds.set(hold.path, hold)
    }
    const ledger = JSON.parse(
      (await state.getMeta?.('v2-directories')) ?? '{"directories":[]}'
    ) as { directories: Array<{ path: string; identity: string }> }
    const identities = new Map<string, string>()
    for (const directory of ledger.directories) {
      const checkpoint = work.step()
      if (checkpoint) await checkpoint
      if (!identities.has(directory.path)) identities.set(directory.path, directory.identity)
    }
    for (const [path, candidates] of this.entries) {
      const checkpoint = work.step()
      if (checkpoint) await checkpoint
      if (candidates.length < 2 || !candidates.some((c) => c.kind === 'directory')) continue
      const identity = identities.get(path)
      const winner =
        candidates.find((c) => identity !== undefined && c.identity === identity)?.path ??
        holds.get(path)?.winner ??
        null
      holds.set(path, { path, winner, aliases: candidates.map((c) => c.path) })
    }
    for (const [path, hold] of holds) {
      const checkpoint = work.step()
      if (checkpoint) await checkpoint
      const candidates = this.entries.get(path) ?? []
      if (candidates.length > 1) continue
      if (
        candidates.length === 0 ||
        !hold.winner ||
        candidates[0]!.path === hold.winner ||
        !hold.aliases.includes(candidates[0]!.path)
      )
        holds.delete(path)
    }
    await state.setMeta?.(
      'normalization-directory-collisions',
      JSON.stringify(await work.collect(holds.values()))
    )
  }
  /** Directory aliases (including file/directory aliases) protect the whole subtree. */
  async directoryCollisions(
    opts: ScanScheduling = {}
  ): Promise<Array<{ path: string; wirePath: string; with: string }>> {
    const work = new ScanWork(opts)
    const result = await work.collect(this.heldDirectories)
    for (const [key, candidates] of this.entries) {
      const checkpoint = work.step()
      if (checkpoint) await checkpoint
      if (candidates.length > 1 && candidates.some((c) => c.kind === 'directory'))
        for (const candidate of candidates)
          result.push({
            path: candidate.path,
            wirePath: key,
            with: candidates.find((c) => c !== candidate)!.path,
          })
    }
    return result
  }
  blocked(path: string): boolean {
    path = path.normalize('NFC')
    for (let end = path.length; end > 0; end = path.lastIndexOf('/', end - 1))
      if (this.blockedPrefixes.has(path.slice(0, end))) return true
    return false
  }
  /** A batch can reuse one raw inventory for all spelling checks. */
  uniqueSpelling(): (path: string) => boolean {
    const spellings = new Map<string, string | null>()
    for (const candidates of this.entries.values()) {
      for (const { path } of candidates) {
        const key = caseKey(path)
        const previous = spellings.get(key)
        spellings.set(key, previous === undefined || previous === path ? path : null)
      }
    }
    this.spellings = spellings
    return (path) => {
      for (let end = path.indexOf('/'); end !== -1; end = path.indexOf('/', end + 1)) {
        const prefix = path.slice(0, end)
        if (spellings.get(caseKey(prefix)) !== prefix) return false
      }
      return spellings.get(caseKey(path)) === path
    }
  }

  resolve(path: string, kind: Candidate['kind'], preferred?: string): string {
    const key = wirePath(path)
    if (
      this.heldDirectories.some(
        (held) => key === held.wirePath || key.startsWith(held.wirePath + '/')
      )
    )
      throw new AbeleError('path_taken', `normalization collision: held directory subtree ${key}`)
    const segments = key.split('/')
    let local = ''
    for (let n = 1; n <= segments.length; n++) {
      const prefix = segments.slice(0, n).join('/')
      let candidates = this.entries.get(prefix) ?? []
      const expected = n === segments.length ? kind : 'directory'
      if (
        n === segments.length &&
        expected === 'file' &&
        preferred &&
        candidates.every((c) => c.kind === 'file')
      ) {
        const tracked = candidates.find((c) => c.path === preferred)
        if (tracked) candidates = [tracked]
      }
      if (candidates.length > 1 || candidates.some((c) => c.kind !== expected)) {
        const spellings = candidates.map(
          (c) =>
            `${JSON.stringify(c.path)} (${Array.from(c.path)
              .map((ch) => 'U+' + ch.codePointAt(0)!.toString(16).toUpperCase())
              .join(' ')})`
        )
        throw new AbeleError(
          'path_taken',
          `normalization collision: ${prefix}: ${spellings.join(', ')}`
        )
      }
      local = candidates[0]?.path ?? (local ? local + '/' : '') + segments[n - 1]!
    }
    return local
  }
}
