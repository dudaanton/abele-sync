import { readCurrentHeads } from './currentHeadInventory.js'
import { moveToCopy } from './conflictCopy.js'
import { expiredManifestCursor } from './continuation.js'
import {
  isAdoptedPeerMove,
  peerOwnershipAllowed,
  publishPeerSettlement,
  type PeerPublications,
} from './peerPublications.js'
import {
  captureRemoval,
  commitRemoval,
  recoverRemovals,
  replacesCapturedRemoval,
  retainedVictimMatches,
  retentionSnapshot,
  retainRemoval,
  finishRetainedArrival,
  prepareCaptureCohort,
  type RemovalCohort,
} from './removalRetention.js'
import {
  AbeleError,
  caseKey,
  decodeAccessToken,
  groupLinkKey,
  parseGroupFrontmatter,
  resolveGroupLink,
  V2ConnectionSchema,
  V2ManifestSchema,
  V2ChangesSchema,
  V2CommitResponseSchema,
  V2EventSchema,
  VaultSettingsSchema,
  UploadBeginResponseSchema,
  ExternalVerifyRequestSchema,
  ExternalVerifyResponseSchema,
  ManifestItemSchema,
  VersionInfoSchema,
  TrashItemSchema,
  CommitOpResultSchema,
  TRASH_RESTORE_MAX,
  EXTERNAL_FILES_VERSION_HEADER,
  V2_CONFLICT_OUTCOME_CAPABILITY,
  type V2AccessToken,
  type V2Connection,
  type V2CommitResponse,
  type V2ManifestItem,
  type ManifestItem,
  type ChangeItem,
  type CommitOp,
  type CommitOpResult,
  type VaultState,
  type VersionInfo,
  type TrashItem,
  type ExternalVerifyRequest,
} from '@abele/sync-protocol'
import type { EngineClient, CommitOutcome, VersionsQuery } from './engineClient.js'
import { EngineError } from './errors.js'
import { isFileFailure } from './fileRetry.js'
import { MEMBERS_KEY, reconcileGeneration } from './restoreGeneration.js'
import type { StateEntry } from './state.js'
import { Http, idempotency, type ClientOptions } from './http.js'
import type { FileSystem } from './fs.js'
import { fingerprintFile, freshFingerprintFile } from './fs.js'
import type { StateStore } from './state.js'
import { sha256 } from './hash.js'
import { V2Directories, type DirectoryReadback } from './v2Directories.js'
import { z } from 'zod'
import { sha256 as incrementalSha256 } from '@noble/hashes/sha256'
import { MAX_CHUNK_BYTES, type ChunkSource, type ContentIdentity } from './streaming.js'
import { negotiateExternalFiles, checkedExternalVerification } from './externalVerification.js'
import { isFinalForBatch } from './commitErrors.js'
import { scanHintEpoch } from './scanHints.js'
import type {
  DepartureEvent,
  DepartureHeadEvidence,
  DepartureObligation,
  MembershipEvent,
} from './departureSettlement.js'
import { predatesDeparture, previousDepartureContent } from './departureSettlement.js'
import { planRecovery, reconciliationById, releaseReconciliation } from './pullReconciliation.js'
import { generationOf, olderPull, pullHistoryKey } from './pullHistory.js'
import { decodePullIntent } from './pullRecovery.js'
import { PendingPullWrites } from './pullWrite.js'
import { pathOccupant } from './pathOccupant.js'
import { replayAuthority } from './replayAuthority.js'
import { afterStateCommit, transact } from './stateTransaction.js'
import { commitAppliedSettlement } from './settlement.js'
import {
  AUTHORED_MARK,
  pullDepartureAliasKey,
  DEPARTURE_MARK,
  writeDepartureMark,
  loadDepartureMarks,
} from './departureMarks.js'

const NoteCacheSchema = z.object({
  epoch: z.string(),
  entries: z.array(
    z.tuple([
      z.string(),
      z.object({
        size: z.number().nonnegative(),
        mtime: z.number(),
        sha: z.string(),
        links: z.array(z.string()),
      }),
    ])
  ),
})

/** One production transport for root, folder and group token connections.
 * Wire authority is always v2. Engine-local file/version shapes are not v1 routes. */
export class V2EngineClient implements EngineClient {
  readonly checksBlobBeforeUpload = true as const
  readonly reportSizeRefusals = true
  readonly readEffects = true as const
  private readonly http: Http
  private connectionInfo: V2Connection | undefined
  private readonly files = new Map<string, Extract<V2ManifestItem, { sha: string }>>()
  private readonly byteSources = new Map<string, Extract<V2ManifestItem, { sha: string }>>()
  private ports: { fs: FileSystem; state: StateStore; peers?: PeerPublications } | undefined
  private departureCohort: RemovalCohort | undefined
  private directories: V2Directories | undefined
  private departureExcluded: (path: string) => boolean = () => false
  private readonly departed = new Set<string>()
  private readonly localGroupPaths = new Set<string>()
  private readonly authoredDepartures = new Set<string>()
  private readonly restoreAssets = new Set<string>()
  private readonly publishedDirectorySeqs = new Set<number>()
  private readonly localNoteCache = new Map<
    string,
    { size: number; mtime: number; sha: string; links: string[] }
  >()
  private readonly item: string | undefined
  readonly token: V2AccessToken
  constructor(encoded: string, options: Omit<ClientOptions, 'baseUrl' | 'token'>) {
    this.token = decodeAccessToken(encoded)
    this.item = options.item
    this.http = new Http({ ...options, baseUrl: this.token.address, token: this.token.key })
  }
  async connection(signal?: AbortSignal) {
    const value = await this.http.json(V2ConnectionSchema, 'GET', '/v2/connection', { signal })
    if (value.status !== 'active')
      throw new AbeleError(value.status, 'connection scope is not ready')
    this.connectionInfo = value
    return value
  }
  includes(path: string) {
    path = path.normalize('NFC')
    const preview =
      this.token.v === 1
        ? this.token.scope
        : (this.token.items.find((i) => i.id === this.item) ?? this.token.items[0]!)
    const scope = this.connectionInfo?.scope ?? preview
    if (scope.kind !== 'folder')
      return (
        !path.startsWith('.obsidian/') &&
        (this.localGroupPaths.has(path) || (!this.departed.has(path) && this.files.has(path)))
      )
    if (this.departed.has(path)) return false
    return (
      scope.path === '/' ||
      ((path === scope.path || path.startsWith(scope.path + '/')) && !path.startsWith('.obsidian/'))
    )
  }
  private directoryState(
    fs: FileSystem,
    state: StateStore,
    excludeDirectory: (path: string) => boolean = () => false,
    signal?: AbortSignal
  ) {
    return new V2Directories(
      fs,
      state,
      (path) => this.includes(path) && !excludeDirectory(path),
      async (ops, key) => {
        const response = await this.http.send('POST', '/v2/commit', {
          json: { ops },
          ...idempotency(key),
        })
        const body = await this.http.decode(V2CommitResponseSchema, response, 'POST', '/v2/commit')
        const results = body.results
        // Result sequences omit implicit parents and moved descendants, and an
        // adopted mkdir can return another writer's version. Only the transaction
        // boundary proves which advances this request actually authored.
        const rawBase = response.headers.get('abele-commit-base')
        const base = rawBase !== null && /^(0|[1-9][0-9]*)$/.test(rawBase) ? Number(rawBase) : NaN
        if (Number.isSafeInteger(base) && base <= body.cursor)
          for (let seq = base + 1; seq <= body.cursor; seq++) this.publishedDirectorySeqs.add(seq)
        return results
      },
      signal,
      (path) => !excludeDirectory(path),
      this.ports?.peers?.withEffectTurn?.bind(this.ports.peers)
    )
  }

  async loadPathRefusals(fs: FileSystem, state: StateStore): Promise<void> {
    this.directories = this.directoryState(fs, state)
    await this.directories.loadRefusals()
  }

  async prepareConnection(signal?: AbortSignal): Promise<void> {
    this.http.generation = undefined
    await this.connection(signal)
  }

  async prepare(
    fs: FileSystem,
    state: StateStore,
    excludeDirectory: (path: string) => boolean = () => false,
    signal?: AbortSignal,
    deferLocalScan = false,
    peers?: PeerPublications,
    connectionPrepared = false
  ) {
    if (!state.getMeta || !state.setMeta)
      throw new AbeleError('invalid_request', 'token sync requires durable metadata state ports')
    this.ports = { fs, state, peers }
    this.departureExcluded = excludeDirectory
    if (!connectionPrepared) await this.prepareConnection(signal)
    const generation = this.http.observedGeneration
    const work = new ScanWork({ signal })
    if (await reconcileGeneration(state, generation, { signal, fs })) {
      this.files.clear()
      this.byteSources.clear()
      this.localNoteCache.clear()
      this.publishedDirectorySeqs.clear()
    }
    this.http.generation = generation
    this.localNoteCache.clear()
    try {
      const cached = NoteCacheSchema.parse(
        JSON.parse((await state.getMeta('v2-local-note-cache')) ?? 'null')
      )
      if (cached.epoch === (await scanHintEpoch(state)))
        for (const [path, note] of cached.entries) this.localNoteCache.set(path, note)
    } catch {
      /* Missing or stale hints require fresh inspection, never recovery. */
    }
    this.authoredDepartures.clear()
    for (const path of JSON.parse(
      (await state.getMeta!('v2-authored-departures')) ?? '[]'
    ) as string[])
      this.authoredDepartures.add(path)
    this.departed.clear()
    for (const path of JSON.parse((await state.getMeta!('v2-departures')) ?? '[]') as string[])
      this.departed.add(path)
    await loadDepartureMarks(state, AUTHORED_MARK, this.authoredDepartures)
    await loadDepartureMarks(state, DEPARTURE_MARK, this.departed)
    this.directories = this.directoryState(fs, state, excludeDirectory, signal)
    await this.directories.loadRefusals()
    await this.directories.retireRecreatedDelete()
    const members = JSON.parse((await state.getMeta(MEMBERS_KEY)) ?? '[]') as StateEntry[]
    this.restoreAssets.clear()
    for (const entry of members) {
      await work.step()
      if (!entry.wirePath.toLowerCase().endsWith('.md')) this.restoreAssets.add(entry.wirePath)
    }
    const current: StateEntry[] = []
    for await (const entry of state.all()) {
      await work.step()
      signal?.throwIfAborted()
      current.push(entry)
    }
    for (const entry of [...members, ...current]) {
      await work.step()
      if (!this.departed.has(entry.wirePath)) {
        const item = {
          file_id: entry.fileId,
          version_id: entry.versionId,
          path: entry.wirePath,
          sha: entry.sha,
          size: entry.size,
          mtime: entry.mtime,
          kind: entry.wirePath.endsWith('.md') ? ('note' as const) : ('attachment' as const),
        }
        this.files.set(entry.wirePath, item)
        this.byteSources.set(entry.sha, item)
      }
    }
    if (!deferLocalScan) await this.scanLocal(fs, signal)
  }
  async scanLocal(fs: FileSystem, signal?: AbortSignal, changed?: ReadonlySet<string>) {
    for (const path of this.localNoteCache.keys())
      if (changed?.has(path.normalize('NFC'))) this.localNoteCache.delete(path)
    if (this.connectionInfo?.scope.kind === 'group') await this.groupEligibility(fs, signal)
    if (
      this.connectionInfo?.scope.kind === 'folder' &&
      this.departed.size &&
      this.ports &&
      !this.onRemoval &&
      !this.onRemovalCohort
    )
      await this.reconsiderDepartedFiles(fs, this.ports.state, signal)
  }

  private async reconsiderDepartedFiles(fs: FileSystem, state: StateStore, signal?: AbortSignal) {
    const scope = this.connectionInfo?.scope
    if (scope?.kind !== 'folder') return
    // The cycle shares this inventory with the push scan.
    const present = new Set<string>()
    for await (const file of fs.list()) {
      signal?.throwIfAborted()
      const path = file.path.normalize('NFC')
      if (
        this.departed.has(path) &&
        !this.authoredDepartures.has(path) &&
        !this.departureExcluded(path) &&
        !path.startsWith('.obsidian/') &&
        (scope.path === '/' || path.startsWith(scope.path + '/'))
      )
        present.add(path)
    }
    if (present.size === 0) return
    const work = new ScanWork({ ...scanScheduling(state), signal })
    for (const capture of await retentionSnapshot(fs, { signal })) {
      await work.step()
      const path = capture.path.normalize('NFC')
      if (capture.phase !== 'committed' || !present.has(path) || (await state.get(capture.path)))
        continue
      const before = await fs.stat(capture.path)
      if (!before) continue
      const identity = await fs.fileIdentity?.(capture.path)
      const decide = async () => {
        const observed = await freshFingerprintFile(fs, capture.path, sha256, signal)
        const sameContent =
          observed.sha === capture.expected.sha && observed.size === capture.expected.size
        const identitiesKnown = identity != null && capture.expected.identity !== undefined
        // A committed capture with a verified victim accounts for the displaced
        // name even when the new occupant has identical bytes and no identity.
        const independent =
          !sameContent ||
          (identitiesKnown
            ? identity !== capture.expected.identity
            : await retainedVictimMatches(fs, capture))
        return planRecovery({
          evidence: 'committed',
          scope: 'included',
          head: 'sequenced removal',
          source: { kind: 'absent' },
          target: { kind: 'present', ownership: independent ? 'independent' : 'unverified' },
        })
      }
      const action = await decide().catch((error: unknown) => {
        if (
          isFileFailure(error) ||
          (error instanceof EngineError && (error.code === 'io' || error.code === 'conflict'))
        )
          return null
        throw error
      })
      if (action !== 'preserve') continue
      const after = await fs.stat(capture.path)
      if (
        after?.path !== before.path ||
        after.size !== before.size ||
        after.mtime !== before.mtime ||
        (await fs.fileIdentity?.(capture.path)) !== identity
      )
        continue
      await transact(state, async (tx) => {
        signal?.throwIfAborted()
        if (await tx.get(capture.path)) return
        await writeDepartureMark(tx, DEPARTURE_MARK, path, false)
        afterStateCommit(tx, () => this.departed.delete(path))
      })
    }
  }
  /** Only note frontmatter grants local eligibility. Attachments remain tracked-only until
   * an explicit host publication call. The same bounded resolver runs on both ends. */
  private async groupEligibility(fs: FileSystem, signal?: AbortSignal) {
    this.localGroupPaths.clear()
    const notes: Array<{ id: string; path: string; sha: string; links: string[] }> = []
    const bindings = JSON.parse(
      (await this.ports!.state.getMeta!('v2-local-group-links')) ?? '{}'
    ) as Record<string, Record<string, string | null>>
    const nextBindings: typeof bindings = {}
    const listed = new Set<string>()
    for await (const file of fs.list()) {
      signal?.throwIfAborted()
      if (
        !file.path.toLowerCase().endsWith('.md') ||
        file.path.startsWith('.obsidian/') ||
        file.path.startsWith('.abele-sync/')
      )
        continue
      const wirePath = file.path.normalize('NFC')
      listed.add(wirePath)
      let cached = this.localNoteCache.get(file.path)
      if (!cached || cached.mtime !== file.mtime || cached.size !== file.size) {
        let bytes: Uint8Array
        try {
          if (fs.openRead) {
            const source = await fs.openRead(file.path)
            try {
              bytes =
                source.size === 0
                  ? new Uint8Array()
                  : await source.read(0, Math.min(source.size, 1024 * 1024))
              await source.assertUnchanged()
            } finally {
              await source.close()
            }
          } else bytes = await fs.read(file.path)
        } catch (error) {
          // Missing membership is not established by an unreadable note. Keep the
          // prior membership document and retry before applying scoped feed items.
          throw error
        }
        const links = parseGroupFrontmatter(new TextDecoder().decode(bytes))
          .groups.map((link) => groupLinkKey(link, file.path))
          .filter((key): key is string => key !== null)
        cached = {
          size: file.size,
          mtime: file.mtime,
          sha: (await fingerprintFile(fs, file.path, sha256)).sha,
          links,
        }
        this.localNoteCache.set(file.path, cached)
      }
      notes.push({
        id: this.files.get(wirePath)?.file_id ?? 'local:' + wirePath,
        path: wirePath,
        sha: cached.sha,
        links: cached.links,
      })
    }
    for (const path of this.localNoteCache.keys())
      if (!listed.has(path.normalize('NFC'))) this.localNoteCache.delete(path)
    // Let the ordinary scanner see a uniquely matching renamed tracked note, even
    // when it is the group's root (which need not list itself in frontmatter).
    // Without this bridge, filtering the new path turns a rename into root deletion.
    const missing = [...this.files.values()].filter(
      (file) => file.kind === 'note' && !listed.has(file.path) && !this.departed.has(file.path)
    )
    for (const file of missing) {
      const candidates = notes.filter(
        (note) => note.id.startsWith('local:') && note.sha === file.sha
      )
      if (candidates.length === 1 && missing.filter((other) => other.sha === file.sha).length === 1)
        candidates[0]!.id = file.file_id
    }
    const root = this.connectionInfo!.scope
    if (!notes.some((note) => note.id === root.id))
      notes.push({ id: root.id, path: root.path, sha: '', links: [] })
    const reverse = new Map<string, string[]>()
    const paths = new Map(notes.map((note) => [note.id, note.path]))
    for (const note of notes) {
      const old = bindings[note.id] ?? bindings['local:' + note.path] ?? {}
      const links: Record<string, string | null> = {}
      for (const key of note.links) {
        let target = old[key] ?? resolveGroupLink(key, notes)
        if (target?.startsWith('local:'))
          target = notes.find((note) => note.path === target!.slice(6))?.id ?? target
        links[key] = target
        if (target) reverse.set(target, [...(reverse.get(target) ?? []), note.id])
      }
      nextBindings[note.id] = links
    }
    await this.ports!.state.setMeta!('v2-local-group-links', JSON.stringify(nextBindings))
    const seen = new Set<string>(),
      queue = [root.id]
    while (queue.length) {
      const id = queue.pop()!
      if (seen.has(id)) continue
      seen.add(id)
      const path = paths.get(id)
      if (path) this.localGroupPaths.add(path)
      queue.push(...(reverse.get(id) ?? []))
    }
    await this.ports!.state.setMeta!(
      'v2-local-note-cache',
      JSON.stringify({
        epoch: await scanHintEpoch(this.ports!.state),
        entries: [...this.localNoteCache],
      })
    )
  }
  /** Publication is deliberate and connection-bound. A path/hash discovered by indexing
   * never calls this method; hosts invoke it only after their durable consent decision. */
  async publishGroupAsset(path: string, bytes: Uint8Array, mtime: number, key: string) {
    const sha = await sha256(bytes)
    await this.putBlob(sha, bytes)
    return this.http.json(V2CommitResponseSchema, 'POST', '/v2/group-assets', {
      json: { path, sha, size: bytes.length, mtime },
      ...idempotency(key),
    })
  }
  async state(): Promise<VaultState> {
    const info = await this.connection()
    const feed = await this.http.json(V2ChangesSchema, 'GET', '/v2/changes', {
      query: { since: Number.MAX_SAFE_INTEGER, limit: 1 },
    })
    return {
      head_seq: feed.cursor,
      settings: VaultSettingsSchema.parse({
        max_file_bytes: info.limits.max_file_bytes,
        quota_bytes: info.limits.quota_bytes,
      }),
      usage: {
        live_bytes: 0,
        history_bytes: 0,
        trash_bytes: 0,
        quota_bytes: info.limits.quota_bytes,
        by_kind: {},
      },
    }
  }
  private async fileItem(
    item: V2ManifestItem,
    seq: number,
    readback?: DirectoryReadback
  ): Promise<ManifestItem | null> {
    if (
      this.ports &&
      (await predatesDeparture(
        this.ports.state,
        item.file_id,
        seq,
        this.connectionInfo!.token_id,
        this.http.observedGeneration ?? null
      ))
    )
      return null
    if (item.kind === 'directory') {
      if (!readback?.matches(item)) await this.directories?.receive(item, seq)
      return null
    }
    readback?.invalidate(item.file_id)
    this.departed.delete(item.path)
    this.files.set(item.path, item)
    this.byteSources.set(item.sha, item)
    return { ...item, seq }
  }
  async rememberManifest(items: readonly ManifestItem[]): Promise<void> {
    for (const item of items) {
      await this.fileItem(item, item.seq)
    }
  }
  async publishManifestMembership(
    state: StateStore,
    items: readonly ManifestItem[]
  ): Promise<void> {
    for (const item of items) {
      if (
        await predatesDeparture(
          state,
          item.file_id,
          item.seq,
          this.connectionInfo!.token_id,
          this.http.observedGeneration ?? null
        )
      )
        continue
      await writeDepartureMark(state, DEPARTURE_MARK, item.path, false)
      afterStateCommit(state, () => this.departed.delete(item.path))
    }
  }
  async manifest(
    cursor: string | null,
    limit?: number,
    signal?: AbortSignal,
    pulse?: () => void,
    options?: { skipDirectoryEffects?: boolean }
  ) {
    const page = await this.http.json(V2ManifestSchema, 'GET', '/v2/manifest', {
      query: { next: cursor, limit },
      signal,
    })
    const items: ManifestItem[] = []
    const readback =
      !options?.skipDirectoryEffects && page.items.some((item) => item.kind === 'directory')
        ? await this.directories?.readback()
        : undefined
    for (const item of page.items) {
      pulse?.()
      signal?.throwIfAborted()
      if (options?.skipDirectoryEffects && item.kind === 'directory') continue
      const file = await this.fileItem(item, page.cursor, readback)
      if (file) items.push(file)
    }
    return {
      items,
      next: page.next,
      head_seq: page.cursor,
      membershipPaths: items.map((item) => item.path),
    }
  }
  async changes(since: number, limit?: number, signal?: AbortSignal) {
    const page = await this.http.json(V2ChangesSchema, 'GET', '/v2/changes', {
      query: { since, limit },
      signal,
    })
    const items: ChangeItem[] = []
    const departures: DepartureEvent[] = []
    const memberships: MembershipEvent[] = []
    const departing = new Map<string, DepartureEvent>()
    const readback = page.items.some(
      (event) => event.type === 'content' && event.item.kind === 'directory'
    )
      ? await this.directories?.readback()
      : undefined
    for (const event of page.items) {
      signal?.throwIfAborted()
      if (event.type === 'content') {
        memberships.push({
          connection: this.connectionInfo!.token_id,
          generation: this.http.observedGeneration ?? null,
          event,
        })
        const departure = departing.get(event.file_id)
        if (departure && departure.event.cursor < event.cursor) departure.supersededBy = event
        if (event.prev_path) this.files.delete(event.prev_path)
        const file = await this.fileItem(event.item, event.cursor, readback)
        if (!file) continue
        items.push({
          ...file,
          op: event.prev_path ? 'move' : 'modify',
          prev_path: event.prev_path,
          actor: { kind: 'key', id: this.connectionInfo!.token_id, name: 'token connection' },
          at: event.at,
        })
      } else {
        readback?.invalidate(event.file_id)
        if (event.type === 'removal') {
          const departure = {
            connection: this.connectionInfo!.token_id,
            generation: this.http.observedGeneration ?? null,
            event,
          }
          departures.push(departure)
          departing.set(event.file_id, departure)
          continue
        }
        const entry = this.ports ? await this.ports.state.byFileId(event.file_id) : null
        this.files.delete(event.path)
        if (!entry) {
          // Directory departure owns its cleanup; only unknown/file identities
          // need a tombstone in the file feed before their ledger entry exists.
          if (await this.directories?.knows(event.file_id)) {
            await this.directories!.departed(event.file_id, false, event.cursor)
            continue
          }
        }
        items.push({
          seq: event.cursor,
          file_id: event.file_id,
          path: event.path,
          kind: (entry?.wirePath ?? event.path).endsWith('.md') ? 'note' : 'attachment',
          version_id: event.version_id,
          op: 'delete',
          prev_path: null,
          sha: null,
          size: null,
          mtime: null,
          actor: { kind: 'key', id: this.connectionInfo!.token_id, name: 'token connection' },
          at: event.at,
        })
      }
    }
    return {
      items,
      departures,
      memberships,
      head_seq: page.next === null ? page.cursor : Number.MAX_SAFE_INTEGER,
      next_since: page.cursor,
    }
  }
  settleDirectory(): Promise<void> {
    return this.directories?.settle() ?? Promise.resolve()
  }
  syncDirectories(): Promise<ReadonlySet<string> | undefined> {
    return this.directories?.scan() ?? Promise.resolve(undefined)
  }
  locallyPublishedDirectorySeqs(): ReadonlySet<number> {
    return this.publishedDirectorySeqs
  }
  private async recreatedDepartureSource(
    state: StateStore,
    fs: FileSystem,
    row: DepartureObligation
  ) {
    const { base, event } = row
    if (!base) return false
    const record = await reconciliationById(state, base.fileId)
    if (
      record?.generation !== row.generation ||
      record.baseline?.versionId !== base.versionId ||
      record.baseline.path !== base.path
    )
      return false
    const identity = await fs.fileIdentity?.(base.path)
    if (identity == null) {
      if (
        !record.interruptedMove ||
        !record.incoming ||
        !record.paths.includes(event.path) ||
        (fs.pathKey?.(base.path) ?? caseKey(base.path)) ===
          (fs.pathKey?.(event.path) ?? caseKey(event.path)) ||
        !(await fs.stat(base.path)) ||
        !(await fs.stat(event.path))
      )
        return false
      // The pending move has its exact bytes at a separate physical name.
      // Keep the source as an independent object when identity is unavailable.
      const target = await freshFingerprintFile(fs, event.path, sha256)
      return target.sha === record.incoming.sha && target.size === record.incoming.size
    }
    if (base.wirePath === event.path && record.baselineIdentity !== undefined) {
      if (this.connectionInfo?.scope.kind !== 'folder') return false
      if (identity === record.baselineIdentity) return false
      const current = await freshFingerprintFile(fs, base.path, sha256)
      return (
        (await fs.fileIdentity?.(base.path)) === identity &&
        (record.incoming?.sha !== current.sha || record.incoming.size !== current.size)
      )
    }
    if (record.movedObject?.target !== event.path || identity === record.movedObject.identity)
      return false
    if ((await fs.fileIdentity?.(event.path)) === record.movedObject.identity) return true
    // At a case alias the replacement occupies both spellings. The old
    // object need not still have a second physical name to prove replacement.
    return (
      this.connectionInfo?.scope.kind === 'folder' &&
      fs.pathKey !== undefined &&
      fs.pathKey(base.path) === fs.pathKey(event.path) &&
      (!record.incoming || !(await fs.verifiedInstallation?.(event.path, record.incoming))) &&
      (await fs.fileIdentity?.(base.path)) === identity
    )
  }
  async prepareDepartureCohort(rows: readonly DepartureObligation[], signal?: AbortSignal) {
    if (!this.ports || !rows.length || (this.onRemoval && !this.onRemovalCohort)) return
    if (this.departureCohort) throw new EngineError('conflict', 'departure cohort already active')
    const bases: StateEntry[] = []
    const work = new ScanWork({ ...scanScheduling(this.ports.state), signal })
    for (const row of rows) {
      const pause = work.step()
      if (pause) await pause
      signal?.throwIfAborted()
      if (
        row.base &&
        !this.authoredDepartures.has(row.event.path) &&
        (this.onRemovalCohort ||
          !(await this.recreatedDepartureSource(this.ports.state, this.ports.fs, row)))
      )
        bases.push(row.base)
    }
    if (!bases.length && !this.onRemovalCohort) return
    const cohort = await prepareCaptureCohort(this.ports.fs, this.ports.state, bases, {
      signal,
      peerPublications: this.ports.peers,
    })
    this.departureCohort = cohort
    return {
      close: async () => {
        try {
          await cohort.close()
        } finally {
          this.departureCohort = undefined
        }
      },
    }
  }

  private async departureClaim(row: DepartureObligation) {
    if (
      !this.ports ||
      !row.base ||
      row.supersededBy ||
      row.connection !== this.connectionInfo?.token_id ||
      row.generation !== (this.http.observedGeneration ?? null)
    )
      return null
    const { state, fs, peers: port } = this.ports
    const base = row.base
    if (!port?.lookupReconciliation) return null
    const lookup = await port.lookupReconciliation({ path: base.path })
    const capture =
      lookup.status === 'unresolved' && lookup.records.length === 1 ? lookup.records[0] : undefined
    const replacement =
      capture &&
      capture.fileId !== base.fileId &&
      capture.generation === row.generation &&
      capture.paths.length === 1 &&
      capture.paths[0] === base.path &&
      capture.artifacts.some((artifact) => artifact.kind === 'capture') &&
      !(await state.byFileId(capture.fileId))
    const adopted =
      capture?.fileId === base.fileId &&
      capture.generation === row.generation &&
      (await isAdoptedPeerMove(fs, state, capture))
    return capture && (replacement || adopted) ? { capture, adopted } : null
  }

  async prepareDepartureHead(row: DepartureObligation, signal?: AbortSignal) {
    const claim = await this.departureClaim(row)
    if (!claim) return undefined
    const { capture } = claim
    const head = (await this.state()).head_seq
    if (head < row.event.cursor) return undefined
    const heads = await readCurrentHeads(
      this,
      new Set([capture.fileId, row.event.file_id]),
      head,
      signal,
      undefined,
      { skipDirectoryEffects: true }
    )
    if (heads?.size === 0) return { fileId: capture.fileId, revision: capture.revision }
    return undefined
  }

  async settleDeparture(
    row: DepartureObligation,
    signal?: AbortSignal,
    evidence?: DepartureHeadEvidence
  ) {
    signal?.throwIfAborted()
    if (
      !this.ports ||
      row.connection !== this.connectionInfo?.token_id ||
      row.generation !== (this.http.observedGeneration ?? null)
    )
      return false as const
    const { state, fs, peers: port } = this.ports
    const { event, base: queuedBase } = row
    if (row.supersededBy) {
      if (row.supersededBy.file_id !== event.file_id || row.supersededBy.cursor <= event.cursor)
        throw new Error('invalid departure supersession proof')
      return async (tx: StateStore) => {
        // A crash can leave this pending departure's exclusion in place.
        if (
          this.departed.has(event.path) &&
          this.connectionInfo?.scope.kind === 'folder' &&
          !this.onRemoval &&
          !this.onRemovalCohort &&
          !this.authoredDepartures.has(event.path)
        ) {
          await writeDepartureMark(tx, DEPARTURE_MARK, event.path, false)
          afterStateCommit(tx, () => this.departed.delete(event.path))
        }
        return true
      }
    }
    // A replayed case move can advance the baseline after the departure was
    // queued. Use the exact membership version at the same physical name.
    let aliasBase: StateEntry | null = null
    if (
      queuedBase &&
      queuedBase.wirePath !== event.path &&
      fs.pathKey &&
      fs.pathKey(queuedBase.path) === fs.pathKey(event.path) &&
      !this.onRemoval &&
      !this.onRemovalCohort
    ) {
      const current = await state.byFileId(event.file_id)
      const previous = await previousDepartureContent(state, row)
      if (current?.wirePath === event.path && current.versionId === previous?.version_id)
        aliasBase = current
    }
    const base = aliasBase ?? queuedBase
    if (
      base?.wirePath === event.path &&
      port?.record &&
      !this.onRemoval &&
      !this.onRemovalCohort &&
      !this.authoredDepartures.has(event.path)
    ) {
      const recovered = async (tx: StateStore) => {
        if ((await tx.byFileId(base.fileId)) || (await generationOf(tx)) !== row.generation)
          return false
        const applied = JSON.parse((await tx.getMeta?.(pullHistoryKey(base.fileId))) ?? 'null')
        return (
          applied?.absent === true &&
          applied.generation === row.generation &&
          Number.isSafeInteger(applied.seq) &&
          applied.seq >= event.cursor &&
          applied.version === base.versionId
        )
      }
      if (await recovered(state)) {
        return async (tx: StateStore) => {
          signal?.throwIfAborted()
          if (!(await recovered(tx))) return false
          // Capture recovery can record absence at a later manifest head. Finish the sequenced
          // departure so overlapping ledgers can retire the same baseline.
          await publishPeerSettlement(
            port,
            tx,
            base,
            { version_id: `departure:${base.versionId}`, seq: event.cursor },
            { status: 'removed' }
          )
          return true
        }
      }
    }
    let sourceIdentity = aliasBase ? undefined : row.sourceIdentity
    let peers = port
    if (port?.lookupReconciliation && evidence) {
      const claim = await this.departureClaim(row)
      if (
        claim?.capture.revision === evidence.revision &&
        claim.capture.fileId === evidence.fileId
      ) {
        const { capture, adopted } = claim
        peers = {
          ...port,
          lookup: port.lookup.bind(port),
          lookupInstallationHistory: port.lookupInstallationHistory?.bind(port),
          withEffectTurn: port.withEffectTurn.bind(port),
          record: port.record?.bind(port),
          lookupReconciliation: async (key) => {
            const found = await port.lookupReconciliation!(key)
            return found.status === 'unresolved' &&
              found.records.length === 1 &&
              found.records[0]?.fileId === capture.fileId &&
              found.records[0].revision === capture.revision &&
              found.records[0].generation === (this.http.observedGeneration ?? null) &&
              (adopted
                ? await isAdoptedPeerMove(fs, state, found.records[0])
                : !(await state.byFileId(capture.fileId)))
              ? { status: 'none' }
              : found
          },
        }
      }
    }
    const handleHost = async (peerCompleted = false) => {
      signal?.throwIfAborted()
      if (this.onRemovalCohort) {
        const cohort = this.departureCohort
        if (!cohort) return false
        return this.onRemovalCohort(
          row,
          peerCompleted
            ? {
                ...cohort,
                retain: async (operation) =>
                  operation.effect.kind === 'remove' &&
                  operation.path === base?.path &&
                  operation.expected?.sha === base?.sha &&
                  operation.expected?.mtime === base?.mtime &&
                  operation.expected?.size === base?.size &&
                  (!operation.authorize || (await operation.authorize())),
              }
            : cohort
        )
      }
      return !this.onRemoval || (await this.onRemoval(event.file_id, event.path))
    }
    // A replacement may already own the departing name or its new spelling.
    // Finish the old identity without removing the object or excluding its name.
    if (
      this.connectionInfo?.scope.kind === 'folder' &&
      (base ? base.wirePath !== event.path || peers : peers) &&
      caseKey(base?.wirePath ?? event.path) === caseKey(event.path) &&
      !this.onRemoval &&
      !this.onRemovalCohort &&
      !this.authoredDepartures.has(event.path)
    ) {
      const replacementOwnsPath = async (tx: StateStore) => {
        if (!base && (await this.directories?.knows(event.file_id))) return false
        const from = base?.path ?? event.path
        if ([from, event.path].some((path) => this.departureExcluded(path))) return false
        if (from !== event.path && fs.pathKey?.(from) !== fs.pathKey?.(event.path)) return false
        if (from !== event.path && !fs.pathKey) {
          const identity = await fs.fileIdentity?.(from)
          if (!identity || identity !== (await fs.fileIdentity?.(event.path))) return false
        }
        const current = await tx.byFileId(event.file_id)
        if (current && (current.path !== from || current.versionId !== base?.versionId))
          return false
        if (
          await new PendingPullWrites(tx, fs, true, this).refused(event.file_id, [event.path], base)
        )
          return false
        const local = await tx.get(event.path)
        const publishedLocally =
          local &&
          local.fileId !== event.file_id &&
          (await olderPull(tx, { file_id: local.fileId, seq: event.cursor }, local))
        const proof = publishedLocally ? undefined : await peers?.lookup({ path: event.path })
        const replacement =
          publishedLocally ||
          (proof?.status === 'published' &&
            proof.generation === row.generation &&
            proof.seq > event.cursor &&
            proof.entry.fileId !== event.file_id &&
            proof.entry.wirePath === event.path &&
            proof.observed?.path === event.path)
        return (
          planRecovery({
            evidence: 'committed',
            scope: 'included',
            head: 'sequenced removal',
            source: { kind: 'absent' },
            target: { kind: 'present', ownership: replacement ? 'independent' : 'unverified' },
          }) === 'preserve'
        )
      }
      if (await replacementOwnsPath(state))
        return async (tx: StateStore) => {
          signal?.throwIfAborted()
          if (!(await replacementOwnsPath(tx))) return false
          if (base) {
            if ((await tx.byFileId(base.fileId)) !== null) await tx.delete(base.path)
            await commitRemoval(tx, base, fs)
          }
          await writeDepartureMark(tx, DEPARTURE_MARK, event.path, false)
          afterStateCommit(tx, () => this.departed.delete(event.path))
          return true
        }
    }
    if (peers && !this.authoredDepartures.has(event.path)) {
      const completedByPeer = async (tx: StateStore) => {
        if (
          [event.path, base?.path, base?.wirePath].some(
            (path) => path !== undefined && this.departureExcluded(path)
          )
        )
          return null
        if (
          await new PendingPullWrites(tx, fs, true, this).refused(event.file_id, [event.path], base)
        )
          return null
        const proof = await peers.lookup({ fileId: event.file_id })
        const current = await tx.byFileId(event.file_id)
        if (
          proof.status !== 'removed' ||
          proof.generation !== row.generation ||
          proof.fileId !== event.file_id
        )
          return null
        // An interrupted replacement may have no ledger row here even
        // though the peer installed and captured it before this departure.
        if (!base)
          return !current &&
            proof.seq === event.cursor &&
            proof.wirePath === event.path &&
            (await fs.stat(proof.path)) === null
            ? { proof, current }
            : null
        // A prior peer capture can account for the missing object while this
        // ledger still carries the old baseline. Only acknowledge membership.
        if (proof.seq < event.cursor) {
          const absent = { kind: 'absent' } as const
          const source = (await fs.stat(base.path))
            ? ({ kind: 'present', ownership: 'unverified' } as const)
            : absent
          if (
            planRecovery({
              evidence: (await olderPull(tx, { file_id: base.fileId, seq: proof.seq }, current))
                ? 'stale peer'
                : 'committed',
              scope: 'included',
              head: 'sequenced removal',
              source,
              target: absent,
            }) !== 'cleanup'
          )
            return null
        }
        // The peer may have adopted the move before this connection recorded
        // the departure. The sequenced proof then names the event's path,
        // while this ledger still describes the old, now absent source.
        if (
          (proof.path !== base.path || proof.wirePath !== base.wirePath) &&
          (proof.seq < event.cursor ||
            proof.wirePath !== event.path ||
            (await fs.stat(proof.path)) !== null)
        )
          return null
        if (
          (proof.path !== base.path || proof.wirePath !== base.wirePath) &&
          (await fs.stat(base.path)) !== null
        ) {
          const replacement = await peers.lookup({ path: base.path })
          if (
            replacement.status !== 'published' ||
            replacement.generation !== row.generation ||
            replacement.seq <= proof.seq ||
            replacement.entry.fileId === event.file_id ||
            replacement.entry.path !== base.path ||
            replacement.observed?.path !== base.path
          )
            return null
        }
        // This ledger may also have adopted the move after capture. The
        // peer must name that exact version and departure before we retire it.
        if (
          current &&
          (current.path !== base.path || current.versionId !== base.versionId) &&
          !(
            proof.seq === event.cursor &&
            current.path === proof.path &&
            current.wirePath === proof.wirePath &&
            proof.versionId === `departure:${current.versionId}` &&
            (await fs.stat(current.path)) === null
          )
        )
          return null
        return { proof, current }
      }
      const completed = await completedByPeer(state)
      if (completed) {
        if (!(await handleHost(true))) return false as const
        return async (tx: StateStore) => {
          signal?.throwIfAborted()
          const confirmed = await completedByPeer(tx)
          if (!confirmed || confirmed.proof.revision !== completed.proof.revision) return false
          if (confirmed.current) await tx.delete(confirmed.current.path)
          if (base) await commitRemoval(tx, base, fs)
          await writeDepartureMark(tx, DEPARTURE_MARK, event.path, true)
          afterStateCommit(tx, () => {
            this.departed.add(event.path)
            this.files.delete(event.path)
          })
          return true
        }
      }
    }
    // Standalone departure dispatch also replays after crashes, outside Cycle.
    // Reconcile its previous reversible capture before acquiring a fresh owner.
    if (base && !this.departureCohort?.owner(base))
      await recoverRemovals(fs, state, { signal, peerPublications: peers }, base.path)
    // Membership changes even when exclusion/retention blocks local cleanup.
    // Keep the owned obligation; this mark cannot acknowledge its effects.
    if (!this.departed.has(event.path)) {
      await commitAppliedSettlement(
        state,
        async () => ({ reached: await state.getCursor(), firstUnresolved: null }),
        async (tx) => {
          await writeDepartureMark(tx, DEPARTURE_MARK, event.path, true)
          signal?.throwIfAborted()
          afterStateCommit(tx, () => this.departed.add(event.path))
        }
      )
    }
    const uninstalledClaim = async (tx: StateStore) => {
      if (
        base ||
        this.onRemoval ||
        this.onRemovalCohort ||
        this.authoredDepartures.has(event.path) ||
        this.departureExcluded(event.path)
      )
        return null
      const record = await reconciliationById(tx, event.file_id)
      const path = record?.paths.find((name) => name.normalize('NFC') === event.path)
      if (
        !path ||
        !record?.uninstalledCreate ||
        record.baseline !== null ||
        record.generation !== row.generation
      )
        return null
      return record
    }
    const recreatedUninstalled = async (tx: StateStore) => {
      const record = await uninstalledClaim(tx)
      if (!record || (await fs.stat(event.path)) === null) return null
      if (record.incoming) {
        const observed = await freshFingerprintFile(fs, event.path, sha256, signal)
        if (observed.sha === record.incoming.sha && observed.size === record.incoming.size)
          return null
      }
      return planRecovery({
        evidence: 'pending',
        scope: 'included',
        head: 'sequenced removal',
        source: { kind: 'absent' },
        target: { kind: 'present', ownership: 'independent' },
      }) === 'preserve'
        ? record
        : null
    }
    const recreatedAfterCapture = async (tx: StateStore) =>
      this.connectionInfo?.scope.kind === 'folder' &&
      (base
        ? !this.onRemoval && !this.onRemovalCohort && event.path === base.wirePath
        : (await tx.getMeta?.(pullHistoryKey(event.file_id))) != null) &&
      (await replacesCapturedRemoval(fs, base?.path ?? event.path, base ?? undefined))
    const uninstalled =
      this.connectionInfo?.scope.kind === 'folder' ? await recreatedUninstalled(state) : null
    let previousContent: ReturnType<typeof previousDepartureContent> | undefined
    const readPrevious = () => (previousContent ??= previousDepartureContent(state, row))
    const alreadyRecreated = uninstalled !== null || (await recreatedAfterCapture(state))
    const previous =
      !alreadyRecreated &&
      base &&
      peers?.lookupInstallationHistory &&
      this.connectionInfo?.scope.kind === 'folder' &&
      !this.authoredDepartures.has(event.path) &&
      !this.onRemoval &&
      !this.onRemovalCohort &&
      !this.departureExcluded(event.path) &&
      base.wirePath === event.path
        ? await readPrevious()
        : null
    const recreatedAfterInstallation = async (proof: typeof previous) => {
      if (!base || !proof || proof.version_id === base.versionId) return false
      const installation = await peers?.lookupInstallationHistory?.(base.fileId)
      const baseline =
        installation?.generation === row.generation &&
        installation.entry.versionId === proof.version_id &&
        installation.entry.path === base.path &&
        installation.seq < event.cursor
          ? installation.entry
          : installation === undefined
            ? proof
            : null
      if (!baseline || !(await fs.stat(base.path))) return false
      const observed = await freshFingerprintFile(fs, base.path, sha256, signal)
      return observed.sha !== baseline.sha || observed.size !== baseline.size
    }
    const installedReplacement = await recreatedAfterInstallation(previous)
    const recreated = alreadyRecreated || installedReplacement
    const changedDepartureObject = async () => {
      if (
        !base ||
        row.sourceIdentity == null ||
        base.wirePath !== event.path ||
        this.connectionInfo?.scope.kind !== 'folder' ||
        this.onRemoval ||
        this.onRemovalCohort ||
        this.authoredDepartures.has(event.path)
      )
        return false
      const identity = await fs.fileIdentity?.(base.path)
      if (identity == null || identity === row.sourceIdentity) return false
      const current = await freshFingerprintFile(fs, base.path, sha256, signal)
      return (
        (current.sha !== base.sha || current.size !== base.size) &&
        (await fs.fileIdentity?.(base.path)) === identity
      )
    }
    const replacedAfterObservation = !recreated && (await changedDepartureObject())
    if (
      base?.wirePath === event.path &&
      !recreated &&
      !replacedAfterObservation &&
      sourceIdentity != null &&
      this.connectionInfo?.scope.kind === 'folder' &&
      !this.onRemoval &&
      !this.onRemovalCohort &&
      !this.authoredDepartures.has(event.path)
    ) {
      // An equal-byte recreation can settle as the baseline. Bind capture
      // to the current object only after proving the bytes still match.
      const identity = await fs.fileIdentity?.(base.path)
      if (identity != null && identity !== sourceIdentity) {
        const content = await freshFingerprintFile(fs, base.path, sha256, signal)
        if (content.sha === base.sha && content.size === base.size) sourceIdentity = identity
      }
    }
    const allowed = async (tx: StateStore) => {
      if (base && !recreated && !replacedAfterObservation && sourceIdentity !== undefined) {
        const identity = await fs.fileIdentity?.(base.path)
        if (identity != null && identity !== sourceIdentity) return false
      }
      const current = await tx.byFileId(event.file_id)
      if (
        [event.path, base?.path, base?.wirePath, current?.path, current?.wirePath].some(
          (path) => path !== undefined && this.departureExcluded(path)
        )
      )
        return false
      if (
        await new PendingPullWrites(tx, fs, true, this).refused(event.file_id, [event.path], base)
      )
        return false
      const target = base?.path ?? event.path
      return (
        (!base ||
          recreated ||
          (await peerOwnershipAllowed(peers, tx, [{ path: target }, { fileId: base.fileId }], {
            row: base,
          }))) &&
        replayAuthority(
          event.file_id,
          base,
          current,
          await pathOccupant(fs, tx, target, event.file_id)
        ) &&
        (base === null || current?.path === base.path)
      )
    }
    if (!(await allowed(state))) return false as const
    signal?.throwIfAborted()
    // The manager-approved host contract is an idempotent side effect, not a lock
    // or permission to bypass a hold. False keeps the captured event pending.
    if (!(await handleHost())) return false as const
    signal?.throwIfAborted()
    if (!(await allowed(state))) return false as const
    const retain =
      this.authoredDepartures.has(event.path) ||
      this.onRemoval !== undefined ||
      this.onRemovalCohort !== undefined
    if (await this.directories?.knows(event.file_id)) {
      signal?.throwIfAborted()
      if (!(await this.directories!.departed(event.file_id, retain, event.cursor)))
        return false as const
    }
    const intentKey = `pull-write:${event.file_id}`
    let keepDifferentArrival = false
    if (!base && !retain && !recreated && this.connectionInfo?.scope.kind === 'folder') {
      const claim = await uninstalledClaim(state)
      const raw = claim ? null : await state.getMeta?.(intentKey)
      const pending = raw ? decodePullIntent(raw, event.file_id) : null
      const exactIntent =
        pending?.base === null &&
        pending.from === null &&
        !pending.rollback &&
        !pending.retiring &&
        pending.target === event.path &&
        pending.wirePath === event.path &&
        pending.seq !== undefined &&
        pending.seq < event.cursor &&
        pending.sha !== null &&
        pending.size !== null
          ? pending
          : null
      const incoming = claim?.incoming ?? exactIntent
      const path = event.path
      const stat = incoming ? await fs.stat(path) : null
      const authorize = async () =>
        (claim
          ? (await uninstalledClaim(state))?.revision === claim.revision
          : (await state.getMeta?.(intentKey)) === raw) && (await allowed(state))
      if (incoming?.sha != null && incoming.size != null && !stat)
        await finishRetainedArrival(fs, path, { sha: incoming.sha, size: incoming.size }, authorize)
      if (incoming && stat) {
        const identity = (await fs.fileIdentity?.(path)) ?? undefined
        const content = await freshFingerprintFile(fs, path, sha256, signal)
        if (content.sha !== incoming.sha || content.size !== incoming.size) {
          keepDifferentArrival = true
        } else {
          const retained = await retainRemoval(
            fs,
            {
              path,
              expected: { ...content, identity, mtime: stat.mtime },
              effect: { kind: 'remove' },
              authorize,
            },
            { peerAware: !!peers }
          )
          if (!retained) return false as const
        }
      }
    }
    const recreatedSource = !retain && (await this.recreatedDepartureSource(state, fs, row))
    if (base && !retain && !recreated && !recreatedSource && !replacedAfterObservation) {
      // An unfinished move can leave edits at either name. Its departure
      // must account for both before revoking the placement intent.
      if (this.connectionInfo?.scope.kind === 'folder') {
        const record = await reconciliationById(state, base.fileId)
        const interrupted =
          record?.interruptedMove &&
          record.generation === row.generation &&
          record.baseline?.path === base.path &&
          record.baseline.versionId === base.versionId &&
          record.paths.includes(event.path)
        const separate =
          (fs.pathKey?.(base.path) ?? caseKey(base.wirePath)) !==
          (fs.pathKey?.(event.path) ?? caseKey(event.path))
        const paths = separate ? [base.path, event.path] : [base.path]
        const previous = await readPrevious()
        for (const path of paths) {
          if (path !== base.path && !previous && !interrupted) continue
          const observed = await fs.stat(path)
          if (!observed) continue
          const occupant = await pathOccupant(fs, state, path, base.fileId)
          if (occupant && occupant.fileId !== base.fileId) continue
          const content = await freshFingerprintFile(fs, path, sha256, signal)
          const independent =
            content.sha !== base.sha &&
            ((path === base.path && interrupted) ||
              content.sha !== (previous?.sha ?? (interrupted ? record.incoming?.sha : undefined)))
          if (
            planRecovery({
              evidence: 'pending',
              scope: 'included',
              head: 'sequenced removal',
              source: { kind: 'present', ownership: independent ? 'independent' : 'baseline' },
              target: { kind: 'absent' },
            }) === 'preserve' &&
            !(await moveToCopy(
              this,
              fs,
              { excluded: (path) => this.departureExcluded(path) },
              { path, label: 'local ', content: { ...content, mtime: observed.mtime } },
              undefined,
              async (copy) =>
                (await allowed(state)) &&
                (!interrupted ||
                  (await reconciliationById(state, base.fileId))?.revision === record.revision) &&
                !(await pathOccupant(fs, state, copy, base.fileId)) &&
                (await peerOwnershipAllowed(peers, state, [{ path }, { path: copy }], {
                  row: path === base.path ? base : null,
                }))
            ))
          )
            return false as const
        }
      }

      const recorded = await transact(state, async (tx) => {
        if (!(await allowed(tx))) return false
        await tx.setMeta!(`pull-base:${base.path}`, JSON.stringify({ base }))
        return true
      })
      if (!recorded) return false as const
      signal?.throwIfAborted()
      if (!(await allowed(state))) return false as const
      signal?.throwIfAborted()
      if (
        !(await captureRemoval(
          fs,
          state,
          base,
          () => allowed(state),
          undefined,
          sourceIdentity,
          base,
          signal,
          this.departureCohort,
          peers
        ))
      )
        return false as const
    }
    return async (tx: StateStore) => {
      signal?.throwIfAborted()
      if (!(await allowed(tx))) return false
      if (this.authoredDepartures.has(event.path))
        await writeDepartureMark(tx, AUTHORED_MARK, event.path, false)
      // A prior capture can retire this ledger entry without touching the
      // new object, even if a peer has already published it under a new ID.
      if (uninstalled) {
        if ((await recreatedUninstalled(tx))?.revision !== uninstalled.revision) return false
        await releaseReconciliation(tx, event.file_id, uninstalled.revision)
      } else if (installedReplacement) {
        if (!(await recreatedAfterInstallation(await previousDepartureContent(tx, row))))
          return false
      } else if (recreated && !(await recreatedAfterCapture(tx))) return false
      if (recreatedSource && !(await this.recreatedDepartureSource(tx, fs, row))) return false
      if (replacedAfterObservation && !(await changedDepartureObject())) return false
      // A folder departure without any local ownership evidence cannot
      // reserve the vacated name against an independent local create.
      const untrackedFolderPath =
        base === null &&
        !peers &&
        !retain &&
        this.connectionInfo?.scope.kind === 'folder' &&
        !(await this.directories?.knows(event.file_id)) &&
        !(await reconciliationById(tx, event.file_id)) &&
        (await tx.getMeta?.(pullHistoryKey(event.file_id))) == null &&
        (await tx.getMeta?.(`pull-write:${event.file_id}`)) == null
      const aliasKey = pullDepartureAliasKey(event.file_id)
      const releasedAlias =
        base === null &&
        !retain &&
        this.connectionInfo?.scope.kind === 'folder' &&
        (await tx.getMeta?.(aliasKey)) === JSON.stringify([row.generation, event.path])
      if (releasedAlias) await tx.setMeta?.(aliasKey, null)
      const keepLocal =
        keepDifferentArrival ||
        releasedAlias ||
        untrackedFolderPath ||
        recreated ||
        replacedAfterObservation ||
        (recreatedSource &&
          base !== null &&
          (base.wirePath === event.path ||
            (fs.pathKey !== undefined && fs.pathKey(base.path) === fs.pathKey(event.path))))
      await writeDepartureMark(tx, DEPARTURE_MARK, event.path, !keepLocal)
      if (base) {
        await tx.delete(base.path)
        await commitRemoval(tx, base, fs)
        if (!retain)
          await publishPeerSettlement(
            peers,
            tx,
            base,
            {
              version_id: `departure:${base.versionId}`,
              seq: event.cursor,
            },
            { status: 'removed' }
          )
      }
      afterStateCommit(tx, () => {
        this.authoredDepartures.delete(event.path)
        if (keepLocal) this.departed.delete(event.path)
        else this.departed.add(event.path)
        this.files.delete(event.path)
      })
      return true
    }
  }
  directoryRefusals() {
    return this.directories?.refusals() ?? []
  }
  pathRefusal(path: string) {
    return this.directories?.refusalFor(path)
  }
  async retryRefusedDirectories(paths?: readonly string[]) {
    await this.directories?.loadRefusals(true, paths)
  }
  finishPull() {
    return this.directories?.finishPull() ?? Promise.resolve()
  }
  /** Replayable host side effect, called only after durable capture. True acknowledges
   * host handling and retains its local copy; false leaves the obligation pending.
   * Must be idempotent. Neither result overrides directory or ownership gates. */
  onRemoval?: (fileId: string, path: string) => Promise<boolean>
  /** Additive native-host opt-in. Use cohort.retain for this row's observed
   * base, keeping the same before/after authority checks. The dispatcher owns
   * close; the exact core ledger decision commits each successful capture.
   * Older onRemoval callbacks retain their original serialized behavior. */
  onRemovalCohort?: (row: DepartureObligation, cohort: RemovalCohort) => Promise<boolean>
  async commitRaw(ops: CommitOp[], key: string): Promise<CommitOutcome> {
    // Record before the request, so losing its response cannot delete the author's local
    // note when the accepted group departure is pulled after journal replay/restart.
    if (this.connectionInfo?.scope.kind === 'group' && this.ports) {
      const authored = new Set<string>()
      for (const op of ops)
        if (op.op === 'modify') {
          const item = [...this.files.values()].find((file) => file.file_id === op.file_id)
          if (item && !this.localGroupPaths.has(item.path)) authored.add(item.path)
        }
      if (authored.size)
        await transact(this.ports.state, async (tx) => {
          for (const path of authored) await writeDepartureMark(tx, AUTHORED_MARK, path, true)
          afterStateCommit(tx, () => {
            for (const path of authored) this.authoredDepartures.add(path)
          })
        })
    }
    const { body, replayed } = await this.sendCommit(ops, key)
    return {
      body: { head_seq: body.cursor, results: body.results },
      replayed,
    }
  }
  private async sendCommit(
    ops: CommitOp[],
    key: string
  ): Promise<{ body: V2CommitResponse; replayed: boolean }> {
    const assets =
      this.connectionInfo?.scope.kind === 'group'
        ? ops.filter((op) => op.op === 'create' && this.restoreAssets.has(op.path))
        : []
    if (assets.length === 0) {
      const response = await this.http.send('POST', '/v2/commit', {
        json: { ops },
        capabilities: [V2_CONFLICT_OUTCOME_CAPABILITY],
        ...idempotency(key),
      })
      return {
        body: await this.http.decode(V2CommitResponseSchema, response, 'POST', '/v2/commit'),
        replayed: response.headers.get('idempotent-replayed') === 'true',
      }
    }
    // These paths were already shared under this connection, rather than discovered private
    // attachments. Re-establish their publication explicitly in the restored namespace.
    const regular = ops.filter((op) => !assets.includes(op))
    const results = new Map<CommitOp, CommitOpResult>()
    let cursor = 0
    let replayed = false
    if (regular.length) {
      try {
        const sent = await this.sendCommit(regular, `${key}:files`)
        cursor = sent.body.cursor
        replayed = sent.replayed
        regular.forEach((op, i) => results.set(op, sent.body.results[i]!))
      } catch (error) {
        if (!isFinalForBatch(error)) throw error
        for (const op of regular)
          results.set(op, { status: 'rejected', code: error.code, message: error.message })
      }
    }
    for (const [index, op] of assets.entries()) {
      if (op.op !== 'create') continue
      try {
        const response = await this.http.send('POST', '/v2/group-assets', {
          json: { path: op.path, sha: op.sha, size: op.size, mtime: op.mtime },
          capabilities: [V2_CONFLICT_OUTCOME_CAPABILITY],
          ...idempotency(`${key}:asset:${index}`),
        })
        const body = await this.http.decode(
          V2CommitResponseSchema,
          response,
          'POST',
          '/v2/group-assets'
        )
        cursor = Math.max(cursor, body.cursor)
        replayed ||= response.headers.get('idempotent-replayed') === 'true'
        results.set(op, body.results[0]!)
      } catch (error) {
        if (!isFinalForBatch(error)) throw error
        results.set(op, { status: 'rejected', code: error.code, message: error.message })
      }
    }
    return { body: { cursor, results: ops.map((op) => results.get(op)!) }, replayed }
  }
  async commit(ops: CommitOp[], key: string) {
    return (await this.commitRaw(ops, key)).body
  }
  // The server checks token/scope entitlement before consulting its shared store.
  async hasBlob(sha: string, signal?: AbortSignal) {
    return (await this.http.send('HEAD', `/v2/uploads/${sha}`, { signal }, [404])).status === 200
  }
  async getBlob(sha: string, signal?: AbortSignal): Promise<Uint8Array> {
    let file = this.byteSources.get(sha)
    if (!file) {
      let cursor: string | null = null
      for (;;) {
        let page
        try {
          page = await this.manifest(cursor, undefined, signal)
        } catch (error) {
          if (cursor === null || !expiredManifestCursor(error)) throw error
          signal?.throwIfAborted()
          cursor = null
          continue
        }
        cursor = page.next
        if (cursor === null) break
      }
      file = this.byteSources.get(sha)
    }
    if (!file) throw new AbeleError('not_found', 'no authorized file version for these bytes')
    return this.versionBytes(file.file_id, file.version_id, signal)
  }
  versionBytes(fileId: string, versionId: string, signal?: AbortSignal) {
    return this.http.bytes('GET', `/v2/files/${encodeURIComponent(fileId)}/content`, {
      query: { version_id: versionId },
      signal,
    })
  }
  async openVersion(
    fileId: string,
    versionId: string,
    expected: import('./streaming.js').ContentIdentity,
    signal?: AbortSignal
  ) {
    return this.http.openDownload(`/v2/files/${encodeURIComponent(fileId)}/content`, expected, {
      query: { version_id: versionId },
      ...(signal === undefined ? {} : { signal }),
    })
  }
  async putBlob(sha: string, bytes: Uint8Array, signal?: AbortSignal) {
    signal?.throwIfAborted()
    if (await this.hasBlob(sha, signal)) {
      if ((await sha256(bytes)) !== sha)
        throw new AbeleError('hash_mismatch', 'source content changed')
      return
    }
    const path = `/v2/uploads/${sha}`
    if (bytes.length <= this.http.simpleUploadBytes) {
      await this.http.send('PUT', path, { bytes, signal })
      return
    }
    await this.multipart(sha, signal, async () => {
      const upload = await this.http.json(UploadBeginResponseSchema, 'POST', path + '/begin', {
        json: { size: bytes.length },
        signal,
      })
      const parts = Math.ceil(bytes.length / upload.part_size)
      if (parts !== upload.parts) throw new EngineError('protocol', 'invalid multipart layout')
      const base = `${path}/${encodeURIComponent(upload.upload_id)}`
      for (let part = 0; part < parts; part++) {
        signal?.throwIfAborted()
        if (!(upload.received ?? []).includes(part))
          await this.http.send('PUT', `${base}/${part}`, {
            signal,
            bytes: bytes.subarray(
              part * upload.part_size,
              Math.min((part + 1) * upload.part_size, bytes.length)
            ),
          })
      }
      signal?.throwIfAborted()
      await this.http.send('POST', base + '/complete', { signal })
    })
  }
  /** A swept session is a normal restart, never a reason to resend a completed blob. */
  private async multipart(
    sha: string,
    signal: AbortSignal | undefined,
    run: () => Promise<void>
  ): Promise<void> {
    for (let retry = 0; ; retry++) {
      signal?.throwIfAborted()
      try {
        await run()
        return
      } catch (error) {
        signal?.throwIfAborted()
        if (!(error instanceof AbeleError && error.code === 'not_found') || retry >= 2) throw error
        if (await this.hasBlob(sha, signal)) return
      }
    }
  }
  /** Owns source until both passes and the server acknowledgement finish. */
  async putBlobSource(
    expected: ContentIdentity,
    source: ChunkSource,
    signal?: AbortSignal,
    maxChunkBytes = MAX_CHUNK_BYTES
  ): Promise<void> {
    const digest = (hash: ReturnType<typeof incrementalSha256.create>) =>
      Array.from(hash.digest(), (byte) => byte.toString(16).padStart(2, '0')).join('')
    const read = async (offset: number, length: number) => {
      signal?.throwIfAborted()
      const bytes = await source.read(offset, length, signal)
      signal?.throwIfAborted()
      if (bytes.length !== length || bytes.buffer.byteLength > MAX_CHUNK_BYTES)
        throw new EngineError('protocol', 'invalid source chunk length')
      return bytes
    }
    try {
      if (
        !Number.isSafeInteger(maxChunkBytes) ||
        maxChunkBytes < 1 ||
        maxChunkBytes > MAX_CHUNK_BYTES
      )
        throw new EngineError('protocol', 'invalid upload chunk size')
      if (!Number.isSafeInteger(source.size) || source.size < 0 || source.size !== expected.size)
        throw new AbeleError('hash_mismatch', 'source size changed')
      const first = incrementalSha256.create()
      for (let offset = 0; offset < source.size; offset += maxChunkBytes)
        first.update(await read(offset, Math.min(maxChunkBytes, source.size - offset)))
      if (digest(first) !== expected.sha)
        throw new AbeleError('hash_mismatch', 'source content changed')
      await source.assertUnchanged()
      signal?.throwIfAborted()
      if (await this.hasBlob(expected.sha, signal)) {
        await source.assertUnchanged()
        return
      }
      const path = `/v2/uploads/${expected.sha}`
      if (expected.size <= Math.min(maxChunkBytes, this.http.simpleUploadBytes)) {
        const bytes = expected.size === 0 ? new Uint8Array() : await read(0, expected.size)
        if ((await sha256(bytes)) !== expected.sha)
          throw new AbeleError('hash_mismatch', 'source changed during upload')
        await source.assertUnchanged()
        signal?.throwIfAborted()
        await this.http.sendChunk('PUT', path, bytes, signal)
        await source.assertUnchanged()
        return
      }
      await this.multipart(expected.sha, signal, async () => {
        const upload = await this.http.json(UploadBeginResponseSchema, 'POST', path + '/begin', {
          json: { size: expected.size, max_part_bytes: maxChunkBytes },
          ...(signal === undefined ? {} : { signal }),
        })
        const parts = Math.ceil(source.size / upload.part_size)
        if (
          upload.part_size > maxChunkBytes ||
          parts !== upload.parts ||
          (upload.received ?? []).some((part) => part < 0 || part >= parts)
        )
          throw new EngineError('protocol', 'invalid bounded multipart layout')
        const second = incrementalSha256.create()
        const base = `${path}/${encodeURIComponent(upload.upload_id)}`
        const received = new Set(upload.received ?? [])
        for (let part = 0; part < parts; part++) {
          const offset = part * upload.part_size
          const bytes = await read(offset, Math.min(upload.part_size, source.size - offset))
          second.update(bytes)
          if (!received.has(part)) {
            for (let attempt = 0; ; attempt++) {
              try {
                await this.http.sendChunk('PUT', `${base}/${part}`, bytes, signal)
                break
              } catch (error) {
                signal?.throwIfAborted()
                if (!(error instanceof EngineError && error.code === 'offline') || attempt >= 2)
                  throw error
                if (await this.hasBlob(expected.sha, signal)) {
                  await source.assertUnchanged()
                  return
                }
                const resumed = await this.http.json(
                  UploadBeginResponseSchema,
                  'POST',
                  path + '/begin',
                  {
                    json: { size: expected.size, max_part_bytes: maxChunkBytes },
                    signal,
                  }
                )
                if (resumed.upload_id !== upload.upload_id)
                  throw new AbeleError('not_found', 'upload session was replaced')
                if (
                  resumed.part_size !== upload.part_size ||
                  resumed.parts !== parts ||
                  (resumed.received ?? []).some((part) => part < 0 || part >= parts)
                )
                  throw new EngineError('protocol', 'upload changed during part recovery')
                for (const accepted of resumed.received ?? []) received.add(accepted)
                if (received.has(part)) break
              }
            }
          }
        }
        if (digest(second) !== expected.sha)
          throw new AbeleError('hash_mismatch', 'source changed during upload')
        await source.assertUnchanged()
        signal?.throwIfAborted()
        await this.http.send('POST', base + '/complete', signal === undefined ? {} : { signal })
      })
      // A recovered session can finish via HEAD before the second pass ends.
      // The source must still match the identity verified before admission.
      await source.assertUnchanged()
    } finally {
      await source.close()
    }
  }
  async versions(fileId: string, query: VersionsQuery = {}): Promise<VersionInfo[]> {
    return this.http.json(
      z.array(VersionInfoSchema),
      'GET',
      `/v2/files/${encodeURIComponent(fileId)}/history`,
      {
        query: { limit: query.limit, before: query.before },
      }
    )
  }
  async trash(prefix?: string): Promise<TrashItem[]> {
    return this.http.json(z.array(TrashItemSchema), 'GET', '/v2/trash', {
      query: { path_prefix: prefix },
    })
  }
  async head(fileId: string): Promise<ManifestItem> {
    const head = await this.http.json(
      ManifestItemSchema,
      'GET',
      `/v2/files/${encodeURIComponent(fileId)}/head`,
      {
        headers: { [EXTERNAL_FILES_VERSION_HEADER]: '1', 'cache-control': 'no-store' },
      }
    )
    if (head.file_id !== fileId) throw new EngineError('protocol', 'head identity mismatch')
    return head
  }
  externalFilesCapabilities() {
    return negotiateExternalFiles(
      () => this.http.json(z.unknown(), 'GET', '/v2/external-files/capabilities'),
      'token'
    )
  }
  async verifyExternalFile(fileId: string, input: ExternalVerifyRequest) {
    const expected = ExternalVerifyRequestSchema.parse(input)
    const support = await this.externalFilesCapabilities()
    if (expected.size > support.max_file_size)
      throw new AbeleError('too_large', 'external verification size bound reached')
    const response = await this.http.json(
      ExternalVerifyResponseSchema,
      'POST',
      `/v2/files/${encodeURIComponent(fileId)}/external/verify`,
      {
        json: expected,
        headers: { [EXTERNAL_FILES_VERSION_HEADER]: '1', 'cache-control': 'no-store' },
      }
    )
    return checkedExternalVerification(fileId, expected, response)
  }
  async restore(
    fileId: string,
    versionId: string,
    key = crypto.randomUUID()
  ): Promise<CommitOpResult> {
    return this.http.json(
      CommitOpResultSchema,
      'POST',
      `/v2/files/${encodeURIComponent(fileId)}/restore`,
      {
        json: { version_id: versionId },
        ...idempotency(key),
      }
    )
  }
  async restoreDeleted(fileId: string, key = crypto.randomUUID()): Promise<CommitOpResult> {
    return this.http.json(
      CommitOpResultSchema,
      'POST',
      `/v2/files/${encodeURIComponent(fileId)}/restore`,
      {
        json: { deleted: true },
        ...idempotency(key),
      }
    )
  }
  async restoreDeletedMany(
    fileIds: string[],
    key = crypto.randomUUID()
  ): Promise<CommitOpResult[]> {
    const results: CommitOpResult[] = []
    for (let at = 0, batch = 0; at < fileIds.length; at += TRASH_RESTORE_MAX, batch++) {
      const response = await this.http.json(V2CommitResponseSchema, 'POST', '/v2/trash/restore', {
        json: { file_ids: fileIds.slice(at, at + TRASH_RESTORE_MAX) },
        ...idempotency(key === undefined ? undefined : `${key}:${batch}`),
      })
      results.push(...response.results)
    }
    return results
  }
  subscribe(onSeq: (seq: number) => void, onClose: (reason: string) => void) {
    const Socket = this.http.socketClass()
    const socket = new Socket(this.http.socketUrl('/v2/events'))
    socket.addEventListener('open', () =>
      socket.send(
        JSON.stringify({
          token: this.token.key,
          ...(this.item === undefined ? {} : { item: this.item }),
        })
      )
    )
    socket.addEventListener('message', (event) => {
      let raw: unknown
      try {
        raw = JSON.parse(String(event.data))
      } catch {
        return
      }
      const frame = V2EventSchema.safeParse(raw)
      if (!frame.success) return
      if (frame.data.type === 'changes') onSeq(frame.data.cursor)
      else onClose(frame.data.status)
    })
    socket.addEventListener('close', () => onClose('event stream closed'))
    socket.addEventListener('error', () => onClose('event stream failed'))
    return () => socket.close()
  }
}
import { ScanWork, scanScheduling } from './scanWork.js'
