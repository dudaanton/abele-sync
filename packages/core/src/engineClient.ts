import type {
  CommitOp,
  CommitOpResult,
  CommitResponse,
  ChangesResponse,
  ManifestResponse,
  VersionInfo,
  VaultState,
} from '@abele/sync-protocol'
import type { FileSystem } from './fs.js'
import type { StateStore } from './state.js'
import type { ChunkSource, ContentIdentity } from './streaming.js'
import type {
  DepartureEvent,
  DepartureHeadEvidence,
  DepartureObligation,
  MembershipEvent,
} from './departureSettlement.js'

export interface CommitOutcome {
  body: CommitResponse
  replayed: boolean
}
export interface VersionsQuery {
  limit?: number
  before?: number
}

/** Portable transport consumed by the retained scanner/pull/push/journal engine.
 * Neither an account client nor an authority-selecting adapter. */
export interface EngineClient {
  openVersion?(
    fileId: string,
    versionId: string,
    expected: ContentIdentity,
    signal?: AbortSignal
  ): Promise<ChunkSource>
  putBlobSource?(
    expected: ContentIdentity,
    source: ChunkSource,
    signal?: AbortSignal,
    maxChunkBytes?: number
  ): Promise<void>
  state(): Promise<VaultState>
  manifest(
    cursor: string | null,
    limit?: number,
    signal?: AbortSignal,
    pulse?: () => void,
    options?: { skipDirectoryEffects?: boolean }
  ): Promise<ManifestResponse & { membershipPaths?: string[] }>
  /** Restore transport membership/content lookup caches from a durable manifest snapshot. */
  rememberManifest?(
    items: readonly import('@abele/sync-protocol').ManifestItem[]
  ): void | Promise<void>
  /** Publish snapshot membership under the owning checkpoint transaction, including replay. */
  publishManifestMembership?(
    state: StateStore,
    items: readonly import('@abele/sync-protocol').ManifestItem[]
  ): Promise<void>
  changes(
    since: number,
    limit?: number,
    signal?: AbortSignal
  ): Promise<
    ChangesResponse & {
      departures?: DepartureEvent[]
      memberships?: MembershipEvent[]
    }
  >
  settleDeparture?(
    obligation: DepartureObligation,
    signal?: AbortSignal,
    evidence?: DepartureHeadEvidence
  ): Promise<false | ((tx: StateStore) => Promise<boolean>)>
  prepareDepartureHead?(
    obligation: DepartureObligation,
    signal?: AbortSignal
  ): Promise<DepartureHeadEvidence | undefined>
  /** Optional bounded retention preparation; close after independent settlements. */
  prepareDepartureCohort?(
    obligations: readonly DepartureObligation[],
    signal?: AbortSignal
  ): Promise<{ close(): Promise<void> } | undefined>
  commitRaw(ops: CommitOp[], key: string): Promise<CommitOutcome>
  commit(ops: CommitOp[], key: string): Promise<CommitResponse>
  /** Both upload methods perform an authoritative existence check before sending bytes. */
  readonly checksBlobBeforeUpload?: true
  hasBlob(sha: string): Promise<boolean>
  getBlob(sha: string, signal?: AbortSignal): Promise<Uint8Array>
  putBlob(sha: string, bytes: Uint8Array, signal?: AbortSignal): Promise<void>
  versions(fileId: string, query?: VersionsQuery): Promise<VersionInfo[]>
  versionBytes(fileId: string, versionId: string, signal?: AbortSignal): Promise<Uint8Array>
  restore(fileId: string, versionId: string, key?: string): Promise<CommitOpResult>
  restoreDeleted(fileId: string, key?: string): Promise<CommitOpResult>
  restoreDeletedMany(fileIds: string[], key?: string): Promise<CommitOpResult[]>
  subscribe(onSeq: (seq: number) => void, onClose: (why: string) => void): () => void
  /** Read decoding may apply durable directory effects or change connection membership. */
  readonly readEffects?: true
  /** Report oversized local files as upload refusals instead of excluding them silently.
   * Remote files above the server limit remain excluded from pulls. */
  readonly reportSizeRefusals?: true
  includes?(path: string): boolean
  /** Fetch the connection state before entering the shared recovery turn. */
  prepareConnection?(signal?: AbortSignal): Promise<void>
  prepare?(
    fs: FileSystem,
    state: StateStore,
    excludeDirectory?: (path: string) => boolean,
    signal?: AbortSignal,
    deferLocalScan?: boolean,
    peerPublications?: import('./peerPublications.js').PeerPublications,
    connectionPrepared?: boolean
  ): Promise<void>
  scanLocal?(fs: FileSystem, signal?: AbortSignal, changed?: ReadonlySet<string>): Promise<void>
  /** Send this ledger's own folder operation again if its answer was lost. */
  settleDirectory?(): Promise<void>
  /** Publish folder changes. Answers the ids of the files that went with a folder deleted here:
   * their deletes are the folder's, and it follows them on the next call. */
  syncDirectories?(): Promise<ReadonlySet<string> | undefined>
  /** Sequence numbers proved by directory transaction receipts in this live client. */
  locallyPublishedDirectorySeqs?(): ReadonlySet<number>
  finishPull?(): Promise<void>
  /** Durable per-directory refusals suppress requests for the entire subtree until
   * an explicit rescan, disappearance, remote satisfaction, or generation reset. */
  directoryRefusals?(): readonly import('./v2Directories.js').DirectoryRefusal[]
  /** Load durable placement barriers for a standalone decision, without syncing. */
  loadPathRefusals?(fs: FileSystem, state: StateStore): Promise<void>
  pathRefusal?(path: string): import('./pusher.js').Refusal | undefined
  /** Clear refusals after prepare and a durable manifest rewind. Engine rescan orders this. */
  retryRefusedDirectories?(paths?: readonly string[]): Promise<void>
}
