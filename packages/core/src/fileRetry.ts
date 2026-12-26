import { ScanWork, scanScheduling } from './scanWork.js'
import { AbeleError } from '@abele/sync-protocol'
import { HostPathAdmissionError } from './pathAdmission.js'
import type { FileSystem } from './fs.js'
import type { StateStore } from './state.js'
import { isFinalForBatch } from './commitErrors.js'
import { COPY_MOVE_PREFIX } from './conflictCopy.js'
import { afterStateCommit, transact } from './stateTransaction.js'

export type RetryPhase = 'pull' | 'push' | 'scan' | 'recovery' | 'departure'
export interface WaitingFile {
  /** Exact durable incoming identity, when this row represents a placement refusal. */
  fileId?: string
  versionId?: string
  seq?: number
  path: string
  phase: RetryPhase
  attempts: number
  nextAt: number
  reason: string
  quarantined: boolean
  local?: boolean
  /** Durable recovery obligation; scheduling alone is never an owner. */
  owner?: string
  attempt?: string
  /** The server will not take these bytes whatever else changes; only a new cap or an edit helps. */
  final?: boolean
}
/** Bind backoff to an immutable outgoing intent, not future files at its pathname. */
export const retryAttempt = (op: object): string => JSON.stringify(op, Object.keys(op).sort())
const PREFIX = 'file-retry:'
const key = (path: string) => PREFIX + encodeURIComponent(path)

/** Only filesystem-port errors are tagged: a database or network failure must
 * never be mistaken for a failure confined to a file. */
export class FileOperationError extends Error {
  constructor(
    readonly path: string,
    cause: unknown
  ) {
    super(cause instanceof Error ? cause.message : String(cause), { cause })
  }
}
export function isFileFailure(error: unknown): boolean {
  return (
    error instanceof FileOperationError || (error instanceof AbeleError && isFinalForBatch(error))
  )
}

/** Scheduling metadata only. PullHolds/refusals retain incoming obligations and
 * the journal retains uncertain commits; this table never advances a cursor. */
export class FileRetries {
  private rows = new Map<string, WaitingFile>()
  private readonly askedAgain = new Set<string>()
  /** By file, the two names of a conflict copy whose making is not settled (`conflictCopy.ts`). */
  private readonly copies = new Map<string, readonly string[]>()
  /** Names this run of the engine, to tell what an earlier one filed. */
  readonly run = crypto.randomUUID()
  constructor(
    private readonly state: StateStore,
    readonly now: () => number,
    private readonly log: (line: string) => void
  ) {}
  /**
   * Leave both names of a file on its way to a conflict copy alone, in every phase, until
   * `releaseCopy`. No retry the person asks for ends this, as it would end a wait.
   */
  holdCopy(fileId: string, names: readonly string[]): void {
    this.copies.set(fileId, names)
  }
  releaseCopy(fileId: string): void {
    this.copies.delete(fileId)
  }
  releaseCopies(): void {
    this.copies.clear()
  }
  /** Whether the file, by its id, is on its way to a conflict copy. */
  copying(fileId: string): boolean {
    return this.copies.has(fileId)
  }
  /** The wire paths held for conflict copies under way. */
  heldForCopies(): Set<string> {
    return new Set([...this.copies.values()].flat())
  }
  private heldForCopy(path: string): boolean {
    for (const names of this.copies.values()) if (names.includes(path)) return true
    return false
  }
  async load(): Promise<void> {
    const work = new ScanWork(scanScheduling(this.state))
    const rows = new Map<string, WaitingFile>()
    for (const name of (await this.state.metadataKeys?.(PREFIX)) ?? []) {
      const checkpoint = work.step()
      if (checkpoint) await checkpoint
      const raw = await this.state.getMeta?.(name)
      if (raw !== null && raw !== undefined) {
        let row: WaitingFile
        try {
          row = JSON.parse(raw) as WaitingFile
          if (
            !row ||
            typeof row.path !== 'string' ||
            (row.owner !== undefined && typeof row.owner !== 'string') ||
            key(row.path) !== name ||
            !['pull', 'push', 'scan', 'recovery', 'departure'].includes(row.phase) ||
            !Number.isSafeInteger(row.attempts) ||
            row.attempts < 1 ||
            !Number.isFinite(row.nextAt) ||
            typeof row.quarantined !== 'boolean' ||
            typeof row.reason !== 'string'
          )
            throw new Error('invalid file retry record')
        } catch {
          // Parse/shape only: store reads above must still propagate I/O failures.
          let path = name
          try {
            path = decodeURIComponent(name.slice(PREFIX.length))
          } catch {
            /* keep the record id */
          }
          row = {
            path,
            phase: 'recovery',
            attempts: 1,
            nextAt: 0,
            reason: `invalid retry metadata: ${name}`,
            quarantined: true,
          }
        }
        rows.set(row.path, row)
      }
    }
    const owners =
      (await work.collect(rows.values(), (row) => row.phase === 'recovery')).length > 0
        ? await this.recoveryOwners()
        : new Map<string, string>()
    for (const row of rows.values()) {
      const checkpoint = work.step()
      if (checkpoint) await checkpoint
      if (row.phase !== 'recovery' || row.reason.startsWith('invalid retry metadata: ')) continue
      const owner = row.owner ?? owners.get(row.path)
      if (!owner || !owners.has(owner)) {
        await this.state.setMeta?.(key(row.path), null)
        rows.delete(row.path)
      } else row.owner = owner
    }
    this.rows = rows
  }
  private async recoveryOwners(): Promise<Map<string, string>> {
    const owners = new Map<string, string>()
    const work = new ScanWork({ yieldTask: scanScheduling(this.state).yieldTask })
    for (const prefix of ['push-receipt:', 'pull-write:', 'pull-evict:', COPY_MOVE_PREFIX]) {
      for (const name of (await this.state.metadataKeys?.(prefix)) ?? []) {
        const checkpoint = work.step()
        if (checkpoint) await checkpoint
        const raw = await this.state.getMeta?.(name)
        if (raw == null) continue
        owners.set(name, name)
        let value
        try {
          value = JSON.parse(raw)
        } catch {
          /* damaged records still own their review */
        }
        for (const path of [value?.path, value?.wirePath, value?.base?.wirePath])
          if (typeof path === 'string') owners.set(path, name)
        if (prefix !== 'push-receipt:') {
          const entry = await this.state.byFileId(name.slice(prefix.length))
          if (entry) owners.set(entry.wirePath, name)
        }
      }
    }
    return owners
  }
  list(): WaitingFile[]
  list(work: ScanWork): Promise<WaitingFile[]>
  list(work?: ScanWork): WaitingFile[] | Promise<WaitingFile[]> {
    return work
      ? work.map(this.rows.values(), (row) => ({ ...row }))
      : [...this.rows.values()].map((row) => ({ ...row }))
  }
  /** Server refusals are conditional on the policy and membership we observed.
   * A changed policy/head is new evidence, not another attempt against the same
   * failure. Local I/O and recovery backoff must survive these changes. */
  async refreshServerPolicy(limits: string, head: number): Promise<void> {
    const oldLimits = await this.state.getMeta?.('retry-policy-limits')
    const oldHead = await this.state.getMeta?.('retry-policy-head')
    const work = new ScanWork(scanScheduling(this.state))
    for (const row of await this.list(work)) {
      const checkpoint = work.step()
      if (checkpoint) await checkpoint
      if (row.phase !== 'push' || row.local) continue
      const code = row.reason.split(':', 1)[0]
      const changedLimits = oldLimits !== limits && ['too_large', 'quota_exceeded'].includes(code!)
      const changedHead =
        oldHead !== String(head) &&
        [
          'quota_exceeded',
          'leaves_scope',
          'forbidden',
          'not_found',
          'conflict_outcome_unavailable',
          'path_taken',
        ].includes(code!)
      // Uncommitted uploads can free quota without advancing the feed. The wire
      // contract explicitly permits quota_waiting to be asked again next cycle.
      if (code === 'quota_waiting' || changedLimits || changedHead)
        await this.succeeded(row.path, 'push')
    }
    await this.state.setMeta?.('retry-policy-limits', limits)
    await this.state.setMeta?.('retry-policy-head', String(head))
  }
  has(path: string, phase?: RetryPhase): boolean {
    const row = this.rows.get(path)
    return row !== undefined && (!phase || row.phase === phase)
  }
  hasPullRecovery(path: string): boolean {
    const row = this.rows.get(path)
    return row?.phase === 'recovery' && row.owner?.startsWith('pull-write:') === true
  }
  /**
   * Whether a recovery that used up its attempts gets one more. Each start asks once: what stood
   * in the way may be gone, or be something this build knows how to settle.
   */
  retriesAtStart(path: string): boolean {
    const row = this.rows.get(path)
    if (row?.phase !== 'recovery' || !row.quarantined || row.attempts < 3) return false
    if (this.askedAgain.has(path)) return false
    const at = path.lastIndexOf('/')
    if (at >= 0 && !this.ready(path.slice(0, at))) return false
    this.askedAgain.add(path)
    return true
  }
  ready(path: string, phase?: RetryPhase, attempt?: string): boolean {
    return !this.heldForCopy(path) && this.due(path, phase, attempt)
  }
  readyForDeparture(path: string, fileId: string): boolean {
    return !this.heldForCopy(path) && this.due(path, 'departure', undefined, `pull-write:${fileId}`)
  }
  /** Whether no failure keeps the path waiting. */
  private due(
    path: string,
    phase?: RetryPhase,
    attempt?: string,
    supersededOwner?: string
  ): boolean {
    const target = path
    for (;;) {
      const row = this.rows.get(path)
      const otherDirection =
        (supersededOwner !== undefined &&
          path === target &&
          row?.phase === 'recovery' &&
          row.owner === supersededOwner) ||
        (row?.phase === 'departure' && phase !== 'departure') ||
        (row?.phase === 'push' &&
          !row.local &&
          (phase === 'pull' ||
            phase === 'scan' ||
            (path === target &&
              attempt !== undefined &&
              row.attempt !== undefined &&
              attempt !== row.attempt)))
      if (row && !otherDirection && (row.quarantined || row.nextAt > this.now())) return false
      const at = path.lastIndexOf('/')
      if (at < 0) return true
      path = path.slice(0, at)
    }
  }
  async next(): Promise<number | null> {
    let next: number | null = null
    let owners: Map<string, string> | undefined
    const work = new ScanWork({ yieldTask: scanScheduling(this.state).yieldTask })
    for (const row of this.rows.values()) {
      const checkpoint = work.step()
      if (checkpoint) await checkpoint
      if (!row.quarantined) {
        if (row.phase === 'recovery') {
          owners ??= await this.recoveryOwners()
          const owner = row.owner ?? owners.get(row.path)
          if (!owner || !owners.has(owner)) continue
        }
        next = Math.min(next ?? row.nextAt, row.nextAt)
      }
    }
    return next
  }
  async failed(
    path: string,
    phase: RetryPhase,
    error: unknown,
    quarantine = false,
    state = this.state,
    owner?: string,
    attempt?: string,
    final = false
  ): Promise<void> {
    // Multiple phases can see the same failed path in one cycle; count one attempt.
    const prior = this.rows.get(path)
    if ((prior?.phase === 'recovery' || prior?.phase === 'departure') && phase !== prior.phase)
      return
    const changedAttempt =
      attempt !== undefined && prior?.attempt !== undefined && attempt !== prior.attempt
    if (prior && prior.phase === phase && !changedAttempt && !this.due(path)) return
    const attempts = (changedAttempt ? 0 : (prior?.attempts ?? 0)) + 1
    const row: WaitingFile = {
      path,
      phase,
      attempts,
      nextAt: this.now() + Math.min(300000, 5000 * 2 ** Math.min(attempts - 1, 6)),
      reason: error instanceof Error ? error.message : String(error),
      quarantined:
        quarantine ||
        error instanceof HostPathAdmissionError ||
        (phase === 'recovery' && attempts >= 3),
      local: error instanceof FileOperationError,
      ...((owner ?? prior?.owner) ? { owner: owner ?? prior?.owner } : {}),
      ...(attempt === undefined ? {} : { attempt }),
      ...(final ? { final } : {}),
    }
    if (!state.setMeta || !state.metadataKeys) throw error
    const persist = async (tx: StateStore) => {
      await tx.setMeta!(key(path), JSON.stringify(row))
      afterStateCommit(tx, () => {
        this.rows.set(path, row)
        this.log(
          `sync: ${path} waiting: ${row.reason}${row.quarantined ? ' (recovery review)' : ''}`
        )
      })
    }
    if (state === this.state) await transact(state, persist)
    else await persist(state)
  }
  async succeeded(
    path: string,
    phase?: RetryPhase,
    state = this.state,
    owner?: string
  ): Promise<void> {
    const row = this.rows.get(path)
    if (
      !row ||
      (owner !== undefined && row.owner !== owner) ||
      (phase && row.phase !== phase && !(phase === 'pull' && row.phase === 'push' && !row.local))
    )
      return
    const persist = async (tx: StateStore) => {
      await tx.setMeta?.(key(path), null)
      afterStateCommit(tx, () => {
        if (this.rows.get(path) === row) this.rows.delete(path)
      })
    }
    if (state === this.state) await transact(state, persist)
    else await persist(state)
  }
  async retryNow(): Promise<void> {
    return this.reset()
  }
  async retryPaths(paths: readonly string[]): Promise<void> {
    return this.reset(
      await new ScanWork({ yieldTask: scanScheduling(this.state).yieldTask }).set(paths)
    )
  }
  private async reset(paths?: ReadonlySet<string>): Promise<void> {
    await this.load()
    const work = new ScanWork({ yieldTask: scanScheduling(this.state).yieldTask })
    for (const row of this.rows.values()) {
      const checkpoint = work.step()
      if (checkpoint) await checkpoint
      if (paths && !paths.has(row.path)) continue
      if (row.reason.startsWith('invalid retry metadata: ')) {
        const raw = await this.state.getMeta?.(key(row.path))
        if (raw) await this.state.setMeta!(`file-retry-review:${encodeURIComponent(row.path)}`, raw)
        // A damaged schedule is not a recovery operation. Retire it after
        // archiving instead of creating an ownerless, immediately due job.
        await this.state.setMeta!(key(row.path), null)
        this.rows.delete(row.path)
        continue
      }
      row.nextAt = 0
      row.quarantined = false
      await this.state.setMeta!(key(row.path), JSON.stringify(row))
    }
  }
}

/** Preserve port signatures and distinguish local file I/O from shared state I/O. */
export function fileErrors(fs: FileSystem): FileSystem {
  const methods = new Set([
    'read',
    'stat',
    'writeAtomic',
    'conditionalFile',
    'move',
    'remove',
    'openRead',
    'fingerprint',
    'fileIdentity',
    'beginAtomicWrite',
    'reopenStage',
    'installedFile',
    'discardInstallation',
    'mkdir',
    'removeDirectory',
    'moveDirectory',
  ])
  const callbackErrors = new WeakSet<object>()
  const rethrow = (path: string, error: unknown, file = true): never => {
    if (error && typeof error === 'object' && callbackErrors.has(error)) throw error
    // HTTP forbidden is cycle-level; a filesystem port's refusal names one file.
    // Directory policy has its own durable inbox and must retain the envelope.
    if (file && error instanceof AbeleError && error.code === 'forbidden')
      throw new FileOperationError(path, error)
    let cause = error
    for (let depth = 0; cause && depth < 8; depth++) {
      const code = (cause as { code?: string }).code
      if (['EIO', 'EACCES', 'EPERM', 'ENOSPC', 'EROFS', 'EBUSY', 'ETXTBSY'].includes(code ?? ''))
        throw new FileOperationError(path, error)
      cause = (cause as { cause?: unknown }).cause
    }
    throw error
  }
  const port = (target: object, path: string): object =>
    new Proxy(target, {
      get(object, key) {
        const value = Reflect.get(object, key)
        if (typeof value !== 'function') return value
        if (key === 'chunks')
          return async function* (...args: unknown[]) {
            try {
              yield* value.apply(object, args)
            } catch (error) {
              rethrow(path, error)
            }
          }
        return async (...args: unknown[]) => {
          try {
            return await value.apply(object, args)
          } catch (error) {
            rethrow(path, error)
          }
        }
      },
    })
  return new Proxy(fs, {
    get(target, name) {
      const value = Reflect.get(target, name)
      if (typeof value !== 'function') return value
      if (!methods.has(String(name))) return value.bind(target)
      return async (...args: unknown[]) => {
        const first = args[0]
        const path = typeof first === 'string' ? first : ((first as { path?: string })?.path ?? '')
        if (name === 'beginAtomicWrite' && typeof args[3] === 'function') {
          const beforeCreate = args[3] as (id: string) => Promise<void>
          args[3] = async (id: string) => {
            try {
              await beforeCreate(id)
            } catch (error) {
              if (error && typeof error === 'object') callbackErrors.add(error)
              throw error
            }
          }
        }
        try {
          const result = await value.apply(target, args)
          return result && ['openRead', 'beginAtomicWrite', 'reopenStage'].includes(String(name))
            ? port(result, path)
            : result
        } catch (error) {
          rethrow(
            path,
            error,
            !['mkdir', 'moveDirectory', 'removeDirectory'].includes(String(name))
          )
        }
      }
    },
  })
}
