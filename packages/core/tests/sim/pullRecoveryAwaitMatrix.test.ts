import { modelFailures } from './recoveryKnownFailures.js'
import { AbeleError, type ChangeItem, type CommitOp } from '@abele/sync-protocol'
import { expect, it } from 'vitest'
import {
  ExpectedWrites,
  pull,
  recoverPendingPullWrites,
  selectiveDefaults,
  sha256,
  SyncEngine,
  type EngineClient,
} from '../../src/index.js'
import { PendingPullWrites } from '../../src/pullWrite.js'
import { currentHeadOwners, lookupReconciliation } from '../../src/pullReconciliation.js'
import { captureRemoval, recoverRemovals } from '../../src/removalRetention.js'
import { FileRetries } from '../../src/fileRetry.js'
import { DurableStateStore } from './durableState.js'
import { EpochError, SimScheduler } from './scheduler.js'
import { MemoryStreamingFS } from './streamingMemoryFs.js'

const starts = {
  create: ['prepared', 'installed'],
  update: ['prepared', 'installed'],
  rename: ['prepared', 'moved'],
  'move with content': ['prepared', 'moved', 'installed'],
  'withdrawn move': ['moved'],
  delete: ['prepared', 'captured'],
} as const
const modes = ['buffered', 'staged'] as const
const actions = ['remove', 'replace', 'edit'] as const
const locations = ['source', 'destination'] as const
type Kind = keyof typeof starts
type Start = (typeof starts)[Kind][number]
type Mode = (typeof modes)[number]
type Mutation = {
  point: string
  action: (typeof actions)[number]
  location: (typeof locations)[number]
}

const source = 'source.bin'
const original = new Uint8Array([1, 2, 3])
const incoming = new Uint8Array([4, 5, 6])
const local = new Uint8Array([7, 8, 9])

/** Rebuild the interrupted image for each interleaving. The server model accepts
 * the same operations the real-transport matrix checks, and retains its feed. */
async function trial(
  kind: Kind,
  mode: Mode,
  start: Start,
  mutation?: Mutation,
  currentHead = false,
  crashAt?: string
) {
  const schedule = new SimScheduler(1)
  let fs = new MemoryStreamingFS(schedule)
  let state = new DurableStateStore(schedule)
  const oldSha = await sha256(original)
  const localSha = await sha256(local)
  const move = kind === 'rename' || kind === 'move with content' || kind === 'withdrawn move'
  const target = move ? 'destination.bin' : source
  const base = {
    fileId: 'file',
    versionId: 'base',
    path: source,
    wirePath: source,
    sha: oldSha,
    size: original.length,
    mtime: 1,
  }
  const body = kind === 'rename' ? original : incoming
  const change: ChangeItem = {
    seq: 2,
    file_id: base.fileId,
    version_id: 'incoming',
    path: target,
    prev_path: move ? source : null,
    op: kind === 'delete' ? 'delete' : move ? 'move' : kind === 'create' ? 'create' : 'modify',
    sha: kind === 'delete' ? null : await sha256(body),
    size: kind === 'delete' ? null : body.length,
    mtime: kind === 'delete' ? null : 2,
    kind: 'attachment',
    actor: { kind: 'system', id: 'matrix', name: 'matrix' },
    at: '',
  }
  const current =
    kind === 'withdrawn move'
      ? {
          ...change,
          seq: 3,
          version_id: 'current',
          sha: await sha256(new Uint8Array([10])),
          size: 1,
          mtime: 3,
        }
      : change
  const feed = current === change ? [change] : [change, current]
  const heads = new Map(change.op === 'delete' ? [] : [[change.file_id, current]])
  const blobs = new Map([
    [oldSha, original],
    [localSha, local],
  ])
  if (kind === 'withdrawn move') blobs.set(current.sha!, new Uint8Array([10]))
  else if (change.sha) blobs.set(change.sha, body)
  const commits: CommitOp[] = []
  const verifiedNoOps = new Set<CommitOp>()
  const requests: unknown[] = []
  const openedVersions: string[] = []
  let mutationEvidence: unknown
  let head = current.seq
  const client = {
    state: async () => {
      if (currentHead) await schedule.point('remote.state')
      return { head_seq: head, settings: { max_file_bytes: 4096, quota_bytes: null } }
    },
    manifest: async () => {
      if (currentHead) await schedule.point('remote.manifest')
      return { items: [...heads.values()], next: null, head_seq: head }
    },
    changes: async (cursor: number) => {
      if (currentHead) await schedule.point('remote.changes')
      return {
        items: feed.filter((event) => cursor < event.seq),
        next_since: head,
        head_seq: head,
      }
    },
    getBlob: async (hash: string) => {
      await schedule.point('remote.blob')
      const bytes = blobs.get(hash)
      if (!bytes) throw new AbeleError('not_found', 'blob is unavailable')
      return bytes
    },
    versions: async () =>
      [
        { ...change, seq: 1, version_id: base.versionId, sha: oldSha, path: source, mtime: 1 },
        ...feed.filter((event) => event.file_id === base.fileId),
      ].reverse(),
    versionBytes: async (_id: string, version: string) => {
      await schedule.point('remote.versionBytes')
      if (version === base.versionId) return original
      const event = feed.find((event) => event.version_id === version)
      const bytes = event?.sha ? blobs.get(event.sha) : undefined
      if (!bytes) throw new AbeleError('not_found', 'version is unavailable')
      return bytes
    },
    openVersion: async (_id: string, version: string, expected: { sha: string }) => {
      openedVersions.push(version)
      await schedule.point('remote.version')
      const body = blobs.get(expected.sha)
      if (!body) throw new AbeleError('not_found', `version ${version} is unavailable`)
      return {
        size: body.length,
        read: async (offset: number, length: number) => {
          await schedule.point('remote.read')
          return body.slice(offset, offset + length)
        },
        assertUnchanged: () => schedule.point('remote.assertUnchanged'),
        close: () => schedule.point('remote.close'),
      }
    },
    hasBlob: async (hash: string) => blobs.has(hash),
    subscribe: () => () => {},
    commitRaw: async (ops: CommitOp[]) => {
      commits.push(...ops)
      requests.push({ connection: 'A', ops, disk: await fs.traceSnapshot() })
      const results = ops.map((op) => {
        // V2 can acknowledge a move of the same identity to its current
        // path without changing its version or advancing the feed.
        if (op.op === 'move') {
          const previous = heads.get(op.file_id)
          if (previous?.path === op.to_path) {
            verifiedNoOps.add(op)
            return { ...previous, status: 'applied' }
          }
        }
        // Keep rejecting all other namespace operations outside this model.
        if (op.op !== 'create' && op.op !== 'modify' && op.op !== 'delete')
          throw new Error(`unexpected move / oracle rejects opcode: ${op.op}`)
        const previous =
          op.op === 'create'
            ? [...heads.values()].find((row) => row.path === op.path)
            : heads.get(op.file_id)
        const event: ChangeItem = {
          ...change,
          seq: ++head,
          file_id: op.op === 'create' ? (previous?.file_id ?? `local-${head}`) : op.file_id,
          version_id: `commit-${head}`,
          path: op.op === 'create' ? op.path : (previous?.path ?? source),
          prev_path: null,
          op: op.op === 'create' && previous ? 'modify' : op.op,
          sha: op.op === 'delete' ? null : op.sha,
          size: op.op === 'delete' ? null : op.size,
          mtime: op.op === 'delete' ? null : op.mtime,
        }
        feed.push(event)
        if (event.op === 'delete') heads.delete(event.file_id)
        else heads.set(event.file_id, event)
        return { ...event, status: 'applied' }
      })
      return { replayed: false, body: { head_seq: head, results } }
    },
  } as unknown as EngineClient

  await state.setCursor(1)
  if (kind !== 'create') {
    await fs.writeAtomic(source, original, base.mtime)
    await state.put(base)
  }
  if (kind === 'delete') {
    if (start === 'prepared') {
      fs.conditionalFile = async () => {
        schedule.crash()
        throw new EpochError()
      }
      await expect(captureRemoval(fs, state, base, async () => true)).rejects.toThrow(EpochError)
      fs = fs.reopen()
      state = state.reopen()
    } else {
      expect(await captureRemoval(fs, state, base, async () => true)).toBe(true)
    }
  } else {
    const identity = move ? (await fs.fileIdentity(source))! : undefined
    const stage =
      mode === 'staged' && kind !== 'rename'
        ? await fs.beginAtomicWrite(target, 2, kind === 'create' ? null : base)
        : undefined
    const pending = new PendingPullWrites(state, fs)
    await pending.prepare(
      change,
      kind === 'create' ? null : base,
      target,
      move ? source : null,
      stage?.id,
      stage || kind === 'rename' ? undefined : 'receipt',
      identity,
      move && start !== 'prepared' ? true : undefined
    )
    if (stage && start !== 'prepared') {
      await stage.append(0, body)
      await stage.seal({ sha: change.sha!, size: body.length })
    }
    if (move && start !== 'prepared') await fs.move(source, target)
    if (start === 'installed') {
      if (stage) await stage.commit()
      else
        expect(
          await fs.conditionalFile({
            path: target,
            expected: kind === 'create' ? null : base,
            effect: { kind: 'write', bytes: body, mtime: 2, receipt: 'receipt' },
          })
        ).toBe(true)
    }
  }

  // The installed starting image has a proven public object even if the
  // ledger still names the previous bytes. Keep exact object evidence so an
  // intentional removal of that installation is allowed, as for the old base.
  const installedUpdate =
    kind === 'update' && start === 'installed'
      ? (await fs.traceSnapshot()).find((file) => file.path === target)
      : undefined

  // These simulator methods ordinarily return a memory result directly.
  // Expose their await boundaries without changing other crash suites' traces.
  const installed = fs.installedFile.bind(fs)
  fs.installedFile = async (...args) => {
    await schedule.point('fs.installedFile')
    return installed(...args)
  }
  const discard = fs.discardInstallation.bind(fs)
  fs.discardInstallation = async (id) => {
    await schedule.point('fs.discardInstallation')
    await discard(id)
  }
  const reopen = fs.reopenStage.bind(fs)
  fs.reopenStage = async (id) => {
    const stage = await reopen(id)
    const installed = stage.installed!
    stage.installed = async () => {
      await schedule.point('fs.stage.installed')
      return installed()
    }
    return stage
  }
  const points: string[] = []
  let fired = false
  let edited = false
  let authorizedDelete = false
  schedule.hook = async (point) => {
    points.push(point)
    if (fired || point !== mutation?.point) return
    fired = true
    const name = mutation.location === 'source' ? source : target
    const disk = await fs.traceSnapshot()
    mutationEvidence = { name, action: mutation.action, disk }
    if (mutation.action === 'remove') {
      const before = disk.find((file) => file.path === name)
      const row = await state.get(name)
      authorizedDelete =
        !!before &&
        row?.fileId === base.fileId &&
        (row.sha === before.sha ||
          (installedUpdate?.path === name &&
            !!installedUpdate.identity &&
            installedUpdate.identity === before.identity &&
            installedUpdate.sha === before.sha))

      await fs.remove(name)
    } else if (mutation.action === 'replace') {
      edited = true
      await fs.writeAtomic(name, local, schedule.now())
    } else if (fs.snapshot().has(name)) {
      edited = true
      await fs.editInPlace(name, local, schedule.now())
    }
  }
  const recover = async () => {
    if (kind === 'delete') await recoverRemovals(fs, state)
    else {
      if (currentHead) await recoverRemovals(fs, state, { now: schedule.now })
      const retries = new FileRetries(state, schedule.now, () => {})
      await recoverPendingPullWrites(fs, state, [base.fileId], client, {
        retries,
        ...(currentHead ? { currentHeadConnection: 'A', currentHeadMoves: true } : {}),
      })
    }
    if (currentHead) {
      const report = await pull(client, fs, state, {
        expected: new ExpectedWrites(),
        filter: { excluded: () => false },
        dirty: new Set(),
        ...(mode === 'staged' ? { prefetchBytes: 0 } : {}),
      })
      expect(report.currentHeadUnavailable).toBeUndefined()
      if (kind === 'delete') await recoverRemovals(fs, state)
    }
  }
  const recoveryEpoch = schedule.epoch
  try {
    schedule.cut = crashAt
    await recover()
  } catch (error) {
    if (!crashAt || schedule.epoch !== recoveryEpoch + 1 || !points.includes(crashAt)) throw error
    schedule.cut = undefined
    schedule.hook = undefined
    fs = fs.reopen()
    state = state.reopen()
    for (let cycle = 0; cycle < 3; cycle++) {
      schedule.time += 300_001
      await recover()
      const row = await state.byFileId(current.file_id)
      if (kind === 'delete' ? row === null : row?.versionId === current.version_id) break
    }
  } finally {
    schedule.hook = undefined
  }
  if (crashAt) expect(schedule.epoch).toBe(recoveryEpoch + 1)
  if (currentHead && !mutation) {
    if (!crashAt)
      expect(openedVersions).toEqual(
        start === 'installed' || kind === 'rename' || kind === 'delete' ? [] : [current.version_id]
      )
    expect(openedVersions.every((version) => version === current.version_id)).toBe(true)
    if (kind === 'delete') {
      expect(await state.byFileId(current.file_id)).toBeNull()
      expect(await fs.stat(current.path)).toBeNull()
      expect(await state.metadataKeys('removal-decision:')).toEqual([])
      expect([...fs.snapshot().values()]).toContainEqual(original)
    } else {
      expect(await state.byFileId(current.file_id)).toMatchObject({
        versionId: current.version_id,
        path: current.path,
      })
      expect(await fs.read(current.path)).toEqual(blobs.get(current.sha!))
    }
    expect(await state.metadataKeys('pull-write:')).toEqual([])
    expect(await currentHeadOwners(state)).toEqual(new Map())
    expect(await lookupReconciliation([state], { fileId: current.file_id })).toEqual({
      status: 'none',
    })
    expect(fs.stages.size).toBe(0)
    expect(commits).toEqual([])
  }
  if (!mutation) return points

  expect(fired).toBe(true)
  const engine = new SyncEngine({
    client,
    state,
    fs,
    prefetchBytes: mode === 'staged' ? 0 : 64,
    now: schedule.now,
    selective: selectiveDefaults(),
    deleteGuard: false,
  })
  try {
    let held = 0
    for (let round = 0; round < 4; round++) {
      const report = await engine.sync()
      held = report.pull.held.length + (report.secondPull?.held.length ?? 0)
      schedule.time += 300_001
    }
    for (const op of commits) {
      if (verifiedNoOps.has(op)) continue
      if (op.op === 'delete')
        expect(
          authorizedDelete && op.file_id === base.fileId,
          'unasked delete / synthetic oracle'
        ).toBe(true)
      else if (op.op === 'create' || op.op === 'modify')
        expect(op.sha, 'foreign content SHA / original bytes').toBe(localSha)
      else throw new Error(`unexpected move / oracle rejects opcode: ${op.op}`)
    }
    if (edited) expect([...fs.snapshot().values()]).toContainEqual(local)
    expect(held, 'not settled / held report').toBe(0)
    expect(await state.metadataKeys('pull-write:')).toEqual([])
    expect(await state.metadataKeys('removal-decision:')).toEqual([])
    expect(fs.stages.size).toBe(0)
    expect(engine.status.waitingFiles ?? []).toEqual([])
    for (const row of heads.values()) {
      expect(await state.byFileId(row.file_id)).toMatchObject({ versionId: row.version_id })
      expect(await fs.read(row.path)).toEqual(blobs.get(row.sha!))
    }
  } catch (error) {
    const disk = await fs.traceSnapshot()
    throw new Error(
      `${String(error)}
${JSON.stringify({ mutationEvidence, requests, openedVersions, disk, head, heads: [...heads.values()] })}`,
      { cause: error }
    )
  } finally {
    await engine.stop()
  }
  return points
}

const pointsPerShard = 16
const shardCount = 32
// BUG: Retention rollback can expose the old bytes as a public conflict copy
// when a replacement appears before the remote deletion settles.
const deleteRollbackCuts: ReadonlyMap<Start, ReadonlySet<string>> = new Map([
  [
    'prepared',
    new Set([
      'fs.fileIdentity#4',
      'fs.fileIdentity#5',
      'fs.fileIdentity#6',
      'fs.openRead#5',
      'fs.read#10',
      'fs.read#9',
      'fs.source.assertUnchanged#5',
      'fs.source.close#5',
      'fs.source.read#5',
      'fs.stat#12',
      'fs.stat#13',
      'fs.stat#14',
      'state.all#4',
      'state.all#5',
      'state.begin#4',
      'state.byFileId#7',
      'state.byFileId#8',
      'state.getMeta#33',
      'state.getMeta#34',
    ]),
  ],
  [
    'captured',
    new Set([
      'fs.conditionalFile#2',
      'fs.fileIdentity#10',
      'fs.fileIdentity#11',
      'fs.fileIdentity#5',
      'fs.fileIdentity#6',
      'fs.fileIdentity#9',
      'fs.openRead#2',
      'fs.openRead#3',
      'fs.openRead#7',
      'fs.read#13',
      'fs.read#14',
      'fs.read#3',
      'fs.read#4',
      'fs.read#5',
      'fs.read#6',
      'fs.source.assertUnchanged#2',
      'fs.source.assertUnchanged#3',
      'fs.source.assertUnchanged#7',
      'fs.source.close#2',
      'fs.source.close#3',
      'fs.source.close#7',
      'fs.source.read#2',
      'fs.source.read#3',
      'fs.source.read#7',
      'fs.stat#10',
      'fs.stat#11',
      'fs.stat#16',
      'fs.stat#17',
      'fs.stat#18',
      'fs.stat#8',
      'fs.stat#9',
      'state.all#4',
      'state.all#5',
      'state.begin#4',
      'state.byFileId#7',
      'state.byFileId#8',
      'state.getMeta#2',
      'state.getMeta#3',
      'state.getMeta#33',
      'state.getMeta#34',
      'state.metadataKeys#2',
    ]),
  ],
])
// Withdrawn buffered move: 257 observed current-head cuts, crossed with two
// locations and three mutations (1,542 cells). This trace includes the handoff,
// manifest verification, retention, current body fetch, placement and cleanup.
// Prepared buffered create: 189 observed cuts (1,134 cells), including
// receipt retirement and conditional publication of the current body.
// Prepared staged create: 196 observed cuts (1,176 cells), including
// private stage cleanup and streamed publication.
// Installed create: 89 buffered cuts (534 cells) and 91 staged cuts
// (546 cells), verifying installation evidence and finishing the ledger commit.
// Prepared update: 231 buffered cuts (1,386 cells) and 223 staged cuts
// (1,338 cells), from baseline checks through publication and artifact cleanup.
// Installed update: 89 buffered cuts (534 cells) and 91 staged cuts
// (546 cells), with exact object evidence for intentional post-install removal.
// Prepared move with content: 268 buffered cuts (1,608 cells) and 242 staged
// cuts (1,452 cells), covering preservation at both names and placement.
// Move with content after the source moved: 257 buffered cuts (1,542 cells)
// and 260 staged cuts (1,560 cells), including retention of the moved object.
// Installed move with content: 92 buffered cuts (552 cells) and 94 staged
// cuts (564 cells), including adoption and cleanup after public placement.
// Prepared rename: 232 buffered cuts (1,392 cells) and 248 staged cuts
// (1,488 cells), including local reuse and the conditional move.
// Moved rename: 173 cuts (1,038 cells) per mode, including adoption of the
// bytes at the destination and cleanup of the interrupted intent.
// Delete: 160 prepared cuts (960 cells) and 171 captured cuts (1,026 cells)
// per mode, including retention recovery before and after the pull.
// The historical replay matrix still runs below.
for (const [kind, mode, start] of [
  ['withdrawn move', 'buffered', 'moved'],
  ['create', 'buffered', 'prepared'],
  ['create', 'staged', 'prepared'],
  ['create', 'buffered', 'installed'],
  ['create', 'staged', 'installed'],
  ['update', 'buffered', 'prepared'],
  ['update', 'staged', 'prepared'],
  ['update', 'buffered', 'installed'],
  ['update', 'staged', 'installed'],
  ['move with content', 'buffered', 'prepared'],
  ['move with content', 'staged', 'prepared'],
  ['move with content', 'buffered', 'moved'],
  ['move with content', 'staged', 'moved'],
  ['move with content', 'buffered', 'installed'],
  ['move with content', 'staged', 'installed'],
  ['rename', 'buffered', 'prepared'],
  ['rename', 'staged', 'prepared'],
  ['rename', 'buffered', 'moved'],
  ['rename', 'staged', 'moved'],
  ['delete', 'buffered', 'prepared'],
  ['delete', 'staged', 'prepared'],
  ['delete', 'buffered', 'captured'],
  ['delete', 'staged', 'captured'],
] as const) {
  const scenario = `${kind} ${mode} ${start}`
  let baseline: Promise<string[]> | undefined
  const trace = () => (baseline ??= trial(kind, mode, start, undefined, true))
  it(`discovers current-head cuts for ${scenario}`, async () => {
    const points = await trace()
    if (kind === 'delete')
      expect(points.some((point) => point.startsWith('state.commit#'))).toBe(true)
    else expect(points).toContain('state.commit#1')
    if (start !== 'installed' && kind !== 'rename' && kind !== 'delete') {
      expect(points).toContain('remote.manifest#1')
      expect(points).toContain('remote.version#1')
    } else {
      expect(points.some((point) => point.startsWith('remote.blob#'))).toBe(false)
    }
    for (const point of points) {
      try {
        await trial(kind, mode, start, undefined, true, point)
      } catch (error) {
        throw new Error(`${scenario} did not settle after ${point}: ${String(error)}`, {
          cause: error,
        })
      }
    }
    if (process.env.PULL_RECOVERY_MATRIX_COUNTS === '1')
      console.info(`${scenario} current-head restart cuts: ${points.length}`)
  }, 120_000)
  for (let shard = 0; shard < shardCount; shard++) {
    it(`current-head ${scenario} mutations shard ${shard + 1}`, async ({ skip }) => {
      const points = await trace()
      expect(points.length).toBeLessThanOrEqual(pointsPerShard * shardCount)
      const batch = points.slice(shard * pointsPerShard, (shard + 1) * pointsPerShard)
      if (!batch.length) return skip()
      const failures: string[] = []
      for (const point of batch) {
        for (const location of locations) {
          for (const action of actions) {
            const known =
              kind === 'delete' && action === 'replace' && deleteRollbackCuts.get(start)?.has(point)
            try {
              await trial(kind, mode, start, { point, location, action }, true)
            } catch (error) {
              if (
                known &&
                String(error).split('\n', 1)[0]?.includes('foreign content SHA / original bytes')
              )
                continue
              failures.push(`${point} ${location} ${action}: ${String(error)}`)
              continue
            }
            if (known) failures.push(`${point} ${location} ${action}: unexpectedly passed`)
          }
        }
      }
      expect(failures).toEqual([])
    }, 120_000)
  }
}
for (const kind of Object.keys(starts) as Kind[]) {
  for (const mode of modes) {
    if (kind === 'withdrawn move' && mode === 'staged') continue
    for (const start of starts[kind]) {
      let baseline: Promise<string[]> | undefined
      for (let shard = 0; shard < shardCount; shard++) {
        const shardName = `${kind} ${mode} ${start} shard ${shard + 1}`
        it(`recovery awaits ${shardName}`, async ({ skip }) => {
          baseline ??= trial(kind, mode, start)
          const points = await baseline
          expect(points.length).toBeLessThanOrEqual(pointsPerShard * shardCount)
          const batch = points.slice(shard * pointsPerShard, (shard + 1) * pointsPerShard)
          if (!batch.length) return skip()
          const failures: string[] = []
          let expectedFailures = 0
          for (const point of batch) {
            for (const location of locations) {
              for (const action of actions) {
                const cell = `${shardName} — ${point} ${location} ${action}`
                const known = modelFailures.get(cell)
                try {
                  await trial(kind, mode, start, { point, location, action })
                } catch (error) {
                  if (!known || !String(error).split('\n', 1)[0]?.includes(known))
                    failures.push(`${cell}: ${String(error)}`)
                  else {
                    expectedFailures++
                    console.info(`${cell} [BUG: ${known}] ${String(error)}`)
                  }
                  continue
                }
                if (known) failures.push(`${cell}: unexpectedly passed [BUG: ${known}]`)
              }
            }
          }
          const total = batch.length * locations.length * actions.length
          if (process.env.PULL_RECOVERY_MATRIX_COUNTS === '1')
            console.info(
              `recovery cells: ${total}; expected failures: ${expectedFailures}; mismatches: ${failures.length}`
            )
          expect(failures, `${failures.length} failing of ${total} cells`).toEqual([])
        }, 120_000)
      }
    }
  }
}
