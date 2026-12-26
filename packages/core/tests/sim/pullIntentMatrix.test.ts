import { currentHeadOwners, lookupReconciliation } from '../../src/pullReconciliation.js'
import { EAGER_READ_CAP } from '../../src/fs.js'
import { expect, it } from 'vitest'
import { AbeleError, type CommitOp } from '@abele/sync-protocol'
import { V2SyncClient } from '@abele/sync-server/tests/helpers/v2SyncClient.js'
import {
  EngineError,
  ExpectedWrites,
  SyncEngine,
  V2EngineClient,
  decodePullIntent,
  pull,
  peerEffectQueue,
  recoverPendingPullWrites,
  recoverPullIntents,
  selectiveDefaults,
} from '../../src/index.js'
import { PullPlacer } from '../../src/pullPlace.js'
import { sha256 } from '../../src/hash.js'
import { DurableStateStore } from './durableState.js'
import { SimScheduler } from './scheduler.js'
import { simServer } from './server.js'
import { lookupPublication, savePublication } from './peerHost.js'
import type { PeerPublications } from '../../src/peerPublications.js'
import { MemoryStreamingFS } from './streamingMemoryFs.js'

const remoteEvents = ['update', 'move', 'delete', 'restore', 'replacement', 'withdrawal'] as const
const localEvents = ['nothing', 'edit', 'recreate equal', 'recreate different', 'delete'] as const
const sourceRecoveryCells = (['buffered', 'streamed'] as const).flatMap((mode) =>
  (['recreate source equal', 'exclude both paths', 'host installation proof'] as const).map(
    (local) =>
      ({
        intent: 'rename',
        mode,
        event: 'unchanged',
        local,
        checkpoint: 'install',
        large: false,
        extra: null,
      }) as const
  )
)
const installationCells = (
  ['update', 'move', 'create', 'removal', 'rename', 'installed update', 'eviction'] as const
).flatMap((intent) =>
  (['buffered', 'streamed'] as const).flatMap((mode) =>
    remoteEvents.flatMap((remote) =>
      localEvents.map(
        (local) =>
          ({
            intent,
            mode,
            event: remote,
            local,
            checkpoint: 'install',
            large: false,
            extra: null,
          }) as const
      )
    )
  )
)

const moveCells = (['move', 'rename'] as const).flatMap((intent) =>
  (['buffered', 'streamed'] as const).flatMap((mode) =>
    (['update', 'move', 'restore', 'withdrawal'] as const).flatMap((event) =>
      (['edit', 'recreate different', 'recreate before move'] as const).map((local) => ({
        intent,
        mode,
        event,
        local,
      }))
    )
  )
)
const moveCheckpoints = [
  {
    intent: 'move',
    mode: 'buffered',
    event: 'update',
    local: 'edit',
    large: false,
    extra: 'delete',
  } as const,

  ...moveCells.map((cell) => ({ ...cell, large: false, extra: null })),
  {
    intent: 'move',
    mode: 'streamed',
    event: 'update',
    local: 'edit',
    large: true,
    extra: null,
  } as const,
  ...(
    [
      'delete',
      'changing',
      'base proof',
      'incoming proof',
      'released incoming proof',
      'released base proof',
      'same-byte source',
      'large recreated source',
      'retry snapshot',
      'recovery crash',
    ] as const
  ).map(
    (extra) =>
      ({
        intent: 'move',
        mode: 'streamed',
        event: 'update',
        local: 'edit',
        large: false,
        extra,
      }) as const
  ),
]

const secondAbsenceCuts = (['buffered', 'streamed'] as const).map(
  (mode) =>
    ({
      intent: 'move',
      mode,
      event: 'update',
      local: 'edit',
      large: false,
      extra: 'delete restart',
    }) as const
)
const withdrawnAbsences = secondAbsenceCuts.flatMap((cell) =>
  (
    [
      'delete withdrawal',
      'delete withdrawal peer',
      'delete withdrawal tombstone',
      'delete withdrawal tombstone peer',
      'delete withdrawal restart',
      'delete withdrawal peer restart',
    ] as const
  ).map((extra) => ({ ...cell, extra }))
)
const installedMoveSaves = secondAbsenceCuts.flatMap((cell) =>
  (['delete recreate source', 'delete recreate source peer'] as const).map((extra) => ({
    ...cell,
    extra,
  }))
)
const absenceSaves = secondAbsenceCuts.map((cell) => ({
  ...cell,
  extra: 'delete save' as const,
}))
const peerAbsenceCuts = secondAbsenceCuts.flatMap((cell) =>
  (['delete peer', 'delete peer restart'] as const).map((extra) => ({ ...cell, extra }))
)

const cells = [
  ...(['unproven staged source', 'unproven staged source peer'] as const).map(
    (extra) =>
      ({
        intent: 'move',
        mode: 'streamed',
        event: 'unchanged',
        local: 'nothing',
        checkpoint: 'install',
        large: false,
        extra,
      }) as const
  ),
  {
    intent: 'update',
    mode: 'streamed',
    event: 'unchanged',
    local: 'edit',
    checkpoint: 'install',
    large: false,
    extra: 'coordinated recovery',
  } as const,
  ...installationCells
    .filter(
      ({ intent, event, local }) =>
        ((intent === 'update' || intent === 'move') && event === 'move' && local === 'nothing') ||
        (intent === 'update' && event === 'update' && local === 'edit') ||
        ((intent === 'update' || intent === 'move') && event === 'delete' && local === 'edit')
    )
    .map((cell) => ({ ...cell, extra: 'coordinated recovery' as const })),
  ...sourceRecoveryCells,
  ...installationCells,
  ...[
    ...moveCheckpoints,
    ...secondAbsenceCuts,
    ...peerAbsenceCuts,
    ...absenceSaves,
    ...withdrawnAbsences,
    ...secondAbsenceCuts.map((cell) => ({ ...cell, extra: 'delete withdrawal cleanup' as const })),
    ...installedMoveSaves,
    ...secondAbsenceCuts.flatMap((cell) =>
      (['ordinary peer delete', 'ordinary local delete'] as const).map((extra) => ({
        ...cell,
        extra,
      }))
    ),
  ].map((cell) => ({
    ...cell,
    checkpoint: 'move' as const,
  })),
]

const peerActions = [
  'nothing',
  'complete',
  'update',
  'move on',
  'delete',
  'depart',
  'protect capture',
  'new directory',
] as const
const peerCuts = {
  create: ['before install', 'after install'],
  update: ['before install', 'after install'],
  rename: ['before move', 'after move'],
  move: ['before move', 'after move', 'before install', 'after install'],
  removal: ['before capture', 'after capture'],
  eviction: ['before capture', 'after capture'],
} as const
const peerCells = (['buffered', 'streamed'] as const).flatMap((mode) =>
  (Object.keys(peerCuts) as Array<keyof typeof peerCuts>).flatMap((intent) =>
    [
      ...peerCuts[intent],
      ...(mode === 'streamed' && (intent === 'create' || intent === 'update' || intent === 'move')
        ? (['after allocation', 'after append'] as const)
        : []),
    ].flatMap((cut) =>
      peerActions
        .filter((action) => action !== 'protect capture' || cut === 'after capture')
        .filter(
          (action) =>
            action !== 'new directory' || (intent === 'removal' && cut === 'after capture')
        )
        .map((action) => ({ mode, intent, cut, action }))
    )
  )
)
// The 24 legacy absence/undo cells are replaced by 24 manifest-read and
// head-recheck cells, with the same modes, paths and local mutations.
// The crash after undo is replaced by one staged move crash after preservation.
// Each mode also covers eight after-capture removal actions and thirteen
// eviction actions (six before capture and seven after capture).
const recoveryCutCells = (['buffered', 'streamed'] as const).flatMap((mode) =>
  (['manifest read', 'head recheck'] as const).flatMap((boundary) =>
    (['source', 'destination'] as const).flatMap((location) =>
      (['remove', 'replace', 'edit'] as const).map((action) => ({
        mode,
        boundary,
        location,
        action,
      }))
    )
  )
)

for (const { intent, mode, event, local, checkpoint, large, extra, peer, recoveryCut } of [
  ...cells.map((one) => ({ ...one, peer: null, recoveryCut: null })),
  ...peerCells
    .flatMap((peer) =>
      (peer.intent === 'move' && peer.cut === 'before install' && peer.action === 'complete'
        ? ([null, 'before publication', 'after publication'] as const)
        : ([null] as const)
      ).map((secondCut) => ({ ...peer, secondCut }))
    )
    .map((peer) => ({
      intent: peer.intent,
      mode: peer.mode,
      checkpoint: 'install' as const,
      event: 'update' as const,
      local: 'nothing' as const,
      large: false,
      extra: null,
      peer,
      recoveryCut: null,
    })),
  ...recoveryCutCells.map((recoveryCut) => ({
    intent: 'move' as const,
    mode: recoveryCut.mode,
    checkpoint: 'move' as const,
    event: 'withdrawal' as const,
    local: 'nothing' as const,
    large: false,
    extra: null,
    peer: null,
    recoveryCut,
  })),
]) {
  const name = `settles an interrupted ${mode} ${intent} after remote ${event} and local ${local}${checkpoint === 'move' ? ' at the move boundary' : ''}${large ? ' above the eager read limit' : ''}${extra ? ` (${extra})` : ''}`
  const cell = peer
    ? `peer recovery ${mode} ${intent} ${peer.cut} / ${peer.action}${peer.secondCut ? ` / second cut ${peer.secondCut}` : ''}`
    : recoveryCut
      ? `current-head recovery ${mode} ${recoveryCut.boundary} / ${recoveryCut.location} ${recoveryCut.action}`
      : name
  // Ordinary installs and move boundaries use the current-head handoff.
  const recoverFromHead =
    !peer &&
    (!extra ||
      extra === 'coordinated recovery' ||
      extra === 'recovery crash' ||
      extra === 'retry snapshot' ||
      extra === 'changing') &&
    (intent === 'create' ||
      intent === 'update' ||
      intent === 'installed update' ||
      intent === 'move' ||
      intent === 'rename')
  it(
    cell,
    async () => {
      const scheduler = new SimScheduler(1)
      const server = await simServer(new SimScheduler(1), { memoryDatabase: true })
      const remote = new V2SyncClient(server.token, server.fetch)
      const excludeBoth = local === 'exclude both paths'
      const directory = excludeBoth ? 'Private/' : peer?.action === 'depart' ? 'Shared/' : ''
      const settings = selectiveDefaults()
      const path = directory + 'file.bin'
      const unprovenSource = extra?.startsWith('unproven staged source')
      const beforeMove = local === 'recreate before move' || unprovenSource
      const hostFs = () =>
        unprovenSource
          ? (Object.create(fs, { fileIdentity: { value: undefined } }) as MemoryStreamingFS)
          : fs
      const movesSource = intent === 'move' || intent === 'rename'
      const target = movesSource ? directory + 'target.bin' : path
      const moved = 'moved.bin'
      const bytes = (text: string) => new TextEncoder().encode(text)
      const base = intent === 'create' ? 'interrupted' : 'original'
      const pending = 'interrupted'
      const edited = 'local bytes'
      let fs = new MemoryStreamingFS(scheduler)
      if (extra === 'same-byte source')
        Object.defineProperty(fs, 'fileIdentity', { value: undefined })
      let state = new DurableStateStore(scheduler)
      let withdrawn: string | undefined
      let withdrawalObserved = false
      let peerToken = server.token
      const sent: CommitOp[] = []
      const requests: unknown[] = []
      const effects: unknown[] = []
      const verifiedNoOps = new Set<CommitOp>()
      const mergedCreates: { fileId: string; path: string; sha: string; size: number }[] = []
      const makeClient = (token = server.token, connection = 'A') => {
        const client = new V2EngineClient(token, {
          fetch: (input, init) => {
            if (peer?.action === 'new directory' && inTurn)
              throw new Error('network request inside peer effect turn')
            return server.fetch(input, init)
          },
        })
        const send = client.commitRaw.bind(client)
        const download = client.openVersion.bind(client)
        const versionBytes = client.versionBytes.bind(client)
        const checkVersion = (version: string) => {
          if (version === withdrawn) {
            withdrawalObserved = true
            throw new AbeleError('not_found', 'version withdrawn')
          }
        }
        client.openVersion = async (...args) => {
          checkVersion(args[1])
          return download(...args)
        }
        client.versionBytes = async (...args) => {
          checkVersion(args[1])
          return versionBytes(...args)
        }
        client.commitRaw = async (...args) => {
          sent.push(...args[0])
          const attempt = { connection, ops: args[0], disk: await fs.traceSnapshot() }
          const before = args[0].some((op) => op.op === 'move') ? await remote.manifest() : null
          try {
            const outcome = await send(...args)
            for (const [index, op] of args[0].entries()) {
              const result = outcome.body.results[index]
              if (
                op.op === 'create' &&
                op.prefer === undefined &&
                result?.status === 'merged' &&
                result.sha !== op.sha &&
                result.mtime > op.mtime
              )
                mergedCreates.push({
                  fileId: result.file_id,
                  path: op.path,
                  sha: op.sha,
                  size: op.size,
                })
            }
            const after = before ? await remote.manifest() : null
            if (before && after && before.next === null && after.next === null) {
              for (const [index, op] of args[0].entries()) {
                if (op.op !== 'move') continue
                const prior = before.items.find((row) => row.file_id === op.file_id)
                const current = after.items.find((row) => row.file_id === op.file_id)
                const result = outcome.body.results[index]
                if (
                  prior?.path === op.to_path &&
                  result?.status === 'applied' &&
                  result.version_id === prior.version_id &&
                  result.seq <= before.cursor &&
                  JSON.stringify(prior) === JSON.stringify(current)
                )
                  verifiedNoOps.add(op)
              }
            }
            requests.push({ ...attempt, outcome, before, after })
            return outcome
          } catch (error) {
            requests.push({ ...attempt, error: String(error) })
            throw error
          }
        }
        return client
      }
      let peerState = new DurableStateStore(scheduler)
      let interruptPublication = false
      let publicationInterrupted = false
      const queue = peerEffectQueue()
      let inTurn = false
      // Convert nested acquisition into a test failure instead of leaving stop waiting forever.
      const withEffectTurn: PeerPublications['withEffectTurn'] =
        peer?.action !== 'new directory'
          ? queue
          : async (work, signal) => {
              if (inTurn) throw new Error('nested peer effect turn')
              return queue(async () => {
                inTurn = true
                try {
                  return await work()
                } finally {
                  inTurn = false
                }
              }, signal)
            }
      const port = (other: () => DurableStateStore, connection = 'A'): PeerPublications => ({
        // B can read A's capture claim before or after bytes enter retention.
        ...(extra === 'coordinated recovery' ||
        extra === 'unproven staged source peer' ||
        (peer &&
          (intent === 'eviction' ||
            (intent === 'move' && peer.cut.endsWith('install')) ||
            (intent === 'removal' && peer.cut === 'after capture')))
          ? {
              reconciliationOwner: connection,
              lookupReconciliation: (key) => lookupReconciliation([other()], key),
            }
          : {}),
        withEffectTurn,
        lookup: (key) => lookupPublication(fs, other(), key, peer !== null),
        record: async (tx, publication) => {
          if (connection === 'B' && interruptPublication && !publicationInterrupted) {
            publicationInterrupted = true
            if (peer?.secondCut === 'before publication') {
              scheduler.crash()
              throw new Error('interrupted before peer publication')
            }
            tx.afterCommit?.(() => scheduler.crash())
          }
          await savePublication(fs, tx, publication)
        },
      })
      const peerPublications: PeerPublications | undefined =
        extra === 'ordinary peer delete'
          ? {
              withEffectTurn,
              lookup: async () => ({ status: 'none' }),
              record: (tx, publication) => savePublication(fs, tx, publication),
            }
          : peer || extra === 'coordinated recovery' || extra?.includes('peer')
            ? port(() => peerState)
            : undefined
      const syncPeer = async () => {
        if (!peerPublications) return
        const peer = new SyncEngine({
          client: makeClient(peerToken, 'B'),
          fs: hostFs(),
          state: peerState,
          selective: selectiveDefaults(),
          deleteGuard: false,
          peerPublications: port(() => state, 'B'),
        })
        const before = await fs.traceSnapshot()
        try {
          await peer.sync()
        } finally {
          effects.push({ connection: 'B', before, after: await fs.traceSnapshot() })
          await peer.stop()
        }
      }
      const open = (client = makeClient(peerToken)) =>
        new SyncEngine({
          client,
          fs: hostFs(),
          state,
          // A same-content rename needs no download. Vary the download mode on
          // restart, when later remote events may require new bytes.
          prefetchBytes:
            mode === 'buffered' || (intent === 'rename' && scheduler.epoch === 0) ? 64 : 0,
          ...(peer || recoveryCut ? { now: () => scheduler.time } : {}),
          selective: settings,
          deleteGuard: false,
          peerPublications,
        })
      let initialClient = makeClient()
      let engine = open(initialClient)
      try {
        const commit = async (op: Parameters<V2SyncClient['commit']>[0][number]) => {
          const result = (await remote.commit([op])).results[0]
          if (result?.status !== 'applied') throw new Error(`remote ${op.op} failed`)
          return result
        }
        if (directory && !excludeBoth) {
          const scope = await commit({ op: 'mkdir', path: 'Shared' })
          peerToken = (await remote.share(scope.file_id)).token
          await engine.stop()
          initialClient = makeClient(peerToken)
          engine = open(initialClient)
        }
        if (intent === 'create') await engine.sync()
        const original = await commit({
          op: 'create',
          path,
          ...(await remote.upload(Buffer.from(base))),
          mtime: 1,
        })
        let id = original.file_id
        const update = async (version: string, text: string) =>
          commit({
            op: 'modify',
            file_id: id,
            base_version_id: version,
            ...(await remote.upload(Buffer.from(text))),
            mtime: scheduler.now(),
          })
        if (intent !== 'create') await engine.sync()
        if (!peer || intent !== 'create') await syncPeer()
        const capturedIdentity =
          intent === 'removal' || intent === 'rename' || intent === 'eviction'
            ? await fs.fileIdentity(path)
            : undefined
        const beforeUpdate = movesSource
          ? await commit({
              op: 'move',
              file_id: id,
              base_version_id: original.version_id,
              to_path: target,
            })
          : original
        let replacement
        if (intent === 'eviction') {
          await commit({ op: 'delete', file_id: id, base_version_id: original.version_id })
          replacement = await commit({
            op: 'create',
            path,
            ...(await remote.upload(Buffer.from(pending))),
            mtime: 2,
          })
          id = replacement.file_id
        }
        if (extra?.startsWith('ordinary')) {
          await fs.remove(path)
          for (let round = 0; round < 3; round++) await engine.sync()
          expect(sent.some((op) => op.op === 'delete' && op.file_id === id)).toBe(true)
          const report = await engine.sync()
          expect(report.pull.held).toEqual([])
          expect(engine.status.waitingFiles ?? []).toEqual([])
          await syncPeer()
          return
        }
        const interrupted =
          replacement ??
          (intent === 'create' || intent === 'rename'
            ? beforeUpdate
            : intent === 'removal'
              ? await commit({ op: 'delete', file_id: id, base_version_id: original.version_id })
              : await update(beforeUpdate.version_id, pending))
        const crash = () => {
          scheduler.crash()
          throw new Error('interrupted before install')
        }
        const applyConditional = fs.conditionalFile.bind(fs)
        const conditional: typeof applyConditional = async (op) => {
          const disk = await fs.traceSnapshot()
          const applied = await applyConditional(op)
          effects.push({
            connection: 'A',
            path: op.path,
            expected: op.expected,
            kind: op.effect.kind,
            to: op.effect.kind === 'move' ? op.effect.to : undefined,
            applied,
            before: disk,
            after: await fs.traceSnapshot(),
          })
          return applied
        }
        fs.conditionalFile = async (op) => {
          const bufferedInstall =
            mode === 'buffered' && op.path === target && op.effect.kind === 'write'
          const moving = op.path === path && op.effect.kind === 'move' && op.effect.to === target
          if (peer) {
            const capture =
              op.path === target &&
              op.effect.kind === 'move' &&
              op.effect.to.startsWith('.abele-sync/retained-removals/')
            const effect = moving
              ? 'move'
              : capture
                ? 'capture'
                : bufferedInstall
                  ? 'install'
                  : null
            if (effect && peer.cut === `before ${effect}`) crash()
            const applied = await conditional(op)
            if (applied && effect && peer.cut === `after ${effect}`) crash()
            return applied
          }
          if (moving && (beforeMove || excludeBoth)) crash()
          if (
            bufferedInstall &&
            intent !== 'installed update' &&
            intent !== 'removal' &&
            !extra?.includes('recreate source')
          )
            crash()
          const applied = await conditional(op)
          if (
            applied &&
            moving &&
            checkpoint === 'move' &&
            !recoveryCut &&
            !extra?.startsWith('delete')
          )
            crash()
          if (
            bufferedInstall &&
            applied &&
            (intent === 'installed update' || extra?.includes('recreate source'))
          )
            crash()
          if (
            checkpoint === 'install' &&
            intent === 'rename' &&
            applied &&
            op.path === path &&
            op.effect.kind === 'move' &&
            op.effect.to === target
          )
            crash()
          if (
            (intent === 'removal' || intent === 'eviction') &&
            applied &&
            op.path === target &&
            op.effect.kind === 'move' &&
            op.effect.to.startsWith('.abele-sync/retained-removals/')
          )
            crash()
          return applied
        }
        const begin = fs.beginAtomicWrite.bind(fs)
        fs.beginAtomicWrite = async (...args) => {
          const stage = await begin(...args)
          if (peer) {
            if (mode === 'streamed') {
              if (peer.cut === 'after allocation') crash()
              if (peer.cut === 'after append') {
                const append = stage.append
                stage.append = async (offset, chunk, signal) => {
                  await append(offset, chunk.subarray(0, 1), signal)
                  crash()
                }
              }
              const install = stage.commit
              stage.commit = async (signal) => {
                if (peer.cut === 'before install') crash()
                await install(signal)
                if (peer.cut === 'after install') crash()
              }
            }
            return stage
          }
          if (
            mode === 'streamed' &&
            (intent === 'installed update' || extra?.includes('recreate source'))
          ) {
            const install = stage.commit
            stage.commit = async (signal) => {
              await install(signal)
              crash()
            }
          } else if (
            mode === 'streamed' &&
            checkpoint === 'install' &&
            event === 'withdrawal' &&
            intent !== 'move'
          ) {
            const append = stage.append
            stage.append = async (offset, chunk, signal) => {
              await append(offset, chunk.subarray(0, 1), signal)
              crash()
            }
          } else if (mode === 'streamed') stage.commit = async () => crash()
          return stage
        }
        if (checkpoint === 'move' || (peer && movesSource)) {
          await expect(
            pull(initialClient, fs, state, {
              expected: new ExpectedWrites(),
              dirty: new Set(),
              filter: { excluded: () => false },
              prefetchBytes: mode === 'streamed' ? 0 : 64,
              peerPublications,
            })
          ).rejects.toThrow(/interrupted before install|abandoned epoch/)
        } else if (intent === 'eviction' && !peer) {
          // Place the replacement directly while its predecessor is still tracked.
          const placer = new PullPlacer(
            { getBlob: async () => bytes(pending) },
            fs,
            state,
            {
              expected: new ExpectedWrites(),
              dirty: new Set(),
              filter: { excluded: () => false },
            },
            sha256
          )
          const sha = await sha256(bytes(pending))
          await expect(
            placer.place(
              {
                ...interrupted,
                op: 'create',
                prev_path: null,
                kind: 'attachment',
                actor: { kind: 'system', id: 'test', name: 'test' },
                at: '',
              },
              sha,
              null,
              new Map(),
              new Map()
            )
          ).rejects.toThrow()
        } else await expect(engine.sync()).rejects.toThrow()
        expect(scheduler.epoch).toBe(1)
        await engine.stop()
        fs = fs.reopen()
        state = state.reopen()
        if (extra === 'coordinated recovery' || unprovenSource) peerState = peerState.reopen()
        const key = `pull-write:${id}`
        if (excludeBoth) {
          expect(await fs.read(path)).toEqual(bytes(base))
          expect(await fs.stat(target)).toBeNull()
          expect(await state.getMeta(key)).not.toBeNull()
          settings.excludedFolders.push('Private')
          engine = open()
          await engine.sync()
          expect(await fs.read(path)).toEqual(bytes(base))
          expect(await fs.stat(target)).toBeNull()
          expect(await state.getMeta(key)).toBeNull()
          expect(await currentHeadOwners(state)).toEqual(new Map())
          expect(sent).toEqual([])
          return
        }
        if (recoveryCut) {
          expect(await fs.stat(path)).toBeNull()
          expect(await fs.read(target)).toEqual(bytes(base))
          await update(interrupted.version_id, 'latest')
          withdrawn = interrupted.version_id
          const changed = recoveryCut.location === 'source' ? path : target
          let fired = false
          let saved = false
          const alter = async () => {
            fired = true
            if (recoveryCut.action === 'remove') await fs.remove(changed)
            if (recoveryCut.action === 'replace') {
              await fs.writeAtomic(changed, bytes(edited), scheduler.now())
              saved = true
            }
            if (recoveryCut.action === 'edit' && fs.snapshot().has(changed)) {
              await fs.editInPlace(changed, bytes(edited), scheduler.now())
              saved = true
            }
          }
          const client = makeClient(peerToken)
          await client.prepare(fs, state)
          await recoverPullIntents(fs, state, [id], client, {})
          const manifest = client.manifest.bind(client)
          client.manifest = async (...args) => {
            if (!fired && recoveryCut.boundary === 'manifest read') await alter()
            return manifest(...args)
          }
          const readHead = client.state.bind(client)
          client.state = async () => {
            if (!fired && recoveryCut.boundary === 'head recheck') await alter()
            return readHead()
          }
          await pull(client, fs, state, {
            expected: new ExpectedWrites(),
            filter: { excluded: () => false },
            dirty: new Set(),
            prefetchBytes: mode === 'buffered' ? 64 : 0,
          })
          expect(withdrawalObserved).toBe(false)
          engine = open()
          let held = 0
          for (let round = 0; round < 4; round++) {
            const report = await engine.sync()
            held = report.pull.held.length + (report.secondPull?.held.length ?? 0)
            // Let scheduled retries run without reopening either connection.
            scheduler.time += 300_001
          }
          expect(fired).toBe(true)
          const localSha = await sha256(bytes(edited))
          for (const op of sent) {
            // A V2 receipt can acknowledge the current version without
            // changing it, even in a batch that also creates a local file.
            if (verifiedNoOps.has(op)) continue
            expect(op.op === 'create' || op.op === 'modify', JSON.stringify(op)).toBe(true)
            if (op.op === 'create' || op.op === 'modify') expect(op.sha).toBe(localSha)
          }
          if (saved) expect([...fs.snapshot().values()]).toContainEqual(bytes(edited))
          expect(await state.getMeta(key)).toBeNull()
          expect(fs.stages.size).toBe(0)
          expect(held).toBe(0)
          expect(engine.status.waitingFiles ?? []).toEqual([])
          expect([...fs.snapshot().values()]).toContainEqual(bytes('latest'))
          return
        }
        if (peer) {
          peerState = peerState.reopen()
          const scoped = new V2SyncClient(peerToken, server.fetch)
          if (peer.action === 'protect capture') {
            await syncPeer()
            expect(sent.filter((op) => !verifiedNoOps.has(op))).toEqual([])
            const capturedId = intent === 'eviction' ? original.file_id : id
            const restriction = await lookupReconciliation([state], { fileId: capturedId })
            expect(restriction).toMatchObject({
              status: 'unresolved',
              records: [{ connection: 'A', fileId: capturedId, paths: [target] }],
            })
            expect(
              [...fs.snapshot()]
                .filter(([name]) => name.endsWith('/victim'))
                .map(([, body]) => body)
            ).toEqual([bytes(base)])
            return
          }

          if (peer.action === 'new directory') await commit({ op: 'mkdir', path: 'Arrived' })
          else if (peer.action !== 'nothing') {
            const captureSupersededWhileStopped =
              intent === 'removal' &&
              peer.cut === 'after capture' &&
              (peer.action === 'update' || peer.action === 'move on')
            if (peer.secondCut) {
              interruptPublication = true
              await expect(syncPeer()).rejects.toThrow(
                /interrupted before peer publication|abandoned epoch/
              )
              expect(publicationInterrupted).toBe(true)
              expect(scheduler.epoch).toBe(2)
              fs = fs.reopen()
              state = state.reopen()
              peerState = peerState.reopen()
              expect(await state.byFileId(id)).toMatchObject({ versionId: original.version_id })
              expect((await lookupPublication(fs, peerState, { fileId: id }, true)).status).toBe(
                peer.secondCut === 'after publication' ? 'published' : 'none'
              )
              await syncPeer()
            } else if (!captureSupersededWhileStopped) await syncPeer()
            if (peer.action !== 'complete') {
              const version =
                intent === 'removal' && peer.action !== 'delete'
                  ? (await commit({ op: 'restore', file_id: id, version_id: original.version_id }))
                      .version_id
                  : interrupted.version_id
              if (peer.action === 'update') await update(version, 'latest')
              if (peer.action === 'move on' || peer.action === 'depart')
                await commit({ op: 'move', file_id: id, base_version_id: version, to_path: moved })
              if (peer.action === 'delete' && intent !== 'removal')
                await commit({ op: 'delete', file_id: id, base_version_id: version })
              await syncPeer()
            }
            const head = (await scoped.manifest()).items.find((row) => row.file_id === id)
            const observed = await peerState.byFileId(id)
            if (intent === 'move' && peer.cut === 'before install' && peer.action === 'complete')
              expect(
                [...fs.snapshot()]
                  .filter(([name]) => name.endsWith('/victim'))
                  .map(([, body]) => body)
              ).toContainEqual(bytes(base))
            if (head) {
              const check = peer?.secondCut === 'before publication' ? expect : expect.soft
              check(observed, 'peer installed the chosen head before restart').toMatchObject({
                versionId: head.version_id,
                wirePath: head.path,
              })
            } else {
              expect.soft(observed, 'peer settled the removal before restart').toBeNull()
            }
          }
          if (intent !== 'removal')
            await recoverPullIntents(fs, state, [id], makeClient(peerToken), {
              peerPublications,
            })
          engine = open()
          let held = 0
          for (let round = 0; round < 4; round++) {
            const report = await engine.sync()
            held = report.pull.held.length + (report.secondPull?.held.length ?? 0)
            scheduler.time += 300_001
          }
          // A request to move the same identity to its current path can be
          // an idempotent server no-op. Require a receipt for the prior
          // version and an unchanged manifest row for that identity.
          expect(sent.filter((op) => !verifiedNoOps.has(op))).toEqual([])
          expect(await state.getMeta(key)).toBeNull()
          expect(await currentHeadOwners(state)).toEqual(new Map())
          expect(await state.metadataKeys('removal-decision:')).toEqual([])
          expect(fs.stages.size).toBe(0)
          expect(held).toBe(0)
          expect(engine.status.waitingFiles ?? []).toEqual([])
          const head = (await scoped.manifest()).items.find((row) => row.file_id === id)
          const ledger = await state.byFileId(id)
          if (head) {
            expect(ledger).toMatchObject({ versionId: head.version_id, wirePath: head.path })
            expect(await fs.read(ledger!.path)).toEqual(new Uint8Array(await remote.content(id)))
          } else expect(ledger).toBeNull()
          if (peer.action === 'new directory') {
            const paths = []
            for await (const directory of fs.listDirectories()) paths.push(directory.path)
            expect(paths).toContain('Arrived')
          }
          return
        }
        if (intent === 'removal' || intent === 'eviction') {
          expect(await state.metadataKeys('removal-decision:')).toHaveLength(1)
          expect(await state.byFileId(original.file_id)).toMatchObject({
            versionId: original.version_id,
          })
          if (intent === 'eviction')
            expect(await state.metadataKeys('pull-evict:')).toEqual([
              `pull-evict:${original.file_id}`,
            ])
          expect(await fs.stat(target)).toBeNull()
          expect(
            [...fs.snapshot()].filter(([name]) => name.endsWith('/victim')).map(([, body]) => body)
          ).toEqual([bytes(base)])
        } else {
          expect(await state.metadataKeys('pull-write:')).toEqual([key])
          const recorded = decodePullIntent((await state.getMeta(key))!, id)
          expect(recorded).toMatchObject({
            from: movesSource ? path : null,
            target,
            versionId: interrupted.version_id,
          })
          const staged = mode === 'streamed' && (checkpoint === 'move' || intent !== 'rename')
          expect(fs.stages.size).toBe(staged ? 1 : 0)
          if (staged) expect(recorded.stageId).toBeDefined()
          else expect(recorded.stageId).toBeUndefined()
          if (intent === 'rename' && checkpoint === 'install') {
            expect(recorded.stageId).toBeUndefined()
            expect(recorded.receiptId).toBeUndefined()
            expect(recorded.sourceIdentity).toBe(await fs.fileIdentity(target))
          }
          if (extra?.includes('recreate source')) {
            expect(await fs.read(target)).toEqual(bytes(pending))
            await fs.writeAtomic(path, bytes(edited), scheduler.now())
            peerState = peerState.reopen()
            engine = open()
            await engine.sync()
            expect(await fs.read(target)).toEqual(bytes(pending))
            expect(await fs.read(path)).toEqual(bytes(edited))
            expect(await state.getMeta(key)).toBeNull()
            expect(fs.stages.size).toBe(0)
            expect(sent.filter((op) => op.op === 'delete')).toEqual([])
            expect((await remote.manifest()).items.map((row) => row.path).sort()).toEqual([
              path,
              target,
            ])
            return
          }
          if (intent === 'create') {
            expect(recorded.base).toBeNull()
            expect(await fs.stat(target)).toBeNull()
          } else if (intent === 'installed update') {
            expect(await fs.read(target)).toEqual(bytes(pending))
            expect(await state.byFileId(id)).toMatchObject({ versionId: original.version_id })
            if (recorded.stageId) {
              expect(await (await fs.reopenStage(recorded.stageId)).installed?.()).toBe(true)
            } else {
              expect(await fs.installedFile(recorded.receiptId!, target, recorded.sha!)).toBe(true)
            }
          } else expect(await fs.read(beforeMove ? path : target)).toEqual(bytes(base))
          if (movesSource) expect(await fs.stat(beforeMove ? target : path)).toBeNull()
          if (extra === 'same-byte source' || extra === 'large recreated source') {
            await fs.writeAtomic(path, bytes(base), 1)
            Object.defineProperty(fs, 'fileIdentity', { value: undefined })
            if (extra === 'large recreated source') {
              const stat = fs.stat.bind(fs)
              fs.stat = async (name) => {
                const info = await stat(name)
                return info && name === path ? { ...info, size: EAGER_READ_CAP + 1 } : info
              }
              Object.assign(fs, { boundedReadAvailable: async (name: string) => name !== path })
            }
            await recoverPendingPullWrites(fs, state, [id], initialClient)
            expect(await state.getMeta(key)).toBeNull()
            expect(await fs.read(path)).toEqual(bytes(base))
            expect(await fs.read(target)).toEqual(bytes(pending))
            expect(sent.filter((op) => op.op === 'delete')).toEqual([])
            return
          }
          if (unprovenSource) {
            expect(recorded.stageId).toBeDefined()
            expect(recorded.sourceIdentity).toBeUndefined()
            engine = open()
            for (let round = 0; round < 4; round++) await engine.sync()
            expect(await state.byFileId(id)).toMatchObject({ versionId: interrupted.version_id })
            expect(await fs.read(target)).toEqual(bytes(pending))
            expect(
              [...fs.snapshot()]
                .filter(([name]) => !name.startsWith('.abele-sync/'))
                .map(([, content]) => content)
            ).toContainEqual(bytes(base))
            expect(await currentHeadOwners(state)).toEqual(new Map())
            expect(await state.getMeta(key)).toBeNull()
            expect(fs.stages.size).toBe(0)
            expect(sent.filter((op) => op.op === 'delete')).toEqual([])
            return
          }
          if (extra?.startsWith('delete')) {
            expect(recorded.moveCompleted).toBe(true)
            await fs.remove(target)
            const tombstone = extra?.includes('tombstone')
            if (tombstone)
              await commit({ op: 'delete', file_id: id, base_version_id: interrupted.version_id })
            const head =
              extra?.includes('withdrawal') && !tombstone
                ? await update(interrupted.version_id, 'latest')
                : interrupted
            if (extra?.includes('withdrawal')) withdrawn = interrupted.version_id
            if (extra === 'delete withdrawal cleanup') {
              // Exercise the same late save at current-head artifact cleanup
              // in place of cleanup during historical absence replay (2 cells).
              const nextPath = 'current.bin'
              const latest = await commit({
                op: 'move',
                file_id: id,
                base_version_id: head.version_id,
                to_path: nextPath,
              })
              let failed = false
              const failCleanup = async () => {
                failed = true
                expect((await currentHeadOwners(state)).has(id)).toBe(true)
                await fs.writeAtomic(target, bytes(edited), scheduler.now())
                throw Object.assign(new Error('cleanup failed'), { code: 'EIO' })
              }
              if (mode === 'buffered') {
                const discard = fs.discardInstallation.bind(fs)
                fs.discardInstallation = async (receipt) => {
                  if (!failed) await failCleanup()
                  await discard(receipt)
                }
              } else {
                const discard = fs.discardStage.bind(fs)
                fs.discardStage = async (stage) => {
                  if (!failed && stage === recorded.stageId) await failCleanup()
                  await discard(stage)
                }
              }
              const client = makeClient(peerToken)
              await client.prepare(fs, state)
              await recoverPullIntents(fs, state, [id], client, {})
              await expect(
                pull(client, fs, state, {
                  expected: new ExpectedWrites(),
                  filter: { excluded: () => false },
                  dirty: new Set(),
                  prefetchBytes: mode === 'buffered' ? 64 : 0,
                })
              ).rejects.toThrow('cleanup failed')
              expect(failed).toBe(true)
              engine = open()
              for (let round = 0; round < 4; round++) await engine.sync()
              expect(await fs.read(nextPath)).toEqual(bytes('latest'))
              expect([...fs.snapshot().values()]).toContainEqual(bytes(edited))
              expect(await state.byFileId(id)).toMatchObject({ versionId: latest.version_id })
              expect(await state.getMeta(key)).toBeNull()
              expect(engine.status.waitingFiles ?? []).toEqual([])
              expect(sent.filter((op) => op.op === 'delete')).toEqual([])
              return
            }
            peerState = peerState.reopen()
            await syncPeer()
            expect(sent.filter((op) => op.op === 'delete')).toEqual([])
            const handoff = () =>
              recoverPullIntents(fs, state, [id], makeClient(peerToken), {
                peerPublications,
              })
            await handoff()
            if (extra === 'delete save') {
              let saved = false
              const save = async () => {
                saved = true
                await fs.writeAtomic(target, bytes(edited), scheduler.now())
              }
              if (mode === 'buffered') {
                const effect = fs.conditionalFile.bind(fs)
                fs.conditionalFile = async (op) => {
                  if (!saved && op.path === target && op.effect.kind === 'write') {
                    expect(op.expected).toBeNull()
                    await save()
                  }
                  return effect(op)
                }
              } else {
                const begin = fs.beginAtomicWrite.bind(fs)
                fs.beginAtomicWrite = async (...args) => {
                  expect(args[2]).toBeNull()
                  const stage = await begin(...args)
                  const commit = stage.commit
                  stage.commit = async (signal) => {
                    if (!saved) await save()
                    await commit(signal)
                  }
                  return stage
                }
              }
              engine = open()
              for (let round = 0; round < 4; round++) await engine.sync()
              expect(saved).toBe(true)
              expect([...fs.snapshot().values()]).toContainEqual(bytes(edited))
              expect(await state.getMeta(key)).toBeNull()
              expect(await currentHeadOwners(state)).toEqual(new Map())
              expect(sent.filter((op) => op.op === 'delete')).toEqual([])
              return
            }
            if (extra?.endsWith('restart')) {
              // The original restart cuts now interrupt current-head placement
              // with the same destination, mode, and peer setup (8 cells).
              const interrupt = () => {
                scheduler.crash()
                throw new Error('interrupted during current-head placement')
              }
              if (mode === 'buffered') {
                const effect = fs.conditionalFile.bind(fs)
                fs.conditionalFile = async (op) => {
                  if (op.path === target && op.effect.kind === 'write') interrupt()
                  return effect(op)
                }
              } else {
                const begin = fs.beginAtomicWrite.bind(fs)
                fs.beginAtomicWrite = async (...args) => {
                  const stage = await begin(...args)
                  stage.commit = async () => interrupt()
                  return stage
                }
              }
              engine = open()
              await expect(engine.sync()).rejects.toThrow(
                /interrupted during current-head placement|abandoned epoch/
              )
              expect(scheduler.epoch).toBe(2)
              await engine.stop()
              fs = fs.reopen()
              state = state.reopen()
              peerState = peerState.reopen()
              expect((await currentHeadOwners(state)).has(id)).toBe(true)
              await handoff()
            }
            engine = open()
            const recovery = await engine.sync()
            expect(recovery.pull.held.filter((change) => change.op === 'delete')).toEqual([])
            expect(
              recovery.secondPull?.held.filter((change) => change.op === 'delete') ?? []
            ).toEqual([])
            expect(sent.filter((op) => op.op === 'delete')).toEqual([])
            if (tombstone) {
              expect((await remote.manifest()).items).toEqual([])
              expect(await state.byFileId(id)).toBeNull()
              expect(await fs.stat(path)).toBeNull()
              expect(await fs.stat(target)).toBeNull()
              expect(await state.getMeta(key)).toBeNull()
              return
            }
            expect(await fs.read(target)).toEqual(
              bytes(extra?.includes('withdrawal') ? 'latest' : pending)
            )
            await syncPeer()
            await fs.remove(target)
            await engine.sync()
            expect(sent).toContainEqual({
              op: 'delete',
              file_id: id,
              base_version_id: head.version_id,
            })
            expect(await state.getMeta(key)).toBeNull()
            expect(fs.stages.size).toBe(0)
            return
          }
          if (extra?.endsWith(' proof')) {
            const baseProof = extra.endsWith('base proof')
            if (!baseProof) await fs.writeAtomic(target, bytes(pending), interrupted.mtime)
            const proven = baseProof ? original : interrupted
            const openRead = fs.openRead.bind(fs)
            let reads = 0
            Object.assign(fs, {
              verifiedInstallation: async (name: string, expected: { sha: string; size: number }) =>
                name === target && expected.sha === proven.sha && expected.size === proven.size,
            })
            fs.openRead = async (name) => {
              if (name === target) reads++
              return openRead(name)
            }
            if (extra.startsWith('released ')) {
              await recoverPendingPullWrites(fs, state, [id], initialClient)
              expect(await state.getMeta(key)).toBeNull()
              expect(await fs.read(target)).toEqual(bytes(pending))
              expect(reads).toBe(0)
              return
            }
            await recoverPullIntents(fs, state, [id], initialClient, {})
            // Equal bytes do not prove that the private stage installed them.
            expect(await state.byFileId(id)).toMatchObject({ versionId: original.version_id })
            expect((await currentHeadOwners(state)).has(id)).toBe(true)
            expect(reads).toBe(0)
            engine = open()
            for (let round = 0; round < 4; round++) await engine.sync()
            expect(await state.byFileId(id)).toMatchObject({ versionId: interrupted.version_id })
            expect(await state.getMeta(key)).toBeNull()
            expect(await currentHeadOwners(state)).toEqual(new Map())
            expect(await fs.read(target)).toEqual(bytes(pending))
            expect(fs.stages.size).toBe(0)
            expect(sent.filter((op) => op.op === 'delete')).toEqual([])
            return
          }
        }
        if (local === 'host installation proof') {
          const read = fs.read.bind(fs)
          const identity = await fs.fileIdentity(target)
          Object.assign(fs, {
            boundedReadAvailable: async (name: string) => name !== target,
            verifiedInstallation: async (name: string, expected: { sha: string; size: number }) =>
              name === target &&
              expected.sha === (await sha256(bytes(base))) &&
              expected.size === bytes(base).length &&
              (await fs.fileIdentity(target)) === identity,
          })
          fs.read = async (name) => {
            if (name === target) throw new EngineError('io', 'content exceeds eager read cap')
            return read(name)
          }
          engine = open()
          await engine.sync()
          expect(await currentHeadOwners(state)).toEqual(new Map())
          expect(await state.byFileId(id)).toMatchObject({ versionId: interrupted.version_id })
          expect(await read(target)).toEqual(bytes(base))
          expect(sent).toEqual([])
          return
        }
        // A tombstone must be restored before it can be updated, moved or deleted again.
        if (local === 'recreate source equal') {
          await fs.writeAtomic(path, bytes(base), 1)
          expect(await fs.fileIdentity(path)).not.toBe(await fs.fileIdentity(target))
        }
        const needsLiveHead = intent === 'removal' && event !== 'replacement' && event !== 'restore'
        const version = needsLiveHead
          ? (await commit({ op: 'restore', file_id: id, version_id: original.version_id }))
              .version_id
          : interrupted.version_id
        if (event === 'update' || event === 'withdrawal') await update(version, 'latest')
        if (event === 'withdrawal') withdrawn = intent === 'removal' ? original.version_id : version
        if (event === 'move')
          await commit({ op: 'move', file_id: id, base_version_id: version, to_path: moved })
        if (
          event === 'delete' ||
          (intent !== 'removal' && (event === 'replacement' || event === 'restore'))
        )
          await commit({ op: 'delete', file_id: id, base_version_id: version })
        if (event === 'replacement')
          await commit({
            op: 'create',
            path: target,
            ...(await remote.upload(Buffer.from('replacement'))),
            mtime: 2,
          })
        if (event === 'restore')
          await commit({
            op: 'restore',
            file_id: id,
            version_id: intent === 'eviction' ? interrupted.version_id : original.version_id,
          })
        // A pre-install create or a captured removal or eviction leaves no public file.
        // Start a local deletion or recreation by putting independent bytes there.
        if (
          (intent === 'create' || intent === 'removal' || intent === 'eviction') &&
          (local === 'delete' || local.startsWith('recreate'))
        )
          await fs.writeAtomic(target, bytes(base), 1)
        if (local === 'delete' || local.startsWith('recreate'))
          await fs.remove(beforeMove ? path : target)
        if (local === 'edit' && checkpoint === 'move')
          await fs.editInPlace(
            target,
            bytes(extra === 'retry snapshot' ? 'first edit' : edited),
            scheduler.now()
          )
        else if (local === 'edit' || local === 'recreate different' || beforeMove)
          await fs.writeAtomic(target, bytes(edited), scheduler.now())
        if (
          !recoverFromHead &&
          movesSource &&
          (local === 'recreate different' ||
            beforeMove ||
            (local === 'edit' && checkpoint === 'install'))
        ) {
          engine = open()
          await engine.sync()
          expect(await fs.stat(path)).toBeNull()
          expect(await fs.read(target)).toEqual(bytes(edited))
          expect(sent.filter((op) => op.op === 'delete')).toEqual([])
          expect(await state.getMeta(key)).not.toBeNull()
          // With the original path visible again, recovery can release the move.
          await fs.writeAtomic(path, bytes(base), scheduler.now())
          await engine.retryNow()
          await engine.stop()
        }
        const equal = intent === 'installed update' ? pending : base
        if (local === 'recreate equal')
          await fs.writeAtomic(
            target,
            bytes(equal),
            intent === 'installed update' ? interrupted.mtime : 1
          )

        if (extra === 'recovery crash') {
          // Replace the single crash after undo with a crash after preserving
          // the local edit, before current-head placement finishes.
          const client = makeClient(peerToken)
          await client.prepare(fs, state)
          await recoverPullIntents(fs, state, [id], client, {})
          const conditional = fs.conditionalFile.bind(fs)
          fs.conditionalFile = async (op) => {
            const applied = await conditional(op)
            if (applied && op.path === target && op.effect.kind === 'move') {
              scheduler.crash()
              throw new Error('interrupted during recovery preservation')
            }
            return applied
          }
          await expect(
            pull(client, fs, state, {
              expected: new ExpectedWrites(),
              filter: { excluded: () => false },
              dirty: new Set(),
              prefetchBytes: 0,
            })
          ).rejects.toThrow('interrupted during recovery preservation')
          fs = fs.reopen()
          state = state.reopen()
          expect([...fs.snapshot().values()]).toContainEqual(bytes(edited))
          expect((await currentHeadOwners(state)).has(id)).toBe(true)
        }
        if (extra === 'retry snapshot') {
          const openRead = fs.openRead.bind(fs)
          let changed = false
          fs.openRead = async (name) => {
            if (name === target && !changed) {
              changed = true
              await fs.editInPlace(target, bytes(edited), scheduler.now())
              throw new EngineError('conflict', 'edited during read')
            }
            return openRead(name)
          }
          await recoverPullIntents(fs, state, [id], makeClient(peerToken), {})
          engine = open()
          await engine.sync()
          expect(changed).toBe(true)
          expect(await state.getMeta(key)).toBeNull()
          expect(sent.filter((op) => op.op === 'delete')).toEqual([])
          await engine.stop()
        }
        if (extra === 'changing') {
          const openRead = fs.openRead.bind(fs)
          let attempts = 0
          let changing = true
          fs.openRead = async (name) => {
            if (name === target && changing) {
              attempts++
              throw new EngineError('conflict', 'edited during read')
            }
            return openRead(name)
          }
          await fs.writeAtomic('other.bin', bytes('independent edit'), scheduler.now())
          await recoverPullIntents(fs, state, [id], makeClient(peerToken), {})
          engine = open()
          await engine.sync()
          expect(attempts).toBeGreaterThan(0)
          expect((await currentHeadOwners(state)).has(id)).toBe(true)
          expect(await fs.read(target)).toEqual(bytes(edited))
          expect(sent.filter((op) => op.op === 'delete')).toEqual([])
          expect((await remote.manifest()).items.map((row) => row.path)).toContain('other.bin')
          changing = false
          await engine.retryNow()
          await engine.stop()
        }
        if (large) {
          const stat = fs.stat.bind(fs)
          fs.stat = async (name) => {
            const info = await stat(name)
            return name === target && info ? { ...info, size: EAGER_READ_CAP + 1 } : info
          }
          Object.assign(fs, { boundedReadAvailable: async (name: string) => name !== target })
          await fs.writeAtomic('other.bin', bytes('independent edit'), scheduler.now())
          await recoverPullIntents(fs, state, [id], makeClient(peerToken), {})
          engine = open()
          await engine.rescan()
          expect((await currentHeadOwners(state)).has(id)).toBe(true)
          expect(await fs.stat(path)).toBeNull()
          expect(await fs.read(target)).toEqual(bytes(edited))
          expect(sent.filter((op) => op.op === 'delete')).toEqual([])
          expect((await remote.manifest()).items.map((row) => row.path)).toContain('other.bin')
          await engine.stop()
          scheduler.crash()
          fs = fs.reopen()
          state = state.reopen()
          engine = open()
          await engine.retryNow()
          await engine.stop()
        }
        for (
          let restart = 0;
          restart <
          (checkpoint === 'move' || (intent === 'rename' && local === 'recreate different')
            ? 3
            : 1);
          restart++
        ) {
          const restoredCaptures: string[] = []
          if (intent === 'removal' && event === 'delete' && local === 'nothing') {
            const apply = fs.conditionalFile.bind(fs)
            fs.conditionalFile = async (op) => {
              const applied = await apply(op)
              if (
                applied &&
                op.path.startsWith('.abele-sync/retained-removals/') &&
                op.effect.kind === 'move' &&
                op.effect.to === path
              )
                restoredCaptures.push(op.path)
              return applied
            }
          }
          engine = open()
          let held = 0
          for (let round = 0; round < (restart === 0 ? 4 : 1); round++) {
            const report = await engine.sync()
            held = report.pull.held.length + (report.secondPull?.held.length ?? 0)
            if (
              restart === 0 &&
              round === 0 &&
              recoverFromHead &&
              checkpoint === 'move' &&
              extra === null &&
              (local === 'recreate different' || local === 'recreate before move')
            ) {
              expect([...fs.snapshot().values()]).toContainEqual(bytes(edited))
              expect(sent.filter((op) => op.op === 'delete')).toEqual([])
              expect(await state.getMeta(key)).toBeNull()
            }
          }
          expect(restoredCaptures).toEqual([])
          const manifest = await remote.manifest()
          expect(
            sent.filter((op) => op.op === 'delete' && (local !== 'delete' || op.file_id !== id))
          ).toEqual([])
          if (local === 'nothing') expect(sent).toEqual([])
          if (local === 'recreate source equal') {
            expect(manifest.items).toHaveLength(2)
            expect(await fs.read(target)).toEqual(bytes(base))
            const recreated = manifest.items.find((row) => row.file_id !== id)
            expect(recreated).toBeDefined()
            expect(await fs.read(recreated!.path)).toEqual(bytes(base))
          }
          if (
            movesSource &&
            local === 'recreate equal' &&
            (event === 'update' || event === 'withdrawal')
          ) {
            const recreated = bytes(equal)
            const digest = await sha256(recreated)
            const merged = mergedCreates.find(
              (row) =>
                row.fileId === id &&
                row.path === target &&
                row.sha === digest &&
                row.size === recreated.length
            )
            // A rename records these exact bytes at its pending destination.
            // A later head can replace them if the tracked bytes remain in history.
            if (
              interrupted.path === target &&
              interrupted.size === recreated.length &&
              interrupted.sha === digest
            ) {
              expect(
                new Uint8Array(await makeClient().versionBytes(id, original.version_id))
              ).toEqual(recreated)
            } else if (
              !peer &&
              merged &&
              ![...fs.snapshot()].some(
                ([name, body]) =>
                  !name.startsWith('.abele-sync/') && Buffer.from(body).equals(recreated)
              )
            ) {
              // An independent recreation was uploaded. Newer-wins for a
              // standalone attachment may leave the accepted bytes in history.
              const history = makeClient()
              const version = (await history.versions(merged.fileId)).find(
                (row) => row.sha === digest && row.size === recreated.length
              )
              expect(version).toBeDefined()
              expect(
                new Uint8Array(await history.versionBytes(merged.fileId, version!.version_id))
              ).toEqual(recreated)
            } else {
              expect(
                [...fs.snapshot()]
                  .filter(([name]) => !name.startsWith('.abele-sync/'))
                  .map(([, body]) => body)
              ).toContainEqual(recreated)
            }
          }
          if (local === 'edit' || local === 'recreate different' || beforeMove) {
            const bodies = []
            for (const [name, body] of fs.snapshot()) {
              if (
                checkpoint === 'move' ||
                capturedIdentity === undefined ||
                (await fs.fileIdentity(name)) !== capturedIdentity
              )
                bodies.push(body)
            }
            expect(bodies).toContainEqual(bytes(edited))
            if (
              (recoverFromHead && movesSource) ||
              extra === 'coordinated recovery' ||
              checkpoint === 'move' ||
              (intent === 'rename' && local === 'recreate different')
            ) {
              const published = await Promise.all(
                manifest.items.map(async (row) => new Uint8Array(await remote.content(row.file_id)))
              )
              expect(published).toContainEqual(bytes(edited))
            }
          }
          expect(held).toBe(0)
          expect(await state.metadataKeys('pull-write:')).toEqual([])
          if (recoverFromHead) {
            expect(await currentHeadOwners(state)).toEqual(new Map())
            expect(withdrawalObserved).toBe(false)
          }
          if (intent === 'removal' || intent === 'eviction')
            expect(await state.metadataKeys('removal-decision:')).toEqual([])
          if (intent === 'eviction') expect(await state.metadataKeys('pull-evict:')).toEqual([])
          expect(fs.stages.size).toBe(0)
          const live = [...fs.snapshot().keys()].filter((name) => !name.startsWith('.abele-sync/'))
          const expectedPaths = manifest.items.map((row) => row.path).sort()
          expect(live.sort()).toEqual(expectedPaths)
          const ledgerPaths = []
          for await (const row of state.all()) ledgerPaths.push(row.path)
          expect(ledgerPaths.sort()).toEqual(expectedPaths)
          for (const row of manifest.items) {
            expect(await state.byFileId(row.file_id)).toMatchObject({ versionId: row.version_id })
            expect(await fs.read(row.path)).toEqual(
              new Uint8Array(await remote.content(row.file_id))
            )
          }
          if (checkpoint === 'move' || (intent === 'rename' && local === 'recreate different')) {
            await engine.stop()
            scheduler.crash()
            fs = fs.reopen()
            state = state.reopen()
          }
        }
      } catch (error) {
        const disk = await fs.traceSnapshot()
        const serverHead = await remote.manifest().catch(String)
        const scopedHead =
          peerToken === server.token
            ? undefined
            : await new V2SyncClient(peerToken, server.fetch).manifest().catch(String)
        const detail = `${String(error)}
${JSON.stringify({ effects, requests, disk, serverHead, scopedHead })}`
        throw new Error(detail, { cause: error })
      } finally {
        await engine.stop()
        await server.close()
      }
    },
    120_000
  )
}
