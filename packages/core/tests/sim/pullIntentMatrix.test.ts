import { expect, it } from 'vitest'
import { AbeleError, type CommitOp } from '@abele/sync-protocol'
import { V2SyncClient } from '@abele/sync-server/tests/helpers/v2SyncClient.js'
import { SyncEngine, V2EngineClient, decodePullIntent, selectiveDefaults } from '../../src/index.js'
import { ExpectedWrites } from '../../src/echo.js'
import { PullPlacer } from '../../src/pullPlace.js'
import { sha256 } from '../../src/hash.js'
import { DurableStateStore } from './durableState.js'
import { SimScheduler } from './scheduler.js'
import { simServer } from './server.js'
import { MemoryStreamingFS } from './streamingMemoryFs.js'

const remoteEvents = ['update', 'move', 'delete', 'restore', 'replacement', 'withdrawal'] as const
const localEvents = ['nothing', 'edit', 'recreate equal', 'recreate different', 'delete'] as const
const cells = (
  ['update', 'move', 'create', 'removal', 'rename', 'installed update', 'eviction'] as const
).flatMap((intent) =>
  (['buffered', 'streamed'] as const).flatMap((mode) =>
    remoteEvents.flatMap((remote) => localEvents.map((local) => ({ intent, mode, remote, local })))
  )
)

// Same-path update intents do not record the base object's identity.
const losesEqualRecreation = {
  buffered: ['update', 'move', 'withdrawal'],
  streamed: ['update', 'move', 'delete', 'replacement', 'withdrawal'],
}
const createLosesEqualRecreation = ['update', 'replacement', 'withdrawal']
const removalLosesEqualRecreation = ['update', 'withdrawal']
const installedUpdateLosesEqualRecreation = ['update', 'withdrawal']
const renameWithdrawalFailures = ['edit', 'recreate equal', 'recreate different']
const moveFailures = {
  buffered: {
    'recreate equal': ['update', 'replacement', 'withdrawal'],
    edit: ['update', 'restore', 'withdrawal'],
    'recreate different': ['update', 'restore', 'withdrawal'],
  },
  streamed: {
    'recreate equal': ['update', 'move', 'replacement', 'withdrawal'],
    edit: ['update', 'move', 'restore', 'withdrawal'],
    'recreate different': ['update', 'move', 'restore', 'withdrawal'],
  },
}
for (const { intent, mode, remote: event, local } of cells) {
  const known =
    intent === 'update'
      ? local === 'recreate equal' && losesEqualRecreation[mode].includes(event)
      : intent === 'create'
        ? local === 'recreate equal' && createLosesEqualRecreation.includes(event)
        : intent === 'removal'
          ? local === 'recreate equal' && removalLosesEqualRecreation.includes(event)
          : intent === 'rename'
            ? event === 'withdrawal' && renameWithdrawalFailures.includes(local)
            : intent === 'installed update'
              ? local === 'recreate equal' && installedUpdateLosesEqualRecreation.includes(event)
              : intent === 'move' &&
                local !== 'nothing' &&
                local !== 'delete' &&
                moveFailures[mode][local].includes(event)
  const test = known ? it.fails : it
  const name = `settles an interrupted ${mode} ${intent} after remote ${event} and local ${local}`
  test(
    known ? `BUG: ${name}` : name,
    async () => {
      const scheduler = new SimScheduler(1)
      const server = await simServer(new SimScheduler(1), { memoryDatabase: true })
      const remote = new V2SyncClient(server.token, server.fetch)
      const path = 'file.bin'
      const movesSource = intent === 'move' || intent === 'rename'
      const target = movesSource ? 'target.bin' : path
      const moved = 'moved.bin'
      const bytes = (text: string) => new TextEncoder().encode(text)
      const base = intent === 'create' ? 'interrupted' : 'original'
      const pending = 'interrupted'
      const edited = 'local bytes'
      let fs = new MemoryStreamingFS(scheduler)
      let state = new DurableStateStore(scheduler)
      let withdrawn: string | undefined
      const sent: CommitOp[] = []
      const open = () => {
        const client = new V2EngineClient(server.token, { fetch: server.fetch })
        const send = client.commitRaw.bind(client)
        const download = client.openVersion.bind(client)
        const versionBytes = client.versionBytes.bind(client)
        const checkVersion = (version: string) => {
          if (version === withdrawn) throw new AbeleError('not_found', 'version withdrawn')
        }
        client.openVersion = async (...args) => {
          checkVersion(args[1])
          return download(...args)
        }
        client.versionBytes = async (...args) => {
          checkVersion(args[1])
          return versionBytes(...args)
        }
        client.commitRaw = (...args) => {
          sent.push(...args[0])
          return send(...args)
        }
        return new SyncEngine({
          client,
          fs,
          state,
          // A same-content rename needs no download. Vary the download mode on
          // restart, when later remote events may require new bytes.
          prefetchBytes:
            mode === 'buffered' || (intent === 'rename' && scheduler.epoch === 0) ? 64 : 0,
          selective: selectiveDefaults(),
          deleteGuard: false,
        })
      }
      let engine = open()
      try {
        const commit = async (op: CommitOp) => {
          const result = (await remote.commit([op])).results[0]
          if (result?.status !== 'applied') throw new Error(`remote ${op.op} failed`)
          return result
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
        const conditional = fs.conditionalFile.bind(fs)
        fs.conditionalFile = async (op) => {
          const bufferedInstall =
            mode === 'buffered' && op.path === target && op.effect.kind === 'write'
          if (bufferedInstall && intent !== 'installed update' && intent !== 'removal') crash()
          const applied = await conditional(op)
          if (bufferedInstall && applied && intent === 'installed update') crash()
          if (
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
          if (mode === 'streamed' && intent === 'installed update') {
            const install = stage.commit
            stage.commit = async (signal) => {
              await install(signal)
              crash()
            }
          } else if (mode === 'streamed' && event === 'withdrawal' && intent !== 'move') {
            const append = stage.append
            stage.append = async (offset, chunk, signal) => {
              await append(offset, chunk.subarray(0, 1), signal)
              crash()
            }
          } else if (mode === 'streamed') stage.commit = async () => crash()
          return stage
        }
        if (intent === 'eviction') {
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
        const key = `pull-write:${id}`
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
          expect(fs.stages.size).toBe(mode === 'streamed' && intent !== 'rename' ? 1 : 0)
          if (intent === 'rename') {
            expect(recorded.stageId).toBeUndefined()
            expect(recorded.receiptId).toBeUndefined()
            expect(recorded.sourceIdentity).toBe(await fs.fileIdentity(target))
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
          } else expect(await fs.read(target)).toEqual(bytes(base))
          if (movesSource) expect(await fs.stat(path)).toBeNull()
        }
        // A tombstone must be restored before it can be updated, moved or deleted again.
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
        if (local === 'delete' || local.startsWith('recreate')) await fs.remove(target)
        if (local === 'edit' || local === 'recreate different')
          await fs.writeAtomic(target, bytes(edited), scheduler.now())
        const equal = intent === 'installed update' ? pending : base
        if (local === 'recreate equal')
          await fs.writeAtomic(
            target,
            bytes(equal),
            intent === 'installed update' ? interrupted.mtime : 1
          )

        engine = open()
        let held = 0
        for (let round = 0; round < 4; round++) {
          const report = await engine.sync()
          held = report.pull.held.length + (report.secondPull?.held.length ?? 0)
        }
        const manifest = await remote.manifest()
        expect(
          sent.filter((op) => op.op === 'delete' && (local !== 'delete' || op.file_id !== id))
        ).toEqual([])
        if (local === 'nothing') expect(sent).toEqual([])
        if (local === 'edit' || local.startsWith('recreate')) {
          const expected = bytes(local === 'recreate equal' ? equal : edited)
          const bodies = []
          for (const [name, body] of fs.snapshot()) {
            if (
              capturedIdentity === undefined ||
              (await fs.fileIdentity(name)) !== capturedIdentity
            )
              bodies.push(body)
          }
          expect(bodies).toContainEqual(expected)
        }
        expect(held).toBe(0)
        expect(await state.metadataKeys('pull-write:')).toEqual([])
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
          expect(await fs.read(row.path)).toEqual(new Uint8Array(await remote.content(row.file_id)))
        }
      } finally {
        await engine.stop()
        await server.close()
      }
    },
    120_000
  )
}
