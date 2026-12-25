import { expect, it, vi } from 'vitest'
import type { CommitOp } from '@abele/sync-protocol'
import { V2SyncClient } from '@abele/sync-server/tests/helpers/v2SyncClient.js'
import { DurableStateStore } from './durableState.js'
import { SimScheduler, EpochError } from './scheduler.js'
import { lookupPublication, savePublication } from './peerHost.js'
import { simServer } from './server.js'
import { MemoryStreamingFS } from './streamingMemoryFs.js'
import { sha256 } from '../../src/hash.js'
import { lookupReconciliation, reconciliationById } from '../../src/pullReconciliation.js'
import { GENERATION_KEY } from '../../src/restoreGeneration.js'
import { DEPARTURE_MARK, loadDepartureMarks } from '../../src/departureMarks.js'
import {
  SyncEngine,
  V2EngineClient,
  selectiveDefaults,
  retentionSnapshot,
  scan,
  peerEffectQueue,
  type FileSystem,
} from '../../src/index.js'

const cases = [
  'source recreated',
  'destination edited',
  'both absent',
  'deleted',
  'departed',
  'no identity',
  'capture',
] as const
const cuts = [
  'none',
  'restricted',
  'copy reserved',
  'preserved',
  'placed',
  'published',
  'adopted',
  'cleaned',
  'released',
] as const
const encode = (s: string) => new TextEncoder().encode(s)

for (const variant of cases) {
  for (const cut of cuts) {
    // BUG: Recovery can upload old moved bytes under a new ID after a scope departure.
    const duplicatesDeparture =
      variant === 'departed' &&
      ['none', 'restricted', 'copy reserved', 'preserved', 'placed', 'cleaned'].includes(cut)
    const test = duplicatesDeparture ? it.fails : it
    test(`stopped owner / ${variant} / second cut ${cut}`, async () => {
      const clock = new SimScheduler(1)
      const server = await simServer(new SimScheduler(1), { memoryDatabase: true })
      let fs = new MemoryStreamingFS(clock)
      const hostFiles = (): FileSystem =>
        variant === 'no identity'
          ? (Object.create(fs, { fileIdentity: { value: undefined } }) as FileSystem)
          : fs
      let a = new DurableStateStore(clock)
      let b = new DurableStateStore(clock)
      const trace: unknown[] = []
      let engine: SyncEngine | undefined
      const remote = new V2SyncClient(server.token, server.fetch)
      const commit = async (op: Parameters<typeof remote.commit>[0][number]) => {
        const row = (await remote.commit([op])).results[0]!
        if (row.status !== 'applied') throw new Error(JSON.stringify(row))
        return row
      }
      try {
        const scoped = variant === 'departed'
        const scope = scoped ? await commit({ op: 'mkdir', path: 'Shared' }) : null
        const token = scope ? (await remote.share(scope.file_id)).token : server.token
        let withdrawn: string | undefined
        const downloads: string[] = []
        const fetch: typeof server.fetch = (input, init) => {
          const url = new URL(String(input))
          if (url.pathname.endsWith('/content')) {
            const version = url.searchParams.get('version_id')
            if (version) downloads.push(version)
            if (version === withdrawn)
              return Promise.resolve(new Response('withdrawn', { status: 404 }))
          }
          return server.fetch(input, init)
        }
        const reader = new V2SyncClient(token, fetch)
        const old = scoped ? 'Shared/old.bin' : 'old.bin'
        const next = scoped ? 'Shared/new.bin' : 'new.bin'
        const original = await commit({
          op: 'create',
          path: old,
          ...(await remote.upload(Buffer.from('X'))),
          mtime: 1,
        })
        const id = original.file_id
        const sha = await sha256(encode('X'))
        const client = new V2EngineClient(token, { fetch: server.fetch })
        const initialPushes = vi.spyOn(client, 'commitRaw')
        const recoveryPushes: CommitOp[] = []
        engine = new SyncEngine({
          client,
          fs: hostFiles(),
          state: a,
          selective: selectiveDefaults(),
          prefetchBytes: 64,
          deleteGuard: false,
          peerPublications: {
            withEffectTurn: peerEffectQueue(),
            lookup: async () => ({ status: 'none' }),
            reconciliationOwner: 'A',
          },
        })
        await engine.sync()
        const base = (await a.byFileId(id))!
        expect(base).toMatchObject({ versionId: original.version_id, path: old, sha })
        await b.put(base)
        const generation = await a.getMeta(GENERATION_KEY)
        await b.setMeta(GENERATION_KEY, generation)
        const capture = variant === 'capture'
        const moved = capture
          ? original
          : await commit({
              op: 'move',
              file_id: id,
              base_version_id: original.version_id,
              to_path: next,
            })
        const interrupted = capture
          ? await commit({ op: 'delete', file_id: id, base_version_id: original.version_id })
          : await commit({
              op: 'modify',
              file_id: id,
              base_version_id: moved.version_id,
              ...(await remote.upload(Buffer.from('Y'))),
              mtime: 2,
            })
        let artifact: string | undefined
        const conditional = fs.conditionalFile.bind(fs)
        fs.conditionalFile = async (op) => {
          if (
            op.path !== old ||
            op.effect.kind !== 'move' ||
            (capture
              ? !op.effect.to.startsWith('.abele-sync/retained-removals/')
              : op.effect.to !== next)
          )
            return conditional(op)
          if (capture) artifact = op.effect.to
          expect(await lookupReconciliation([a], { path: old })).toMatchObject({
            status: 'unresolved',
            records: [{ connection: 'A', fileId: id }],
          })
          expect(await conditional(op)).toBe(true)
          clock.crash()
          throw new EpochError()
        }
        try {
          await expect(engine.sync()).rejects.toThrow('abandoned epoch')
        } finally {
          await engine.stop()
        }
        expect(clock.epoch).toBe(1)
        const stopped = a
        ;[fs, a, b] = [fs.reopen(), a.reopen(), b.reopen()]
        await expect(stopped.getMeta(`pull-write:${id}`)).rejects.toBeInstanceOf(EpochError)
        const localPath = variant === 'destination edited' ? next : old
        const local = ['source recreated', 'destination edited', 'no identity'].includes(variant)
        if (local) await fs.writeAtomic(localPath, encode('L'), 3)
        if (variant === 'both absent') await fs.remove(next)
        const latest = capture
          ? interrupted
          : await commit({
              op: 'modify',
              file_id: id,
              base_version_id: interrupted.version_id,
              ...(await remote.upload(Buffer.from('Z'))),
              mtime: 4,
            })
        if (variant === 'deleted')
          await commit({ op: 'delete', file_id: id, base_version_id: latest.version_id })
        if (scoped)
          await commit({
            op: 'move',
            file_id: id,
            base_version_id: latest.version_id,
            to_path: 'outside.bin',
          })

        withdrawn = interrupted.version_id
        const authoritativeHead = await reader.manifest()
        const privatePath = (path: string) => path.startsWith('.abele-sync/')
        const queue = peerEffectQueue()
        let productionCut = false
        const crash = () => {
          if (productionCut) return
          productionCut = true
          trace.push({ cut, point: clock.points.at(-1), epoch: clock.epoch })
          clock.crash()
        }
        const head = authoritativeHead.items.find((row) => row.file_id === id)
        const run = async (side: 'A' | 'B') => {
          const state = side === 'A' ? a : b
          const other = side === 'A' ? b : a
          const files = fs
          const conditional = files.conditionalFile.bind(files)
          const discardInstallation = files.discardInstallation.bind(files)
          const discardStage = files.discardStage.bind(files)
          const write = files.writeAtomic.bind(files)
          const afterEffect = (matches: boolean) => {
            if (!matches || productionCut) return
            crash()
            throw new EpochError()
          }
          if (cut === 'placed' || cut === 'preserved') {
            files.conditionalFile = async (op) => {
              const applied = await conditional(op)
              const effect = op.effect
              afterEffect(
                applied &&
                  (cut === 'placed'
                    ? effect.kind === 'write' && op.path === head?.path
                    : effect.kind === 'move' && op.path === localPath && !privatePath(effect.to))
              )
              return applied
            }
          }
          if (cut === 'cleaned') {
            files.discardInstallation = async (key) => {
              await discardInstallation(key)
              afterEffect(true)
            }
            files.discardStage = async (key) => {
              await discardStage(key)
              afterEffect(true)
            }
            files.writeAtomic = async (path, body, mtime) => {
              await write(path, body, mtime)
              afterEffect(
                capture &&
                  path === '.abele-sync/retained-removals/summary.json' &&
                  !(await state.getMeta(`pull-write:${id}`))
              )
            }
          }
          const disk = hostFiles()
          const client = new V2EngineClient(token, { fetch })
          const send = client.commitRaw.bind(client)
          client.commitRaw = (...args) => {
            recoveryPushes.push(...args[0])
            trace.push({ side, pushes: args[0] })
            return send(...args)
          }
          const transaction = state.transaction.bind(state)
          if (
            cut === 'copy reserved' ||
            (side === 'A' && (cut === 'adopted' || cut === 'released'))
          ) {
            state.transaction = (work) =>
              transaction(async (tx) => {
                const result = await work(tx)
                if (productionCut) return result
                if (cut === 'copy reserved') {
                  const record = await reconciliationById(tx, id)
                  if (
                    record?.preservedCopies?.length ||
                    (await tx.getMeta?.(`conflict-copy-move:${id}`))
                  )
                    tx.afterCommit?.(crash)
                  return result
                }
                const entry = await tx.byFileId(id)
                if (
                  (head ? entry?.versionId === head.version_id : entry === null) &&
                  (cut === 'adopted' ||
                    (await lookupReconciliation([tx], { fileId: id })).status === 'none')
                )
                  tx.afterCommit?.(crash)
                return result
              })
          }
          const active = new SyncEngine({
            client,
            fs: disk,
            state,
            selective: selectiveDefaults(),
            deleteGuard: false,
            prefetchBytes: 64,
            now: clock.now,
            peerPublications: {
              withEffectTurn: queue,
              reconciliationOwner: side,
              lookupReconciliation: async (key) => {
                const found = await lookupReconciliation([other], key)
                if (
                  cut === 'restricted' &&
                  !productionCut &&
                  side === 'B' &&
                  found.status === 'unresolved'
                ) {
                  crash()
                  throw new EpochError()
                }
                return found
              },
              lookup: (key) => lookupPublication(disk, other, key, true),
              record: async (tx, publication) => {
                await savePublication(disk, tx, publication)
                const publishedId =
                  publication.status === 'published' ? publication.entry.fileId : publication.fileId
                if (cut === 'published' && publishedId === id && !productionCut)
                  tx.afterCommit?.(crash)
              },
            },
          })
          const epoch = clock.epoch
          trace.push({ side, epoch })
          try {
            await active.sync()
          } catch (error) {
            if (!(error instanceof EpochError) || clock.epoch === epoch) throw error
          } finally {
            await active.stop()
            state.transaction = transaction
            files.conditionalFile = conditional
            files.discardInstallation = discardInstallation
            files.discardStage = discardStage
            files.writeAtomic = write
          }
          if (clock.epoch !== epoch) {
            ;[fs, a, b] = [fs.reopen(), a.reopen(), b.reopen()]
            return true
          }
          return false
        }
        if (await run('B')) await run('B')
        expect(await a.byFileId(id)).toEqual(base)
        for (let attempt = 0; attempt < 4; attempt++) {
          clock.time += 300_001
          await run('A')
          await run('B')
        }
        // An absent head has no public install. Deletion and departure in this
        // fixture own no private file to discard. The other cases have no edit
        // to reserve and preserve as a conflict copy.
        const hasBoundary =
          cut !== 'none' &&
          (cut !== 'placed' || !!head) &&
          (cut !== 'cleaned' || !!head || capture) &&
          (!['copy reserved', 'preserved'].includes(cut) || local)
        expect(productionCut).toBe(hasBoundary)
        if (head) {
          expect(await a.byFileId(id)).toMatchObject({ versionId: head.version_id })
          expect(await b.byFileId(id)).toMatchObject({ versionId: head.version_id })
          expect(await fs.read(head.path)).toEqual(encode('Z'))
        } else {
          expect(await a.byFileId(id)).toBeNull()
          expect(await b.byFileId(id)).toBeNull()
        }
        expect(await lookupReconciliation([a, b], { fileId: id })).toEqual({ status: 'none' })
        expect(await a.getMeta(`pull-write:${id}`)).toBeNull()
        expect(await b.getMeta(`pull-write:${id}`)).toBeNull()
        if (artifact) {
          expect(await fs.read(artifact)).toEqual(encode('X'))
          expect(await retentionSnapshot(fs)).toContainEqual(
            expect.objectContaining({ victim: artifact, phase: 'committed' })
          )
          expect(await a.metadataKeys('removal-decision:')).toEqual([])
        }
        expect(fs.stages.size).toBe(0)
        expect(downloads).not.toContain(withdrawn)
        if (local)
          expect(
            [...fs.snapshot()].filter(([name]) => !privatePath(name)).map(([, bytes]) => bytes)
          ).toContainEqual(encode('L'))
        expect((await reader.manifest()).items.find((row) => row.file_id === id)).toEqual(head)
        expect(initialPushes).not.toHaveBeenCalled()
        const departed = new Set<string>()
        await loadDepartureMarks(b, DEPARTURE_MARK, departed)
        const filter = { excluded: (path: string) => privatePath(path) || departed.has(path) }
        expect((await scan(hostFiles(), b, filter, { readOnly: true })).ops).toEqual([])
        if (local) {
          const localSha = await sha256(encode('L'))
          expect(recoveryPushes).toContainEqual(
            expect.objectContaining({ op: 'create', sha: localSha })
          )
          for (const op of recoveryPushes) {
            // Without identity, both occupied move names are ambiguous. A
            // visible copy of the old destination is intentional preservation.
            if (variant === 'no identity' && op.op === 'create' && op.sha === sha) {
              expect(op.path).toBe(`new (Conflicted copy local ${sha.slice(0, 16)}).bin`)
              continue
            }
            expect(op).toMatchObject({ op: 'create', sha: localSha })
          }
        } else expect(recoveryPushes).toEqual([])
        if (process.env.PULL_RECOVERY_TRACE === '1')
          console.info(JSON.stringify({ variant, cut, trace }))
      } catch (error) {
        throw new Error(JSON.stringify({ variant, cut, trace }), { cause: error })
      } finally {
        await engine?.stop()
        await server.close()
      }
    })
  }
}
