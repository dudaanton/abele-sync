import { expect, it, vi } from 'vitest'
import { V2SyncClient } from '@abele/sync-server/tests/helpers/v2SyncClient.js'
import { DurableStateStore } from './durableState.js'
import { SimScheduler, EpochError } from './scheduler.js'
import { lookupPublication, savePublication } from './peerHost.js'
import { simServer } from './server.js'
import { MemoryStreamingFS } from './streamingMemoryFs.js'
import { sha256 } from '../../src/hash.js'
import { lookupReconciliation, releaseReconciliation } from '../../src/pullReconciliation.js'
import { GENERATION_KEY } from '../../src/restoreGeneration.js'
import {
  SyncEngine,
  V2EngineClient,
  selectiveDefaults,
  commitRemoval,
  recoverRemovals,
  retentionSnapshot,
  decodePullIntent,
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
const key = 'experiment:effect'
const publication = 'experiment:publication'
const encode = (s: string) => new TextEncoder().encode(s)

for (const variant of cases) {
  it.each(cuts)(`stopped owner / ${variant} / second cut %s`, async (cut) => {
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
      const copy = '.abele-sync/experiment-local'
      const original = await commit({
        op: 'create',
        path: old,
        ...(await remote.upload(Buffer.from('X'))),
        mtime: 1,
      })
      const id = original.file_id
      const sha = await sha256(encode('X'))
      const client = new V2EngineClient(token, { fetch: server.fetch })
      const pushes = vi.spyOn(client, 'commitRaw')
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
      const restriction = {
        owner: 'A',
        generation,
        scopeId: scope?.file_id ?? null,
        revision: 1,
        id,
        old,
        next: capture ? old : next,
        sha,
        identity: (await hostFiles().fileIdentity?.(old)) ?? null,
        artifact: null as string | null,
      }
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
        if (capture) restriction.artifact = op.effect.to
        await a.setMeta(key, JSON.stringify(restriction))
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
      await expect(stopped.getMeta(key)).rejects.toBeInstanceOf(EpochError)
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
      if (
        cut === 'none' ||
        cut === 'restricted' ||
        cut === 'published' ||
        cut === 'adopted' ||
        cut === 'released'
      ) {
        const queue = peerEffectQueue()
        let productionCut = false
        const crash = () => {
          if (productionCut) return
          productionCut = true
          clock.crash()
        }
        const head = authoritativeHead.items.find((row) => row.file_id === id)
        const run = async (side: 'A' | 'B') => {
          const state = side === 'A' ? a : b
          const other = side === 'A' ? b : a
          const disk = hostFiles()
          const client = new V2EngineClient(token, { fetch })
          const transaction = state.transaction.bind(state)
          if (side === 'A' && (cut === 'adopted' || cut === 'released')) {
            state.transaction = (work) =>
              transaction(async (tx) => {
                const result = await work(tx)
                if (productionCut) return result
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
          try {
            await active.sync()
          } catch (error) {
            if (!(error instanceof EpochError) || clock.epoch === epoch) throw error
          } finally {
            await active.stop()
            state.transaction = transaction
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
        expect(productionCut).toBe(cut !== 'none')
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
        if (restriction.artifact) {
          expect(await fs.read(restriction.artifact)).toEqual(encode('X'))
          expect(await retentionSnapshot(fs)).toContainEqual(
            expect.objectContaining({ victim: restriction.artifact, phase: 'committed' })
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
        return
      }
      let cutFired = false
      let ownerResumed = false
      const boundary = async (name: (typeof cuts)[number]) => {
        trace.push({ name, ownerResumed, disk: await fs.traceSnapshot() })
        if (String(name) === cut && !cutFired) {
          cutFired = true
          clock.crash()
          clock.fence(clock.epoch - 1)
        }
      }
      const download = async (version: string) => {
        trace.push({ download: version })
        return new Uint8Array(await reader.content(id, version))
      }
      // The resolver has no scanner or mutation authority over the remote.
      // Its publication is the durable handoff back to the stopped owner.
      const resolve = async () => {
        const image = await a.getMeta(key)
        const settled = await b.getMeta(publication)
        if (!image || settled) return
        const registered = await lookupReconciliation([a], { path: old })
        expect(registered).toMatchObject({ status: 'unresolved', records: [{ fileId: id }] })
        const effect = JSON.parse(image) as typeof restriction
        expect(effect).toEqual(restriction)
        expect(await b.getMeta(GENERATION_KEY)).toBe(effect.generation)
        expect(effect.scopeId).toBe(scope?.file_id ?? null)
        expect(await b.byFileId(id)).toEqual(base)
        trace.push({
          connection: 'B',
          effect,
          ordinaryBaseline: base,
          oldPresent: !!(await fs.stat(old)),
        })
        // Observe what B would infer from its own baseline and the disk alone.
        // Then exercise the same scanner with both names fenced by the host lookup.
        const ordinary = await scan(hostFiles(), b, { excluded: privatePath }, { readOnly: true })
        const protectedScan = await scan(
          hostFiles(),
          b,
          {
            excluded: (path) => privatePath(path) || path === effect.old || path === effect.next,
          },
          { readOnly: true }
        )
        trace.push({ ordinaryOps: ordinary.ops, restrictedOps: protectedScan.ops })
        if (variant === 'both absent' || capture)
          expect(ordinary.ops).toContainEqual(
            expect.objectContaining({ op: 'delete', file_id: id })
          )
        expect(protectedScan.ops).toEqual([])
        await boundary('restricted')
        const manifest = await reader.manifest()
        expect(manifest.next).toBeNull()
        const row = manifest.items.find((item) => item.file_id === effect.id)
        if (row?.kind === 'directory') throw new Error('restricted identity became a directory')
        const expected = row ? await download(row.version_id) : null
        if (row && expected) expect(await sha256(expected)).toBe(row.sha)
        for (const path of new Set([effect.old, effect.next])) {
          if (!(await fs.stat(path))) continue
          const body = await fs.read(path)
          const hash = await sha256(body)
          if (path === row?.path && hash === row.sha) continue
          if (hash !== effect.sha) {
            // Reserve a private destination before exposing any changed bytes.
            await b.setMeta('experiment:copy', copy)
            await boundary('copy reserved')
            if (await fs.stat(copy)) expect(await fs.read(copy)).toEqual(body)
            else await fs.writeAtomic(copy, body, 3)
            await boundary('preserved')
          }
          await fs.remove(path)
        }
        if (row && expected) await fs.writeAtomic(row.path, expected, row.mtime)
        await boundary('placed')
        const entry = row
          ? {
              ...base,
              path: row.path,
              wirePath: row.path,
              versionId: row.version_id,
              sha: row.sha!,
              size: row.size!,
              mtime: row.mtime,
            }
          : null
        await b.transaction(async (tx) => {
          await tx.delete(old)
          if (entry) await tx.put(entry)
          await tx.setMeta!(
            'experiment:publication',
            JSON.stringify({ revision: effect.revision, entry })
          )
        })
        await boundary('published')
      }
      const adopt = async () => {
        const evidence = JSON.parse((await b.getMeta(publication))!) as {
          revision: number
          entry: typeof base | null
        }
        expect(evidence.revision).toBe(restriction.revision)
        if (!(await a.getMeta(key))) return
        await a.transaction(async (tx) => {
          await tx.delete(old)
          if (evidence.entry) await tx.put(evidence.entry)
          if (capture) await commitRemoval(tx, base, fs)
        })
        await boundary('adopted')
        const pullKey = `pull-write:${id}`
        const pending = await a.getMeta(pullKey)
        if (pending) {
          const intent = decodePullIntent(pending, id)
          if (intent.stageId) await fs.discardStage(intent.stageId)
          if (intent.receiptId) await fs.discardInstallation(intent.receiptId)
        }
        if (capture) await recoverRemovals(fs, a)
        await boundary('cleaned')
        await a.transaction(async (tx) => {
          if (pending) {
            const intent = decodePullIntent(pending, id)
            if (intent.restriction) await releaseReconciliation(tx, id, intent.restriction)
          }
          await tx.setMeta!(pullKey, null)
          await tx.setMeta!(key, null)
        })
        await boundary('released')
      }
      for (let cycle = 0; cycle < 3; cycle++) {
        try {
          await resolve()
          expect(await b.getMeta(publication)).not.toBeNull()
          if (!ownerResumed) {
            expect(await a.byFileId(id)).toEqual(base)
            ownerResumed = true
          }
          await adopt()
          break
        } catch (error) {
          if (!(error instanceof EpochError)) throw error
          ;[fs, a, b] = [fs.reopen(), a.reopen(), b.reopen()]
        }
      }
      expect(cutFired).toBe(local || !['copy reserved', 'preserved'].includes(cut))
      expect(await a.getMeta(key)).toBeNull()
      expect(await lookupReconciliation([a], { fileId: id })).toEqual({ status: 'none' })
      const finalManifest = await reader.manifest()
      expect(finalManifest).toEqual(authoritativeHead)
      expect(pushes).not.toHaveBeenCalled()
      expect(downloads).not.toContain(withdrawn)
      const final = finalManifest.items.find((row) => row.file_id === id)
      expect(await a.byFileId(id)).toEqual(await b.byFileId(id))
      if (final) {
        expect(await b.byFileId(id)).toMatchObject({ versionId: final.version_id })
        expect(await fs.read(final.path)).toEqual(encode('Z'))
      } else {
        expect(await b.byFileId(id)).toBeNull()
        expect(await fs.stat(old)).toBeNull()
        expect(await fs.stat(next)).toBeNull()
      }
      expect(
        (await scan(hostFiles(), b, { excluded: privatePath }, { readOnly: true })).ops
      ).toEqual([])
      if (local) expect(await fs.read(copy)).toEqual(encode('L'))
      expect(await a.getMeta(`pull-write:${id}`)).toBeNull()
      expect(fs.stages.size).toBe(0)
      if (restriction.artifact) {
        expect(await fs.read(restriction.artifact)).toEqual(encode('X'))
        expect(await retentionSnapshot(fs)).toContainEqual(
          expect.objectContaining({ victim: restriction.artifact, phase: 'committed' })
        )
        expect(await a.metadataKeys('removal-decision:')).toEqual([])
      }
      expect(trace).toContainEqual(
        expect.objectContaining({ connection: 'B', effect: restriction })
      )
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
