import { expect, it } from 'vitest'
import {
  applyStaged,
  ExpectedWrites,
  peerEffectQueue,
  sha256,
  type EngineClient,
} from '../../src/index.js'
import {
  PeerBaselines,
  type PeerPublicationRecord,
  type PeerPublications,
} from '../../src/peerPublications.js'
import { MemoryStreamingFS } from './streamingMemoryFs.js'
import { DurableStateStore } from './durableState.js'
import { SimScheduler } from './scheduler.js'
import { lookupPublication, savePublication } from './peerHost.js'

it('settles an accepted streaming installation after its parallel placement is cancelled', async () => {
  const scheduler = new SimScheduler(1)
  const fs = new MemoryStreamingFS(scheduler)
  const state = new DurableStateStore(scheduler)
  const controller = new AbortController()
  const begin = fs.beginAtomicWrite.bind(fs)
  fs.beginAtomicWrite = async (...args) => {
    const stage = await begin(...args)
    const commit = stage.commit.bind(stage)
    stage.commit = async (signal) => {
      await commit(signal)
      controller.abort()
    }
    return stage
  }
  const entry = await row()
  const client = {
    openVersion: async () => ({
      size: 1,
      read: async () => bytes,
      assertUnchanged: async () => {},
      close: async () => {},
    }),
  } as unknown as EngineClient
  await expect(
    applyStaged(
      client,
      fs,
      state,
      [
        {
          seq: 1,
          file_id: entry.fileId,
          version_id: entry.versionId,
          path: entry.path,
          prev_path: null,
          op: 'create',
          kind: 'attachment',
          sha: entry.sha,
          size: entry.size,
          mtime: entry.mtime,
          actor: { kind: 'system', id: 'test', name: 'test' },
          at: '',
        },
      ],
      {
        expected: new ExpectedWrites(),
        dirty: new Set(),
        filter: { excluded: () => false },
        prefetchBytes: 0,
        placementConcurrency: 2,
        signal: controller.signal,
        peerPublications: {
          withEffectTurn: peerEffectQueue(),
          lookup: async () => ({ status: 'none' }),
        },
      }
    )
  ).rejects.toThrow('sync stopped')
  expect(await state.byFileId(entry.fileId)).toMatchObject(entry)
  expect(await state.getMeta('pull-write:f')).toBeNull()
  expect(await state.getMeta('pull-cleanup-head')).not.toBeNull()
})

it('lets a peer publish while a competing streaming download is private', async () => {
  const scheduler = new SimScheduler(1)
  const fs = new MemoryStreamingFS(scheduler)
  const ledgers = [new DurableStateStore(scheduler), new DurableStateStore(scheduler)]
  const withEffectTurn = peerEffectQueue()
  let release!: () => void
  const paused = new Promise<void>((resolve) => {
    release = resolve
  })
  let started!: () => void
  const reading = new Promise<void>((resolve) => {
    started = resolve
  })
  const entry = await row()
  const apply = (index: number) => {
    const state = ledgers[index]!
    const client = {
      openVersion: async () => ({
        size: 1,
        read: async () => {
          if (index === 0) {
            started()
            await paused
          }
          return bytes
        },
        assertUnchanged: async () => {},
        close: async () => {},
      }),
    } as unknown as EngineClient
    return applyStaged(
      client,
      fs,
      state,
      [
        {
          seq: 1,
          file_id: entry.fileId,
          version_id: entry.versionId,
          path: entry.path,
          prev_path: null,
          op: 'create',
          kind: 'attachment',
          sha: entry.sha,
          size: entry.size,
          mtime: entry.mtime,
          actor: { kind: 'system', id: 'test', name: 'test' },
          at: '',
        },
      ],
      {
        expected: new ExpectedWrites(),
        dirty: new Set(),
        filter: { excluded: () => false },
        prefetchBytes: 0,
        peerPublications: {
          withEffectTurn,
          lookup: (key) => lookupPublication(fs, ledgers[1 - index]!, key),
          record: (tx, record) => savePublication(fs, tx, record),
        },
      }
    )
  }
  const first = apply(0)
  try {
    await Promise.race([reading, first])
    expect(await ledgers[0]!.metadataKeys('pull-private:')).toHaveLength(1)
    expect(await ledgers[0]!.getMeta('pull-write:f')).toBeNull()
    expect((await apply(1)).applied).toBe(1)
  } finally {
    release()
    await first
  }
  expect(await fs.read(entry.path)).toEqual(bytes)
  expect(fs.stages.size).toBe(0)
  expect(await ledgers[0]!.metadataKeys('pull-private:')).toEqual([])
  expect(await ledgers[0]!.getMeta('pull-write:f')).toBeNull()
})

const bytes = new Uint8Array([1])
const row = async () => ({
  path: 'x.bin',
  wirePath: 'x.bin',
  fileId: 'f',
  versionId: 'v1',
  sha: await sha256(bytes),
  size: 1,
  mtime: 1,
})

it.each(['create', 'move', 'interrupted', 'newer'])(
  'retires a held %s download superseded by a peer',
  async (op) => {
    const scheduler = new SimScheduler(1)
    const fs = new MemoryStreamingFS(scheduler)
    const state = new DurableStateStore(scheduler)
    let publisher = new DurableStateStore(scheduler)
    const entry = { ...(await row()), versionId: op === 'newer' ? 'v3' : 'v2' }
    const base =
      op === 'move' ? { ...entry, path: 'old.bin', wirePath: 'old.bin', versionId: 'v1' } : null
    if (base) await state.put(base)
    const stage = await fs.beginAtomicWrite('x.bin', 1, null)
    if (op !== 'interrupted') {
      await stage.append(0, bytes)
      await stage.seal(entry)
    }
    await state.setMeta(
      'pull-write:f',
      JSON.stringify({
        fileId: 'f',
        seq: 2,
        versionId: 'v2',
        target: 'x.bin',
        wirePath: 'x.bin',
        from: base?.path ?? null,
        base,
        sha: entry.sha,
        size: 1,
        mtime: 1,
        stageId: stage.id,
        heldOrder: op === 'interrupted' ? undefined : 1,
      })
    )
    await fs.writeAtomic('x.bin', bytes, 1)
    await publisher.transaction(async (tx) => {
      await tx.put(entry)
      await tx.setMeta!(
        'host-publication:f',
        JSON.stringify({
          status: 'published',
          entry,
          seq: op === 'newer' ? 3 : 2,
          generation: null,
          object: await fs.fileIdentity('x.bin'),
        })
      )
    })
    scheduler.crash()
    publisher = publisher.reopen()
    const reopened = fs.reopen()
    const ledger = state.reopen()
    const port: PeerPublications = {
      withEffectTurn: peerEffectQueue(),
      async lookup(key) {
        const saved = JSON.parse((await publisher.getMeta('host-publication:f'))!) as Extract<
          PeerPublicationRecord,
          { status: 'published' }
        > & { object: string }
        if ('path' in key ? key.path !== saved.entry.path : key.fileId !== saved.entry.fileId)
          return { status: 'none' }
        if (saved.object !== (await reopened.fileIdentity(saved.entry.path)))
          return { status: 'unavailable' }
        return { ...saved, observed: (await reopened.stat(saved.entry.path))!, revision: 'v2' }
      },
    }
    await new PeerBaselines(port, reopened, ledger, { excluded: () => false }).reconcile({
      fileId: 'f',
    })
    expect(await ledger.byFileId('f')).toMatchObject(entry)
    expect(await ledger.getMeta('pull-write:f')).toBeNull()
    expect(reopened.stages.has(stage.id)).toBe(false)
  }
)

it('commits a reopened held stage and settles its intent in the same turn', async () => {
  const scheduler = new SimScheduler(1)
  const fs = new MemoryStreamingFS(scheduler)
  const state = new DurableStateStore(scheduler)
  const entry = await row()
  const stage = await fs.beginAtomicWrite(entry.path, entry.mtime, null)
  await stage.append(0, bytes)
  await stage.seal(entry)
  await state.setMeta(
    'pull-write:f',
    JSON.stringify({
      fileId: entry.fileId,
      seq: 1,
      versionId: entry.versionId,
      target: entry.path,
      wirePath: entry.wirePath,
      from: null,
      base: null,
      sha: entry.sha,
      size: entry.size,
      mtime: entry.mtime,
      stageId: stage.id,
      heldOrder: 1,
    })
  )
  scheduler.crash()
  const disk = fs.reopen()
  const ledger = state.reopen()
  const turn = peerEffectQueue()
  let inTurn = false
  let committed = false
  const reopen = disk.reopenStage.bind(disk)
  disk.reopenStage = async (id) => {
    const stage = await reopen(id)
    const commit = stage.commit.bind(stage)
    stage.commit = async (signal) => {
      expect(inTurn).toBe(true)
      await commit(signal)
      committed = true
    }
    return stage
  }
  const client = {
    openVersion: async () => {
      throw new Error('unexpected download')
    },
  } as unknown as EngineClient
  const report = await applyStaged(
    client,
    disk,
    ledger,
    [
      {
        seq: 1,
        file_id: entry.fileId,
        version_id: entry.versionId,
        path: entry.path,
        prev_path: null,
        op: 'create',
        kind: 'attachment',
        sha: entry.sha,
        size: entry.size,
        mtime: entry.mtime,
        actor: { kind: 'system', id: 'test', name: 'test' },
        at: '',
      },
    ],
    {
      expected: new ExpectedWrites(),
      dirty: new Set(),
      filter: { excluded: () => false },
      prefetchBytes: 0,
      peerPublications: {
        withEffectTurn: (work, signal) =>
          turn(async () => {
            inTurn = true
            try {
              return await work()
            } finally {
              inTurn = false
            }
          }, signal),
        lookup: async () => ({ status: 'none' }),
        record: async () => {
          expect(inTurn).toBe(true)
          expect(committed).toBe(true)
        },
      },
    }
  )
  expect(report.applied).toBe(1)
  expect(await disk.read(entry.path)).toEqual(bytes)
  expect(await ledger.getMeta('pull-write:f')).toBeNull()
})
