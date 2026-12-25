import { expect, it } from 'vitest'
import type { ChangeItem } from '@abele/sync-protocol'
import {
  ExpectedWrites,
  MemoryStateStore,
  pull,
  peerEffectQueue,
  recoverPendingPullWrites,
  sha256,
  type EngineClient,
  type StateStore,
} from '../../src/index.js'
import type { PeerPublications } from '../../src/peerPublications.js'
import { MemoryStreamingFS } from './streamingMemoryFs.js'
import { SimScheduler } from './scheduler.js'
import { lookupReconciliation } from '../../src/pullReconciliation.js'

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

it('adopts a complete swap only while all of its paths remain unrestricted', async () => {
  const fs = new MemoryStreamingFS(new SimScheduler(1))
  const state = new MemoryStateStore()
  const first = await row()
  const second = { ...first, fileId: 'g', path: 'y.bin', wirePath: 'y.bin' }
  await state.put(first)
  await state.put(second)
  const publications = await Promise.all(
    [
      [first, second],
      [second, first],
    ].map(async ([entry, destination]) => {
      const path = destination!.path
      await fs.writeAtomic(path, bytes, 2)
      return {
        status: 'published' as const,
        entry: { ...entry!, path, wirePath: path, versionId: 'v2', mtime: 2 },
        observed: (await fs.stat(path))!,
        seq: 2,
        generation: null,
        revision: path,
      }
    })
  )
  let checks = 0
  let stable = false
  const { PeerBaselines } = await import('../../src/peerPublications.js')
  const reconcile = () =>
    new PeerBaselines(
      {
        lookup: async (key) =>
          publications.find(({ entry }) =>
            'path' in key ? entry.path === key.path : entry.fileId === key.fileId
          ) ?? { status: 'none' },
        lookupReconciliation: async (key) =>
          !stable && 'path' in key && key.path === second.path && ++checks > 1
            ? { status: 'unavailable' }
            : { status: 'none' },
      },
      fs,
      state,
      { excluded: () => false }
    ).reconcile({ fileId: first.fileId })

  await reconcile()
  expect(await state.byFileId(first.fileId)).toEqual(first)
  expect(await state.byFileId(second.fileId)).toEqual(second)
  stable = true
  await reconcile()
  for (const { entry } of publications) expect(await state.byFileId(entry.fileId)).toEqual(entry)
})

it('defers recovery when the source ownership is unavailable', async () => {
  const fs = new MemoryStreamingFS(new SimScheduler(1))
  const state = new MemoryStateStore()
  const base = await row()
  await fs.writeAtomic(base.path, bytes, 1)
  await state.put(base)
  const stage = await fs.beginAtomicWrite('y.bin', 1, base)
  await stage.append(0, bytes)
  await stage.seal(base)
  const raw = JSON.stringify({
    fileId: 'f',
    seq: 2,
    versionId: 'v2',
    wirePath: 'y.bin',
    target: 'y.bin',
    from: 'x.bin',
    base,
    sha: base.sha,
    size: 1,
    mtime: 1,
    stageId: stage.id,
  })
  await state.setMeta('pull-write:f', raw)
  const peerPublications: PeerPublications = {
    withEffectTurn: peerEffectQueue(),
    lookup: async (key) => ({
      status: 'path' in key && key.path === 'x.bin' ? 'unavailable' : 'none',
    }),
  }
  const opts = { peerPublications }
  const report = await recoverPendingPullWrites(
    fs,
    state,
    ['f'],
    {
      getBlob: async () => bytes,
      openVersion: async () => {
        throw new Error('sealed stage')
      },
    },
    opts
  )
  expect(report.held).toEqual([expect.objectContaining({ file_id: 'f' })])
  expect(await fs.read('x.bin')).toEqual(bytes)
  expect(await fs.stat('y.bin')).toBeNull()
  expect(await state.getMeta('pull-write:f')).toBe(raw)
  expect(fs.stages.has(stage.id)).toBe(true)
})

it('retains a moved source and its intent when the host cannot prove the relocation', async () => {
  const fs = new MemoryStreamingFS(new SimScheduler(1))
  const state = new MemoryStateStore()
  const base = await row()
  await state.put(base)
  await state.setCursor(1)
  const raw = JSON.stringify({
    fileId: base.fileId,
    seq: 2,
    versionId: 'v2',
    wirePath: 'temporary.bin',
    target: 'temporary.bin',
    from: base.path,
    base,
    sha: base.sha,
    size: base.size,
    mtime: base.mtime,
  })
  await state.setMeta('pull-write:f', raw)
  await fs.writeAtomic('temporary.bin', bytes, 1)
  const peerPublications: PeerPublications = {
    withEffectTurn: peerEffectQueue(),
    lookup: async () => ({ status: 'none' }),
  }
  const final: ChangeItem = {
    file_id: base.fileId,
    seq: 3,
    version_id: 'v3',
    path: 'destination.bin',
    prev_path: 'temporary.bin',
    op: 'move',
    sha: base.sha,
    size: base.size,
    mtime: base.mtime,
    actor: { kind: 'system', id: 'test', name: 'test' },
    kind: 'attachment',
    at: '',
  }
  const client = {
    changes: async () => ({ items: [final], next_since: 3, head_seq: 3 }),
    getBlob: async () => {
      throw new Error('an ambiguous move needs ownership evidence')
    },
  } as unknown as EngineClient
  Object.assign(client, {
    manifest: async () => ({ items: [], next: null, head_seq: 2 }),
  })
  await recoverPendingPullWrites(fs, state, ['f'], client, { peerPublications })
  const result = await pull(client, fs, state, {
    peerPublications,
    filter: { excluded: () => false },
    expected: new ExpectedWrites(),
    dirty: new Set(),
  })
  expect(result.held).toEqual([final])
  expect(result.currentHeadUnavailable).toBe(true)
  expect(await state.getMeta('pull-write:f')).toBeNull()
  expect(await lookupReconciliation([state], { path: 'temporary.bin' })).toMatchObject({
    status: 'unresolved',
  })
  expect(await state.byFileId('f')).toEqual(base)
  expect(await fs.read('temporary.bin')).toEqual(bytes)
  expect(await fs.stat('destination.bin')).toBeNull()
})

it.each([1, 2])('keeps a recreated source with byte %s after a completed move', async (byte) => {
  const fs = new MemoryStreamingFS(new SimScheduler(1))
  const state = new MemoryStateStore()
  const base = await row()
  await fs.writeAtomic(base.path, bytes, 1)
  await state.put(base)
  const sourceIdentity = await fs.fileIdentity(base.path)
  await state.setMeta(
    'pull-write:f',
    JSON.stringify({
      fileId: base.fileId,
      seq: 2,
      versionId: 'v2',
      wirePath: 'y.bin',
      target: 'y.bin',
      from: base.path,
      base,
      sha: base.sha,
      size: 1,
      mtime: 1,
      sourceIdentity,
    })
  )
  await fs.move(base.path, 'y.bin')
  const recreated = new Uint8Array([byte])
  await fs.writeAtomic(base.path, recreated, 1)
  await recoverPendingPullWrites(
    fs,
    state,
    ['f'],
    { getBlob: async () => bytes },
    {
      peerPublications: {
        withEffectTurn: peerEffectQueue(),
        lookup: async () => ({ status: 'none' }),
      },
    }
  )
  expect(await fs.read(base.path)).toEqual(recreated)
  expect(await fs.read('y.bin')).toEqual(bytes)
  expect(await state.byFileId('f')).toMatchObject({ path: 'y.bin', versionId: 'v2' })
})

it('retires both unwritten buffered creates despite competing intents', async () => {
  const fs = new MemoryStreamingFS(new SimScheduler(1))
  const states = [new MemoryStateStore(), new MemoryStateStore()]
  const withEffectTurn = peerEffectQueue()
  const key = 'pull-write:f'
  const sha = await sha256(bytes)
  await Promise.all(
    states.map((state, index) =>
      state.setMeta(
        key,
        JSON.stringify({
          fileId: 'f',
          seq: 2,
          versionId: 'v2',
          wirePath: 'y.bin',
          target: 'y.bin',
          from: null,
          base: null,
          sha,
          size: 1,
          mtime: 1,
          receiptId: `receipt-${index}`,
        })
      )
    )
  )
  await Promise.all(
    states.map(async (state, index) => {
      const report = await recoverPendingPullWrites(fs, state, ['f'], undefined, {
        peerPublications: {
          withEffectTurn,
          lookup: async () => ({
            status: (await states[1 - index]!.getMeta(key)) ? 'unavailable' : 'none',
          }),
        },
      })
      expect(report.held).toEqual([])
      expect(await state.getMeta(key)).toBeNull()
    })
  )
  expect(await fs.stat('y.bin')).toBeNull()
})

it.each(['unpublished buffered download', 'installed stage'] as const)(
  'adopts a peer placement over an %s',
  async (kind) => {
    const fs = new MemoryStreamingFS(new SimScheduler(1))
    const state = new MemoryStateStore()
    const base = await row()
    const content = new Uint8Array([2])
    const entry = { ...base, versionId: 'v2', sha: await sha256(content) }
    await state.put(base)
    let stageId: string | undefined
    if (kind === 'installed stage') {
      const stage = await fs.beginAtomicWrite(base.path, 1, null)
      await stage.append(0, content)
      await stage.seal({ sha: entry.sha, size: 1 })
      await stage.commit()
      stageId = stage.id
    } else await fs.writeAtomic(base.path, content, 1)
    await state.setMeta(
      'pull-write:f',
      JSON.stringify({
        fileId: 'f',
        seq: 2,
        versionId: 'v2',
        wirePath: base.path,
        target: base.path,
        from: null,
        base,
        sha: entry.sha,
        size: 1,
        mtime: 1,
        ...(stageId ? { stageId } : { receiptId: 'unwritten' }),
      })
    )
    const observed = (await fs.stat(base.path))!
    const { PeerBaselines } = await import('../../src/peerPublications.js')
    const peers = new PeerBaselines(
      {
        lookup: async () => ({
          status: 'published',
          entry,
          observed,
          seq: 2,
          generation: null,
          revision: 'peer',
        }),
      },
      fs,
      state,
      { excluded: () => false }
    )
    await peers.reconcile({ fileId: 'f' })
    expect(await state.byFileId('f')).toEqual(entry)
    expect(await state.getMeta('pull-write:f')).toBeNull()
    expect(await fs.read(base.path)).toEqual(content)
    expect(fs.stages.size).toBe(0)
  }
)

it('retires an uninstalled move stage after a peer publishes a later destination', async () => {
  const fs = new MemoryStreamingFS(new SimScheduler(1))
  const state = new MemoryStateStore()
  const base = await row()
  const entry = { ...base, path: 'last.bin', wirePath: 'last.bin', versionId: 'v3' }
  await state.put(base)
  const stage = await fs.beginAtomicWrite('middle.bin', base.mtime, base)
  await state.setMeta(
    'pull-write:f',
    JSON.stringify({
      fileId: base.fileId,
      seq: 2,
      versionId: 'v2',
      wirePath: 'middle.bin',
      target: 'middle.bin',
      from: base.path,
      base,
      sha: base.sha,
      size: base.size,
      mtime: base.mtime,
      stageId: stage.id,
      moveCompleted: true,
    })
  )
  await fs.writeAtomic(entry.path, bytes, entry.mtime)
  const observed = (await fs.stat(entry.path))!
  const { PeerBaselines } = await import('../../src/peerPublications.js')
  const peers = new PeerBaselines(
    {
      lookup: async (key) =>
        ('fileId' in key ? key.fileId === entry.fileId : key.path === entry.path)
          ? { status: 'published', entry, observed, seq: 3, generation: null, revision: 'later' }
          : { status: 'none' },
    },
    fs,
    state,
    { excluded: () => false }
  )
  await peers.reconcile({ fileId: entry.fileId })
  expect(await state.byFileId(entry.fileId)).toEqual(entry)
  expect(await state.getMeta('pull-write:f')).toBeNull()
  expect(fs.stages.size).toBe(0)
})

it.each([false, true])(
  'recovers competing buffered pulls (preexisting intents: %s)',
  async (preexisting) => {
    const fs = new MemoryStreamingFS(new SimScheduler(1))
    const pending = 'pull-write:f'
    let recoverExisting = preexisting
    class Ledger extends MemoryStateStore {
      override async transaction<T>(fn: (tx: StateStore) => Promise<T>): Promise<T> {
        const result = await super.transaction(fn)
        if (!recoverExisting && (await this.getMeta(pending))) {
          const peer = states.find((ledger) => ledger !== this)!
          expect(await peer.getMeta(pending)).toBeNull()
        }
        return result
      }
    }
    const states = [new Ledger(), new Ledger()]
    const file = {
      file_id: 'f',
      version_id: 'v2',
      seq: 2,
      path: 'y.bin',
      kind: 'attachment',
      sha: await sha256(bytes),
      size: 1,
      mtime: 1,
    }
    const client = {
      manifest: async () => ({ items: [file], head_seq: 2, next: null }),
      changes: async () => ({ items: [], next_since: 2, head_seq: 2 }),
      getBlob: async () => bytes,
    } as unknown as EngineClient
    if (preexisting) {
      for (const [index, state] of states.entries())
        await state.setMeta(
          pending,
          JSON.stringify({
            fileId: file.file_id,
            versionId: file.version_id,
            seq: file.seq,
            wirePath: file.path,
            target: file.path,
            from: null,
            base: null,
            sha: file.sha,
            size: file.size,
            mtime: file.mtime,
            receiptId: `receipt-${index}`,
          })
        )
    }
    const withEffectTurn = peerEffectQueue()
    const ports: PeerPublications[] = states.map((_, index) => ({
      withEffectTurn,
      lookup: async () => ({
        status:
          recoverExisting && (await states[1 - index]!.getMeta(pending)) ? 'unavailable' : 'none',
      }),
    }))
    const sync = (index: number) =>
      pull(client, fs, states[index]!, {
        peerPublications: ports[index],
        expected: new ExpectedWrites(),
        dirty: new Set(),
        filter: { excluded: () => false },
      })
    const reports = await Promise.all(states.map((_, index) => sync(index)))
    if (!preexisting) {
      expect(await fs.read(file.path)).toEqual(bytes)
      for (const state of states) expect(await state.getMeta(pending)).toBeNull()
    } else {
      expect(reports.map((report) => report.held.length)).toEqual([1, 1])
      expect(await fs.stat(file.path)).toBeNull()
    }
    await Promise.all(
      states.map((state, index) =>
        recoverPendingPullWrites(fs, state, ['f'], client, { peerPublications: ports[index] })
      )
    )
    for (const state of states) expect(await state.getMeta(pending)).toBeNull()
    recoverExisting = false
    await sync(0)
    await sync(1)
    expect(await fs.read(file.path)).toEqual(bytes)
    for (const state of states) expect(await state.byFileId('f')).toMatchObject({ versionId: 'v2' })
  }
)
