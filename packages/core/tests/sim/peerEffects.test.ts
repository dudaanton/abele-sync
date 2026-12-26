import { MemoryStreamingFS } from './streamingMemoryFs.js'
import { SimScheduler } from './scheduler.js'
import { recoverOrphanStages } from '../../src/stageRecovery.js'
import {
  prepareCaptureCohort,
  prepareCaptureOwner,
  retentionSnapshot,
} from '../../src/removalRetention.js'
import { lookupReconciliation } from '../../src/pullReconciliation.js'
import { captureConflictSource, markConflictResidue } from '../../src/conflictResidue.js'
import { expect, it } from 'vitest'
import { peerOwnershipAllowed, type PeerPublications } from '../../src/peerPublications.js'

import {
  ExpectedWrites,
  MemoryFileSystem,
  MemoryStateStore,
  captureRemoval,
  recoverRemovals,
  pull,
  push,
  scan,
  type EngineClient,
  sha256,
} from '../../src/index.js'
import { PushDisk } from '../../src/pushDisk.js'
import { PullPlacer } from '../../src/pullPlace.js'
import { MAX_CHUNK_BYTES } from '../../src/streaming.js'
import { peerEffectQueue } from '../../src/peerEffectQueue.js'
import { keepCopy } from '../../src/conflictCopy.js'

it('rechecks authority in the turn after preparing a conflict copy', async () => {
  const fs = new MemoryFileSystem()
  const state = new MemoryStateStore()
  const bytes = new Uint8Array([1])
  const queue = peerEffectQueue()
  const path = 'original.bin'
  await fs.writeAtomic(path, bytes, 1)
  let reading = false
  let inTurn = false
  const read = fs.read.bind(fs)
  fs.read = async (name) => {
    expect(inTurn).toBe(false)
    reading = true
    return read(name)
  }
  await expect(
    keepCopy(
      {} as EngineClient,
      fs,
      undefined,
      { path, label: '', content: { sha: await sha256(bytes), size: 1, mtime: 1 } },
      {
        state,
        peers: {
          lookup: async () => ({ status: 'none' }),
          withEffectTurn: (work, signal) =>
            queue(async () => {
              inTurn = true
              try {
                return await work()
              } finally {
                inTurn = false
              }
            }, signal),
        },
        authorize: async () => {
          expect(inTurn).toBe(true)
          expect(reading).toBe(true)
          return false
        },
      }
    )
  ).rejects.toThrow('copy authority changed')
  const files = []
  for await (const info of fs.list()) files.push(info.path)
  expect(files).toEqual([path])
})

it.each([false, true])(
  'holds one turn through large removal publication (recreated: %s)',
  async (recreated) => {
    const fs = new MemoryFileSystem()
    const state = new MemoryStateStore()
    const bytes = new Uint8Array(MAX_CHUNK_BYTES + 1)
    const base = {
      path: 'victim.bin',
      wirePath: 'victim.bin',
      fileId: 'old',
      versionId: 'v1',
      sha: await sha256(bytes),
      size: bytes.length,
      mtime: 1,
    }
    await fs.writeAtomic(base.path, bytes, 1)
    await state.put(base)
    const queue = peerEffectQueue()
    let inTurn = false
    const conditional = fs.conditionalFile.bind(fs)
    const saved = new Uint8Array([19])
    fs.conditionalFile = async (op) => {
      expect(inTurn).toBe(true)
      const applied = await conditional(op)
      if (recreated && applied && op.path === base.path) await fs.writeAtomic(base.path, saved, 2)
      return applied
    }
    const placer = new PullPlacer(
      {
        getBlob: async () => {
          throw new Error('unexpected download')
        },
      },
      fs,
      state,
      {
        expected: new ExpectedWrites(),
        dirty: new Set(),
        filter: { excluded: () => false },
        peerPublications: {
          lookup: async () => ({ status: 'none' }),
          withEffectTurn: (work, signal) =>
            queue(async () => {
              inTurn = true
              try {
                return await work()
              } finally {
                inTurn = false
              }
            }, signal),
          async record(tx, publication) {
            expect(inTurn).toBe(true)
            expect(publication.status).toBe('removed')
            expect(await tx.byFileId(base.fileId)).toBeNull()
          },
        },
      },
      sha256
    )
    expect(
      await placer.drop(base, {
        seq: 2,
        file_id: base.fileId,
        version_id: 'v2',
        op: 'delete',
        path: base.path,
        prev_path: null,
        sha: null,
        size: null,
        mtime: null,
        kind: 'attachment',
        actor: { kind: 'system', id: 'test', name: 'test' },
        at: '',
      })
    ).toBe(true)
    if (recreated) expect(await fs.read(base.path)).toEqual(saved)
    else expect(await fs.stat(base.path)).toBeNull()
  }
)

it('holds a push verdict move when its old name now belongs to a peer replacement', async () => {
  const fs = new MemoryFileSystem()
  const state = new MemoryStateStore()
  const data = new Uint8Array([1])
  const base = {
    path: 'old.bin',
    wirePath: 'old.bin',
    fileId: 'old',
    versionId: 'base',
    sha: await sha256(data),
    size: 1,
    mtime: 1,
  }
  await fs.writeAtomic(base.path, data, 1)
  await state.put(base)
  await state.setCursor(5)
  const disk = new PushDisk(
    fs,
    state,
    {
      expected: new ExpectedWrites(),
      peerPublications: {
        withEffectTurn: peerEffectQueue(),
        async lookup(key) {
          if (!('path' in key) || key.path !== base.path) return { status: 'none' }
          return {
            status: 'published',
            entry: { ...base, fileId: 'replacement', versionId: 'new' },
            observed: (await fs.stat(base.path))!,
            seq: 4,
            generation: null,
            revision: 'new',
          }
        },
      },
    },
    sha256,
    new Map()
  )
  expect(await disk.place(base, 'target.bin')).toBe(false)
  expect(await fs.read(base.path)).toEqual(data)
  expect(await fs.stat('target.bin')).toBeNull()
  expect(await state.byFileId('old')).toEqual(base)
})

it('releases the public name of a capture after its only ledger is removed', async () => {
  const fs = new MemoryFileSystem()
  const owner = new MemoryStateStore()
  const survivors = [new MemoryStateStore(), new MemoryStateStore()]
  const original = new Uint8Array([9])
  const base = {
    path: 'victim.bin',
    wirePath: 'victim.bin',
    fileId: 'old',
    versionId: 'v1',
    sha: await sha256(original),
    size: 1,
    mtime: 1,
  }
  await fs.writeAtomic(base.path, original, 1)
  await owner.put(base)
  await prepareCaptureOwner(owner)
  const port = {
    reconciliationOwner: 'owner',
    lookup: async () => ({ status: 'none' }) as const,
  }
  expect(
    await captureRemoval(
      fs,
      owner,
      base,
      async () => true,
      undefined,
      undefined,
      base,
      undefined,
      undefined,
      port
    )
  ).toBe(true)
  const pendingCaptures = { paths: new Set<string>(), fileIds: new Set<string>() }
  const afterRetentionWindow = Date.now() + 8 * 24 * 60 * 60 * 1000
  const recover = (peers: MemoryStateStore[]) =>
    recoverRemovals(fs, survivors[0]!, {
      peerPublications: {
        ...port,
        reconciliationOwner: 'survivor',
        lookupReconciliation: (key) => lookupReconciliation(peers, key),
      },
      pendingCaptures,
      now: () => afterRetentionWindow,
    })
  await recover([owner, survivors[1]!])
  expect(pendingCaptures.paths.has(base.path)).toBe(true)
  pendingCaptures.paths.clear()
  pendingCaptures.fileIds.clear()
  const replacement = new Uint8Array([7])
  await fs.writeAtomic(base.path, replacement, 2)
  await recover([survivors[1]!])
  expect(pendingCaptures.paths.has(base.path)).toBe(false)
  expect(await fs.read(base.path)).toEqual(replacement)
  const [capture] = await retentionSnapshot(fs)
  expect(capture?.phase).toBe('committed')
  expect(await fs.read(capture!.victim)).toEqual(original)
  const found = await scan(fs, survivors[0]!, {
    excluded: (path) => pendingCaptures.paths.has(path),
  })
  expect(found.ops).toContainEqual(expect.objectContaining({ op: 'create', path: base.path }))
})

it.each(
  ['md', 'bin'].flatMap((extension) =>
    [false, true].flatMap((identity) =>
      [false, true].map((occupied) => ({ extension, identity, occupied }))
    )
  )
)(
  'publishes an edited orphaned $extension capture (identity=$identity, occupied=$occupied)',
  async ({ extension, identity, occupied }) => {
    const fs = new MemoryFileSystem()
    if (!identity) Object.defineProperty(fs, 'fileIdentity', { value: undefined })
    const owner = new MemoryStateStore()
    const survivor = new MemoryStateStore()
    const original = Uint8Array.of(1)
    const edited = Uint8Array.of(2, 3)
    const replacement = Uint8Array.of(4)
    const path = `victim.${extension}`
    const base = {
      path,
      wirePath: path,
      fileId: 'old',
      versionId: 'v1',
      sha: await sha256(original),
      size: original.length,
      mtime: 1,
    }
    await fs.writeAtomic(path, original, 1)
    await owner.put(base)
    const port = { reconciliationOwner: 'owner', lookup: async () => ({ status: 'none' }) as const }
    const cohort = await prepareCaptureCohort(fs, owner, [base], { peerPublications: port })
    try {
      expect(
        await cohort.retain({
          path,
          expected: base,
          effect: { kind: 'remove' },
          authorize: async () => true,
        })
      ).toBe(true)
    } finally {
      await cohort.close()
    }
    const [capture] = await retentionSnapshot(fs)
    expect(capture).toMatchObject({ phase: 'held', peerClaim: true })
    const pendingCaptures = { paths: new Set<string>(), fileIds: new Set<string>() }
    const recover = (peers: MemoryStateStore[]) =>
      recoverRemovals(fs, survivor, {
        peerPublications: {
          ...port,
          reconciliationOwner: 'survivor',
          lookupReconciliation: (key) => lookupReconciliation(peers, key),
        },
        pendingCaptures,
      })
    await recover([owner])
    expect(pendingCaptures.paths.has(path)).toBe(true)
    expect(await fs.read(capture!.victim)).toEqual(original)
    pendingCaptures.paths.clear()
    pendingCaptures.fileIds.clear()

    // Saving through the old handle changes the captured object in place.
    fs.editInPlace(capture!.victim, edited, 2)
    if (occupied) await fs.writeAtomic(path, replacement, 3)
    await recover([owner])
    expect(pendingCaptures.paths.has(path)).toBe(true)
    expect(await fs.read(capture!.victim)).toEqual(edited)
    pendingCaptures.paths.clear()
    pendingCaptures.fileIds.clear()
    await recover([])

    expect(pendingCaptures.paths.has(path)).toBe(false)
    expect(await retentionSnapshot(fs)).toEqual([])
    expect([...fs.snapshot()].filter(([name]) => !name.startsWith('.abele-sync/'))).toEqual([
      ...(occupied ? [[path, replacement]] : []),
      [`${path}.sync-conflict-${capture!.id}`, edited],
    ])
  }
)

it('does not restore another connection’s unacknowledged removal capture', async () => {
  const fs = new MemoryFileSystem()
  const owner = new MemoryStateStore()
  const other = new MemoryStateStore()
  const bytes = new Uint8Array([9])
  const base = {
    path: 'victim.bin',
    wirePath: 'victim.bin',
    fileId: 'old',
    versionId: 'v1',
    sha: await sha256(bytes),
    size: 1,
    mtime: 1,
  }
  await fs.writeAtomic(base.path, bytes, 1)
  await owner.put(base)
  expect(await captureRemoval(fs, owner, base, async () => true)).toBe(true)
  expect(await fs.stat(base.path)).toBeNull()

  const policy = {
    peerPublications: { lookup: async () => ({ status: 'none' }) as const },
    now: () => 1,
  }
  await recoverRemovals(fs, other, policy)
  expect(await fs.stat(base.path)).toBeNull()
  await recoverRemovals(fs, owner, policy)
  expect(await fs.read(base.path)).toEqual(bytes)
})

it('waits for the displaced identity when a replacement has no departure evidence', async () => {
  const fs = new MemoryFileSystem()
  const state = new MemoryStateStore()
  const bytes = new Uint8Array([9])
  const incoming = new Uint8Array([2])
  const base = {
    path: 'victim.bin',
    wirePath: 'victim.bin',
    fileId: 'old',
    versionId: 'v1',
    sha: await sha256(bytes),
    size: 1,
    mtime: 1,
  }
  await fs.writeAtomic(base.path, bytes, 1)
  await state.put(base)
  await state.setCursor(1)
  const change = {
    seq: 2,
    file_id: 'replacement',
    version_id: 'v2',
    op: 'create',
    path: base.path,
    prev_path: null,
    sha: await sha256(incoming),
    size: 1,
    mtime: 2,
    kind: 'attachment',
    actor: { kind: 'system', id: 'test', name: 'test' },
    at: '',
  }
  const client = {
    changes: async (since: number) => ({
      items: since < 2 ? [change] : [],
      next_since: 2,
      head_seq: 2,
    }),
    getBlob: async () => incoming,
  } as unknown as EngineClient
  const report = await pull(client, fs, state, {
    expected: new ExpectedWrites(),
    dirty: new Set(),
    filter: { excluded: () => false },
    peerPublications: {
      withEffectTurn: peerEffectQueue(),
      lookup: async () => ({ status: 'none' }),
    },
  })
  expect(report.held).toEqual([expect.objectContaining({ file_id: 'replacement' })])
  expect(await state.byFileId('old')).toEqual(base)
  expect(await fs.read(base.path)).toEqual(bytes)
})

it('rechecks ownership after selecting the removal object and before capturing it', async () => {
  const fs = new MemoryFileSystem()
  const state = new MemoryStateStore()
  const bytes = new Uint8Array([9])
  const base = {
    path: 'victim.bin',
    wirePath: 'victim.bin',
    fileId: 'old',
    versionId: 'v1',
    sha: await sha256(bytes),
    size: 1,
    mtime: 1,
  }
  await fs.writeAtomic(base.path, bytes, 1)
  await state.put(base)
  let replaced = false
  const identity = fs.fileIdentity.bind(fs)
  fs.fileIdentity = async (path) => {
    if (path === base.path && !replaced) {
      replaced = true
      await fs.writeAtomic(path, bytes, 1)
    }
    return identity(path)
  }
  const peers: PeerPublications = {
    withEffectTurn: peerEffectQueue(),
    async lookup() {
      const observed = replaced && (await fs.stat(base.path))
      if (!observed) return { status: 'none' }
      return {
        status: 'published',
        entry: { ...base, fileId: 'other', versionId: 'v2' },
        observed,
        revision: 'v2',
        seq: 2,
        generation: null,
      }
    },
  }
  const owns = () => peerOwnershipAllowed(peers, state, [{ path: base.path }], { row: base })
  expect(
    await captureRemoval(
      fs,
      state,
      base,
      owns,
      undefined,
      undefined,
      base,
      undefined,
      undefined,
      peers
    )
  ).toBe(false)
  expect(await fs.read(base.path)).toEqual(bytes)
})

it('checks conflict copy coverage and retires the push residue in one turn', async () => {
  const fs = new MemoryFileSystem()
  const state = new MemoryStateStore()
  const bytes = new Uint8Array([9])
  const path = 'source.bin'
  const copyPath = 'copy.bin'
  const sha = await sha256(bytes)
  await fs.writeAtomic(path, bytes, 1)
  await fs.writeAtomic(copyPath, bytes, 1)
  await state.put({
    path: copyPath,
    wirePath: copyPath,
    fileId: 'copy',
    versionId: 'v1',
    sha,
    size: bytes.length,
    mtime: 1,
  })
  const source = await captureConflictSource(fs, path, sha, bytes.length, sha256)
  expect(source).not.toBeNull()
  await markConflictResidue(fs, state, source!, copyPath, 'copy', sha256)
  const filter = { excluded: () => false }
  const found = await scan(fs, state, filter)
  expect(found.ops).toEqual([expect.objectContaining({ op: 'create', path })])
  const turn = peerEffectQueue()
  let inTurn = false
  const conditional = fs.conditionalFile.bind(fs)
  fs.conditionalFile = async (op) => {
    expect(inTurn).toBe(true)
    return conditional(op)
  }
  await push(
    {
      getBlob: async () => {
        throw new Error('unexpected download')
      },
      commitRaw: async () => {
        throw new Error('unexpected upload')
      },
    } as unknown as EngineClient,
    fs,
    state,
    found,
    {
      expected: new ExpectedWrites(),
      filter,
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
        lookup: async () => {
          expect(inTurn).toBe(true)
          return { status: 'none' }
        },
      },
    }
  )
  expect(await fs.stat(path)).toBeNull()
  expect(await fs.read(copyPath)).toEqual(bytes)
  expect(await state.getMeta('conflict-residue:source.bin')).toBeNull()
})

it('reclaims a standalone conflict-copy stage interrupted during allocation', async () => {
  const fs = new MemoryStreamingFS(new SimScheduler(1))
  const state = new MemoryStateStore()
  const bytes = new Uint8Array([5])
  const content = { sha: await sha256(bytes), size: bytes.length, mtime: 1 }
  const client = {
    openVersion: async () => ({
      size: bytes.length,
      read: async () => bytes,
      assertUnchanged: async () => {},
      close: async () => {},
    }),
  } as unknown as EngineClient
  const begin = fs.beginAtomicWrite.bind(fs)
  fs.beginAtomicWrite = async (...args) => {
    await begin(...args)
    throw new Error('interrupted after allocation')
  }
  await expect(
    keepCopy(
      client,
      fs,
      undefined,
      {
        path: 'file.bin',
        label: 'remote ',
        content,
        remote: { fileId: 'file', versionId: 'v1' },
      },
      {
        state,
        peers: { lookup: async () => ({ status: 'none' }) },
        authorize: async () => true,
      }
    )
  ).rejects.toThrow('interrupted after allocation')
  expect(fs.stages.size).toBe(1)
  await recoverOrphanStages(fs, state)
  expect(fs.stages.size).toBe(0)
  expect(await state.metadataKeys('pull-private:')).toEqual([])
})
