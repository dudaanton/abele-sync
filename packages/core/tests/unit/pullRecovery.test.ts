import { describe, expect, it, vi } from 'vitest'
import { AbeleError } from '@abele/sync-protocol'
import {
  MemoryFileSystem,
  MemoryStateStore,
  recoverPullIntents,
  peerEffectQueue,
  recoverPendingPullWrites,
  scan,
  sha256,
  decodePullIntent,
  type FileSystem,
} from '../../src/index.js'
import { SimScheduler } from '../sim/scheduler.js'
import { MemoryStreamingFS } from '../sim/streamingMemoryFs.js'
import { EAGER_READ_CAP } from '../../src/fs.js'
import {
  currentHeadOwners,
  lookupReconciliation,
  saveCurrentHeadOwners,
  writeReconciliation,
} from '../../src/pullReconciliation.js'
import releasedPulls from '../fixtures/released-pull-5ee4498.json' with { type: 'json' }

for (const image of releasedPulls.filter(({ phase }) => phase !== 'installed-stage'))
  it(
    'protects missing source from a downgrade after the released ' + image.phase + ' handoff',
    async () => {
      const fs = new MemoryStreamingFS(new SimScheduler(9))
      const state = new MemoryStateStore()
      const key = `pull-write:${image.base.fileId}`
      await state.put(image.base)
      await state.setMeta(key, image.intent)
      await recoverPullIntents(fs, state, [image.base.fileId])
      expect((await currentHeadOwners(state)).has(image.base.fileId)).toBe(true)

      // Project the ledger onto the recovery metadata the released client reads.
      const released = new MemoryStateStore()
      await released.put((await state.byFileId(image.base.fileId))!)
      await released.setMeta(key, await state.getMeta(key))
      const found = await scan(fs, released, { excluded: () => false }, { readOnly: true })
      expect(found.ops).not.toContainEqual(
        expect.objectContaining({ op: 'delete', file_id: image.base.fileId })
      )
    }
  )

it.each([
  ['startup', recoverPullIntents],
  ['legacy withdrawal', recoverPendingPullWrites],
] as const)('hands off a released buffered move (%s)', async (mode, recover) => {
  const image = releasedPulls.find(({ phase }) => phase === 'buffered-move')!
  const fs = new MemoryStreamingFS(new SimScheduler(9))
  const state = new MemoryStateStore()
  await state.put(image.base)
  await state.setMeta(`pull-write:${image.base.fileId}`, image.intent)
  for (const file of image.files)
    await fs.writeAtomic(file.path, Uint8Array.from(file.bytes), file.mtime)
  const before = [...fs.snapshot()]
  const getBlob = vi.fn(async () => {
    throw new AbeleError('not_found', 'version withdrawn')
  })

  await recover(fs, state, [image.base.fileId], { getBlob })

  if (mode === 'startup') expect(getBlob).not.toHaveBeenCalled()
  expect([...fs.snapshot()]).toEqual(before)
  expect(await state.byFileId(image.base.fileId)).toEqual(image.base)
  const saved = await state.getMeta(`pull-write:${image.base.fileId}`)
  expect(JSON.parse(saved!)).toMatchObject(JSON.parse(image.intent))
  expect((await currentHeadOwners(state)).has(image.base.fileId)).toBe(true)
  expect(await lookupReconciliation([state], { fileId: image.base.fileId })).toMatchObject({
    status: 'unresolved',
    records: [
      {
        paths: expect.arrayContaining([
          image.base.path,
          decodePullIntent(image.intent, image.base.fileId).target,
        ]),
      },
    ],
  })
})

// Captured from the released PullPlacer at the first successful buffered move,
// immediately before stage commit, and after stage commit before ledger settlement.
it.each(releasedPulls)('takes over the released $phase checkpoint', async (image) => {
  const fs = new MemoryStreamingFS(new SimScheduler(9))
  const state = new MemoryStateStore()
  const intent = decodePullIntent(image.intent, image.base.fileId)
  await state.put(image.base)
  await state.setMeta(`pull-write:${intent.fileId}`, image.intent)
  for (const { id, ...stage } of image.stages)
    fs.stages.set(id, { ...stage, bytes: Uint8Array.from(stage.bytes) })
  for (const file of image.files) {
    const bytes = Uint8Array.from(file.bytes)
    if (image.phase === 'installed-stage') {
      // Re-create the host receipt associated with the captured committed stage.
      expect(
        await fs.conditionalFile({
          path: file.path,
          expected: null,
          effect: { kind: 'write', bytes, mtime: file.mtime, receipt: intent.stageId },
        })
      ).toBe(true)
    } else await fs.writeAtomic(file.path, bytes, file.mtime)
  }
  const withdrawn = image.phase === 'buffered-move'
  if (withdrawn) expect(intent.sourceIdentity).toBeUndefined()
  const getBlob = vi.fn(async () => {
    throw new AbeleError('not_found', 'version withdrawn')
  })
  const openVersion = vi.fn(async () => {
    throw new Error('complete stage must recover without fetching')
  })
  const reopenStage = fs.reopenStage.bind(fs)
  let commits = 0
  fs.reopenStage = async (id) => {
    const stage = await reopenStage(id)
    const commit = stage.commit
    stage.commit = (signal) => {
      commits++
      return commit(signal)
    }
    return stage
  }
  const before = [...fs.snapshot()]
  const report = await recoverPullIntents(fs, state, [intent.fileId], { getBlob, openVersion })
  expect(report.held).toEqual([])
  expect(getBlob).not.toHaveBeenCalled()
  expect(openVersion).not.toHaveBeenCalled()
  expect(commits).toBe(0)
  const installed = image.phase === 'installed-stage'
  const saved = await state.getMeta(`pull-write:${intent.fileId}`)
  if (installed) expect(saved).toBeNull()
  else expect(JSON.parse(saved!)).toMatchObject(JSON.parse(image.intent))
  expect([...fs.snapshot()]).toEqual(before)
  expect(await state.byFileId(intent.fileId)).toMatchObject({
    versionId: installed ? intent.versionId : image.base.versionId,
    path: installed ? intent.target : image.base.path,
  })
  expect((await currentHeadOwners(state)).has(intent.fileId)).toBe(!installed)
  expect(fs.stages.size).toBe(image.phase === 'sealed-move' ? 1 : 0)
})

async function fixture() {
  const fs = new MemoryFileSystem(),
    state = new MemoryStateStore(),
    bytes = new TextEncoder().encode('recorded installation'),
    sha = await sha256(bytes)
  const base = {
    path: 'a.bin',
    wirePath: 'a.bin',
    fileId: 'file',
    versionId: 'old',
    sha: await sha256(new Uint8Array([0, 0, 0])),
    size: 3,
    mtime: 1,
  }
  await state.put(base)
  await fs.writeAtomic('a.bin', new Uint8Array([0, 0, 0]), 1)
  await fs.conditionalFile({
    path: 'a.bin',
    expected: base,
    effect: { kind: 'write', bytes, mtime: 2, receipt: 'installation' },
  })
  const intent = {
    receiptId: 'installation',
    fileId: 'file',
    versionId: 'new',
    wirePath: 'a.bin',
    sha,
    size: bytes.length,
    mtime: 2,
    target: 'a.bin',
    from: null,
    base,
  }
  await state.setMeta('pull-write:file', JSON.stringify(intent))
  return { fs, state, intent, base }
}
describe('normal-pull recovery before engine activation', () => {
  it('holds a sealed move stage when an equal replacement occupies its destination', async () => {
    const fs = new MemoryStreamingFS(new SimScheduler(9))
    const state = new MemoryStateStore()
    const old = new Uint8Array([1, 2, 3])
    const incoming = new Uint8Array([4, 5, 6])
    const base = {
      path: 'old.bin',
      wirePath: 'old.bin',
      fileId: 'file',
      versionId: 'old',
      sha: await sha256(old),
      size: old.length,
      mtime: 1,
    }
    await state.put(base)
    await fs.writeAtomic(base.path, old, base.mtime)
    const sourceIdentity = await fs.fileIdentity(base.path)
    const target = 'new.bin'
    const stage = await fs.beginAtomicWrite(target, 2, base)
    await stage.append(0, incoming)
    const sha = await sha256(incoming)
    await stage.seal({ sha, size: incoming.length })
    await fs.move(base.path, target)
    await fs.remove(target)
    await fs.writeAtomic(target, old, base.mtime)
    const replacement = await fs.fileIdentity(target)
    expect(replacement).not.toBe(sourceIdentity)
    await state.setMeta(
      'pull-write:file',
      JSON.stringify({
        fileId: 'file',
        versionId: 'new',
        wirePath: target,
        sha,
        size: incoming.length,
        mtime: 2,
        target,
        from: base.path,
        base,
        sourceIdentity,
        stageId: stage.id,
      })
    )
    const noDownload = async () => {
      throw new Error('sealed stage should not download')
    }
    await recoverPullIntents(fs, state, ['file'], {
      getBlob: noDownload,
      openVersion: noDownload,
    })
    expect(await lookupReconciliation([state], { path: target })).toMatchObject({
      status: 'unresolved',
    })
    expect(await state.getMeta('pull-cleanup-head')).toBeNull()
    expect(JSON.parse((await state.getMeta('pull-write:file'))!)).toMatchObject({
      stageId: stage.id,
      compatibilityHandoff: true,
    })
    expect(await fs.read(target)).toEqual(old)
    expect(await fs.fileIdentity(target)).toBe(replacement)
    expect(await state.byFileId('file')).toEqual(base)
  })
  it.each([true, false])(
    'adopts a large installation without bounded reads once its receipt is available (%s)',
    async (available) => {
      const { fs, state, base, intent } = await fixture()
      const source = { ...base, path: 'old.bin', wirePath: 'old.bin' }
      await state.delete(base.path)
      await state.put(source)
      const size = EAGER_READ_CAP + 1
      const stat = fs.stat.bind(fs)
      vi.spyOn(fs, 'stat').mockImplementation(async (path) => {
        const info = await stat(path)
        return info && { ...info, size }
      })
      const read = vi.spyOn(fs, 'read')
      await state.setMeta(
        'pull-write:file',
        JSON.stringify({ ...intent, size, from: source.path, base: source })
      )
      if (!available) {
        vi.spyOn(fs, 'installedFile').mockResolvedValueOnce(false)
        const report = await recoverPendingPullWrites(fs, state, ['file'])
        expect(report.held).toMatchObject([{ file_id: 'file' }])
        expect(await state.byFileId('file')).toEqual(source)
        expect(await state.getMeta('pull-write:file')).not.toBeNull()
      }
      await recoverPendingPullWrites(fs, state, ['file'])
      expect(await state.byFileId('file')).toMatchObject({ versionId: intent.versionId, size })
      expect(await state.getMeta('pull-write:file')).toBeNull()
      expect(read).not.toHaveBeenCalled()
    }
  )
  it.each([
    'already moved',
    'moved and then edited here',
    'not moved yet',
    'edited without conditional moves',
  ] as const)(
    'one connection rolls back a move whose version the server no longer has (%s)',
    async (where) => {
      const fs = new MemoryFileSystem(),
        state = new MemoryStateStore(),
        bytes = new Uint8Array([1, 2, 3])
      const base = {
        path: 'old.bin',
        wirePath: 'old.bin',
        fileId: 'file',
        versionId: 'old',
        sha: await sha256(bytes),
        size: 3,
        mtime: 1,
      }
      const noConditionalMove = where === 'edited without conditional moves'
      const edited = where === 'moved and then edited here' || noConditionalMove
      const at = where === 'not moved yet' ? 'old.bin' : 'new.bin'
      const here = edited ? new Uint8Array([7]) : bytes
      await fs.writeAtomic(at, here, edited ? 5 : 1)
      await state.put(base)
      const intent = {
        fileId: 'file',
        versionId: 'new',
        wirePath: 'new.bin',
        sha: 'a'.repeat(64),
        size: 9,
        mtime: 2,
        target: 'new.bin',
        from: 'old.bin',
        base,
        sourceIdentity: (await fs.fileIdentity(at))!,
      }
      await state.setMeta('pull-write:file', JSON.stringify(intent))
      const client = {
        getBlob: async () => {
          throw new AbeleError('not_found', 'no file in this scope')
        },
      }
      if (noConditionalMove) {
        Object.defineProperty(fs, 'conditionalFile', { value: undefined })
        await expect(recoverPendingPullWrites(fs, state, ['file'], client)).rejects.toThrow()
        expect(await state.getMeta('pull-write:file')).toBe(JSON.stringify(intent))
        expect(await fs.stat('old.bin')).toBeNull()
        expect(await fs.read('new.bin')).toEqual(here)
        return
      }
      await recoverPendingPullWrites(fs, state, ['file'], client)
      expect(await state.getMeta('pull-write:file')).toBeNull()
      expect(await state.byFileId('file')).toEqual(base)
      // Return the moved bytes to the tracked path, including any local edit.
      const kept = 'old.bin'
      expect(await fs.read(kept)).toEqual(here)
      expect(await fs.stat('new.bin')).toBeNull()
    }
  )
  it.each([
    'already moved',
    'moved and then edited here',
    'not moved yet',
    'edited without conditional moves',
    'edited on a host without file identity',
    'legacy already moved',
    'legacy edited at target',
    'legacy not moved yet',
    'peer handoff owns edited destination',
    'released rollback at source',
  ] as const)('protects both names of an interrupted move during handoff (%s)', async (where) => {
    const fs = new MemoryFileSystem(),
      state = new MemoryStateStore(),
      bytes = new Uint8Array([1, 2, 3])
    const base = {
      path: 'old.bin',
      wirePath: 'old.bin',
      fileId: 'file',
      versionId: 'old',
      sha: await sha256(bytes),
      size: 3,
      mtime: 1,
    }
    const noConditionalMove = where === 'edited without conditional moves'
    const noIdentity = where === 'edited on a host without file identity'
    const edited =
      where === 'moved and then edited here' ||
      where === 'legacy edited at target' ||
      where === 'peer handoff owns edited destination' ||
      where === 'released rollback at source' ||
      noConditionalMove ||
      noIdentity
    const at =
      where.endsWith('not moved yet') || where === 'released rollback at source'
        ? 'old.bin'
        : 'new.bin'
    const here = noIdentity ? new Uint8Array([7, 8, 9]) : edited ? new Uint8Array([7]) : bytes
    await fs.writeAtomic(at, here, edited && !noIdentity ? 5 : 1)
    if (noIdentity) Object.defineProperty(fs, 'fileIdentity', { value: undefined })
    await state.put(base)
    const intent = {
      fileId: 'file',
      versionId: 'new',
      wirePath: 'new.bin',
      sha: 'a'.repeat(64),
      size: 9,
      mtime: 2,
      target: 'new.bin',
      from: 'old.bin',
      base,
      ...(where === 'released rollback at source'
        ? {
            moveCompleted: true,
            rollback: { sha: await sha256(here), size: here.length, mtime: 5 },
          }
        : {}),
      ...(noIdentity
        ? { moveCompleted: true }
        : where.startsWith('legacy')
          ? {}
          : { sourceIdentity: (await fs.fileIdentity(at))! }),
    }
    await state.setMeta('pull-write:file', JSON.stringify(intent))
    const client = {
      getBlob: async () => {
        throw new AbeleError('not_found', 'no file in this scope')
      },
    }
    if (noConditionalMove) Object.defineProperty(fs, 'conditionalFile', { value: undefined })
    const before = [...fs.snapshot()]
    const recover =
      where === 'peer handoff owns edited destination' || where === 'released rollback at source'
        ? recoverPendingPullWrites
        : recoverPullIntents
    const peer = new MemoryStateStore()
    const withEffectTurn = peerEffectQueue()
    const peerOwnsDestination = where === 'peer handoff owns edited destination'
    if (peerOwnsDestination) {
      await writeReconciliation(peer, base.fileId, {
        schema: 1,
        connection: 'other',
        generation: null,
        revision: 'peer-handoff',
        fileId: base.fileId,
        paths: [intent.target],
        baseline: { ...base, path: intent.target, wirePath: intent.wirePath },
        incoming: null,
        artifacts: [],
      })
      await saveCurrentHeadOwners(peer, new Map([[base.fileId, 'peer-handoff']]))
    }
    await recover(
      fs,
      state,
      ['file'],
      client,
      peerOwnsDestination
        ? {
            peerPublications: {
              withEffectTurn,
              reconciliationOwner: 'local',
              lookup: async () => ({ status: 'none' }),
              lookupReconciliation: (key) => lookupReconciliation([peer], key),
            },
          }
        : {}
    )
    expect(JSON.parse((await state.getMeta('pull-write:file'))!)).toMatchObject({
      from: 'old.bin',
      compatibilityHandoff: true,
    })
    expect(await state.byFileId('file')).toEqual(base)
    expect([...fs.snapshot()]).toEqual(before)
    expect(await fs.read(at)).toEqual(here)
    for (const path of ['old.bin', 'new.bin'])
      expect(await lookupReconciliation([state], { path })).toMatchObject({ status: 'unresolved' })
  })
  it.each(
    (['edited', 'touched', 'its own move'] as const).flatMap((what) => [
      { what, topology: 'startup handoff' },
      { what, topology: 'one connection' },
    ])
  )(
    '$topology preserves the $what target of a withdrawn staged move',
    async ({ what, topology }) => {
      const fs = new MemoryStreamingFS(new SimScheduler(9)),
        state = new MemoryStateStore(),
        bytes = new Uint8Array([1, 2, 3])
      const base = {
        path: 'old.bin',
        wirePath: 'old.bin',
        fileId: 'file',
        versionId: 'old',
        sha: await sha256(bytes),
        size: 3,
        mtime: 1,
      }
      const here = what === 'edited' ? new Uint8Array([7]) : bytes
      await fs.writeAtomic(base.path, bytes, 1)
      await fs.move(base.path, 'new.bin')
      if (what !== 'its own move') await fs.writeAtomic('new.bin', here, 5)
      await state.put(base)
      const stage = await fs.beginAtomicWrite('new.bin', 2, null)
      await stage.append(0, new Uint8Array([4]))
      await state.setMeta(
        'pull-write:file',
        JSON.stringify({
          fileId: 'file',
          versionId: 'new',
          wirePath: 'new.bin',
          sha: 'a'.repeat(64),
          size: 9,
          mtime: 2,
          target: 'new.bin',
          from: 'old.bin',
          base,
          stageId: stage.id,
          sourceIdentity: await fs.fileIdentity('new.bin'),
        })
      )
      const gone = async () => {
        throw new AbeleError('not_found', 'no file in this scope')
      }
      if (topology === 'one connection') {
        await recoverPendingPullWrites(fs, state, ['file'], { getBlob: gone, openVersion: gone })
        expect(await state.getMeta('pull-write:file')).toBeNull()
        expect(fs.stages.size).toBe(0)
        expect(await state.byFileId('file')).toEqual(base)
        const kept = what === 'touched' ? 'new.bin' : 'old.bin'
        expect([...fs.snapshot()]).toEqual([[kept, here]])
        return
      }
      await recoverPullIntents(fs, state, ['file'], { getBlob: gone, openVersion: gone })
      expect(await state.getMeta('pull-cleanup-head')).toBeNull()
      await recoverPullIntents(fs, state, ['file'])
      expect(JSON.parse((await state.getMeta('pull-write:file'))!)).toMatchObject({
        stageId: stage.id,
        compatibilityHandoff: true,
      })
      expect(fs.stages.size).toBe(1)
      expect(await state.byFileId('file')).toEqual(base)
      expect([...fs.snapshot()]).toEqual([['new.bin', here]])
      expect((await currentHeadOwners(state)).has('file')).toBe(true)
    }
  )
  it.each([false, true])(
    'adopts an installed stage without replaying it when no streaming client is available (buffered=%s)',
    async (buffered) => {
      const f = await fixture()
      const fs: FileSystem = f.fs
      const { receiptId, ...intent } = f.intent
      await f.state.setMeta(
        'pull-write:file',
        JSON.stringify({ ...intent, stageId: 'installed-stage' })
      )
      let discarded = false
      const unexpected = vi.fn(async () => {
        throw new Error('installed stage must not be replayed')
      })
      const discard = vi.fn(async () => {
        discarded = true
        await f.fs.discardInstallation(receiptId)
      })
      fs.reopenStage = vi.fn(async (id) => {
        expect(id).toBe('installed-stage')
        if (discarded) throw Object.assign(new Error('stage is gone'), { code: 'ENOENT' })
        return {
          id,
          offset: f.intent.size,
          append: unexpected,
          seal: unexpected,
          commit: unexpected,
          discard,
          installed: () => f.fs.installedFile(receiptId, intent.target, intent.sha),
        }
      })
      const client = buffered ? { getBlob: unexpected } : undefined
      const bytes = await fs.read(intent.target)
      await recoverPendingPullWrites(fs, f.state, ['file'], client)
      expect(await f.state.byFileId('file')).toMatchObject({ versionId: 'new', sha: intent.sha })
      expect(await fs.read(intent.target)).toEqual(bytes)
      expect(discard).toHaveBeenCalledExactlyOnceWith()
      expect(unexpected).not.toHaveBeenCalled()
      expect(await f.state.getMeta('pull-write:file')).toBeNull()
      expect(await f.state.getMeta('pull-cleanup-head')).toBeNull()
      await recoverPendingPullWrites(fs, f.state, ['file'], client)
      expect(discard).toHaveBeenCalledTimes(1)
    }
  )
  it('keeps host stage ids opaque while rejecting empty or unbounded ids', async () => {
    const { intent } = await fixture()
    expect(
      decodePullIntent(JSON.stringify({ ...intent, stageId: 'plugin-stage-123' }), 'file').stageId
    ).toBe('plugin-stage-123')
    for (const stageId of ['', 'a'.repeat(129), 12])
      expect(() => decodePullIntent(JSON.stringify({ ...intent, stageId }), 'file')).toThrow()
  })
  it('settles only a recorded exact-version installation and its unchanged pre-write ledger base, without filesystem mutation', async () => {
    const f = await fixture(),
      write = vi.spyOn(f.fs, 'writeAtomic'),
      remove = vi.spyOn(f.fs, 'remove'),
      move = vi.spyOn(f.fs, 'move')
    await recoverPendingPullWrites(f.fs, f.state, ['file'])
    expect(await f.state.byFileId('file')).toMatchObject({ versionId: 'new', sha: f.intent.sha })
    expect(await f.state.getMeta('pull-write:file')).toBeNull()
    expect(write).not.toHaveBeenCalled()
    expect(remove).not.toHaveBeenCalled()
    expect(move).not.toHaveBeenCalled()
  })
  it('never adopts matching content without the recorded intent or across a changed ledger base', async () => {
    const f = await fixture()
    await f.state.setMeta('pull-write:file', null)
    await recoverPendingPullWrites(f.fs, f.state, ['file'])
    expect(await f.state.byFileId('file')).toEqual(f.base)
    await f.state.setMeta('pull-write:file', JSON.stringify(f.intent))
    await f.state.put({ ...f.base, versionId: 'different' })
    await expect(recoverPendingPullWrites(f.fs, f.state, ['file'])).rejects.toMatchObject({
      reason: 'recovery-required',
    })
    expect(await f.state.getMeta('pull-write:file')).not.toBeNull()
  })
  it('preserves changed bytes and their earlier base instead of overwriting or promoting them', async () => {
    const f = await fixture(),
      edited = new TextEncoder().encode('local edit')
    await f.fs.writeAtomic('a.bin', edited, 3)
    await recoverPendingPullWrites(f.fs, f.state, ['file'])
    expect(await f.fs.read('a.bin')).toEqual(edited)
    expect(await f.state.byFileId('file')).toEqual(f.base)
    expect(await f.state.getMeta('pull-write:file')).toBeNull()
  })
  it('holds corrupt intents rather than treating them as an empty ledger', async () => {
    const f = await fixture()
    await f.state.setMeta('pull-write:file', JSON.stringify({ ...f.intent, sha: null }))
    await expect(recoverPendingPullWrites(f.fs, f.state, ['file'])).rejects.toMatchObject({
      reason: 'recovery-required',
    })
    expect(await f.state.byFileId('file')).toEqual(f.base)
  })
})
