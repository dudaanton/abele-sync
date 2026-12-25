import { describe, expect, it, vi } from 'vitest'
import { AbeleError } from '@abele/sync-protocol'
import {
  MemoryFileSystem,
  MemoryStateStore,
  recoverPendingPullWrites,
  sha256,
  decodePullIntent,
  type FileSystem,
} from '../../src/index.js'
import { SimScheduler } from '../sim/scheduler.js'
import { MemoryStreamingFS } from '../sim/streamingMemoryFs.js'
import releasedPulls from '../fixtures/released-pull-5ee4498.json' with { type: 'json' }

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
  const report = await recoverPendingPullWrites(fs, state, [intent.fileId], {
    getBlob,
    openVersion: withdrawn ? undefined : openVersion,
  })
  expect(report.held).toEqual([])
  expect(getBlob).toHaveBeenCalledTimes(withdrawn ? 1 : 0)
  expect(openVersion).not.toHaveBeenCalled()
  expect(commits).toBe(image.phase === 'sealed-move' ? 1 : 0)
  expect(await state.getMeta(`pull-write:${intent.fileId}`)).toBeNull()
  expect(fs.stages.size).toBe(0)
  expect(await state.byFileId(intent.fileId)).toMatchObject({
    versionId: withdrawn ? image.base.versionId : intent.versionId,
    path: withdrawn ? image.base.path : intent.target,
  })
  expect([...fs.snapshot()]).toEqual([
    [
      withdrawn ? image.base.path : intent.target,
      Uint8Array.from(withdrawn ? image.files[0]!.bytes : image.bytes),
    ],
  ])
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
    const report = await recoverPendingPullWrites(fs, state, ['file'], {
      getBlob: noDownload,
      openVersion: noDownload,
    })
    expect(report.held).toHaveLength(1)
    expect(await fs.read(target)).toEqual(old)
    expect(await fs.fileIdentity(target)).toBe(replacement)
    expect(await state.byFileId('file')).toEqual(base)
  })
  it.each(['already moved', 'moved and then edited here', 'not moved yet'] as const)(
    'gives up a move whose version the server no longer has (%s)',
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
      const edited = where === 'moved and then edited here'
      const at = where === 'not moved yet' ? 'old.bin' : 'new.bin'
      const here = edited ? new Uint8Array([7]) : bytes
      await fs.writeAtomic(base.path, bytes, 1)
      if (at !== base.path) await fs.move(base.path, at)
      if (edited) await fs.writeAtomic(at, here, 5)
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
      }
      await state.setMeta('pull-write:file', JSON.stringify(intent))
      const client = {
        getBlob: async () => {
          throw new AbeleError('not_found', 'no file in this scope')
        },
      }
      await recoverPendingPullWrites(fs, state, ['file'], client)
      expect(await state.getMeta('pull-write:file')).toBeNull()
      expect(await state.byFileId('file')).toEqual(base)
      // Its own unfinished move is undone; what somebody typed since stays where it is.
      const kept = edited ? 'new.bin' : 'old.bin'
      expect(await fs.read(kept)).toEqual(here)
      expect(await fs.stat(kept === 'old.bin' ? 'new.bin' : 'old.bin')).toBeNull()
    }
  )
  it.each(['edited', 'touched', 'its own move'] as const)(
    'gives up a withdrawn move with an unfinished download beside what is at its target (%s)',
    async (what) => {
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
        })
      )
      const gone = async () => {
        throw new AbeleError('not_found', 'no file in this scope')
      }
      await recoverPendingPullWrites(fs, state, ['file'], { getBlob: gone, openVersion: gone })
      expect(await state.getMeta('pull-write:file')).toBeNull()
      expect(fs.stages.size).toBe(0)
      expect(await state.byFileId('file')).toEqual(base)
      const kept = what === 'its own move' ? 'old.bin' : 'new.bin'
      expect([...fs.snapshot()]).toEqual([[kept, here]])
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
