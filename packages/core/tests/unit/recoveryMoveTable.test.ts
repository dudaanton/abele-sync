import { expect, it } from 'vitest'
import { MemoryFileSystem } from '../../src/fs.js'
import { sha256 } from '../../src/hash.js'
import { recoverPendingPullWrites } from '../../src/pullRecovery.js'
import { scan } from '../../src/scanner.js'
import { sourceRecreationKey } from '../../src/sourceRecreation.js'
import { MemoryStateStore } from '../../src/state.js'
import { SimScheduler } from '../sim/scheduler.js'
import { MemoryStreamingFS } from '../sim/streamingMemoryFs.js'

// Each cell runs with and without identities, against a prepared intent,
// an attempted buffered publication, and a pre-ledger restart.
//
// Source    Destination absent   Old base           Incoming       Other
// Absent    Install              Replace base       Record move    Copy and install
// Old bytes Resume or keep       Keep source        Keep source    Keep source, copy
// Other     Keep source          Keep source        Keep source    Keep source, copy
//
// Every cell ends with the incoming revision at the destination. Keeping a
// source means releasing its old ledger ownership, so scan can see a create.
const table = (['absent', 'old', 'other'] as const).flatMap((source) =>
  (['absent', 'old', 'incoming', 'other'] as const).flatMap((destination) =>
    [true, false].flatMap((identity) =>
      (['before write', 'after write', 'before ledger'] as const).map((cut) => ({
        source,
        destination,
        identity,
        cut,
      }))
    )
  )
)

it.each([
  'replacement note',
  'replacement note with a recreated source',
  'case move with both names occupied',
  'case move with a recreated source and installed bytes',
  'case move with only a recreated source',
  'case move with a sealed stage and an edited source',
  'unproven binary move',
  'unproven edited buffered publication',
  'unproven case alias',
  'unproven staged case move on a case-sensitive filesystem',
  'unproven buffered case alias',
  'edited case-only buffered publication',
  'edited pure move',
  'edited move before new bytes',
  'replacement at a case alias',
  'edit to a moved case alias',
  'unexecuted case rename',
  'unexecuted update',
])('leaves a %s to the correct owner', async (scenario) => {
  const unexecutedRename = scenario === 'unexecuted case rename'
  const aliasEdit = scenario === 'edit to a moved case alias'
  const editedPublication = scenario === 'edited case-only buffered publication'
  const distinctCaseNames = scenario === 'unproven staged case move on a case-sensitive filesystem'
  const pureMove = scenario === 'edited pure move'
  const editedMove = pureMove || scenario === 'edited move before new bytes'
  const separateNames = scenario.startsWith('case move with') || editedPublication
  const installed = scenario === 'case move with a recreated source and installed bytes'
  const bothNames = scenario === 'case move with both names occupied' || installed
  const sealed = scenario === 'case move with a sealed stage and an edited source'
  const alias =
    unexecutedRename ||
    separateNames ||
    aliasEdit ||
    distinctCaseNames ||
    scenario === 'replacement at a case alias' ||
    scenario === 'unproven case alias' ||
    scenario === 'unproven buffered case alias'
  const update = scenario === 'unexecuted update'
  const recreated =
    (separateNames && !editedPublication) || scenario === 'replacement note with a recreated source'
  const unproven = scenario.startsWith('unproven') || editedPublication
  const fs =
    sealed || distinctCaseNames
      ? new MemoryStreamingFS(new SimScheduler(1))
      : new MemoryFileSystem({ caseInsensitive: alias && !separateNames })
  if (unproven) Object.defineProperty(fs, 'fileIdentity', { value: undefined })
  const state = new MemoryStateStore()
  const path = alias ? 'Name.bin' : update ? 'same.bin' : editedMove ? 'old.bin' : 'old.md'
  const target = alias ? 'name.bin' : update ? path : unproven || editedMove ? 'new.bin' : 'new.md'
  const old = Uint8Array.of(1),
    edit = Uint8Array.of(2),
    incoming = Uint8Array.of(3)
  const base = {
    path,
    wirePath: path,
    fileId: 'file',
    versionId: 'base',
    sha: await sha256(old),
    size: 1,
    mtime: 1,
  }
  await fs.writeAtomic(path, old, 1)
  await state.put(base)
  const sourceIdentity = await fs.fileIdentity?.(path)
  const stage =
    fs instanceof MemoryStreamingFS ? await fs.beginAtomicWrite(target, 2, base) : undefined
  if (stage) {
    await stage.append(0, incoming)
    await stage.seal({ sha: await sha256(incoming), size: incoming.length })
  }
  if (!sealed && !unexecutedRename && !update) {
    await fs.move(path, target)
    if (!aliasEdit && !bothNames && !editedMove) await fs.remove(target)
  }
  if (aliasEdit || editedMove) await fs.editInPlace(target, edit, 3)
  else if (!unexecutedRename && (!separateNames || editedPublication))
    await fs.writeAtomic(target, edit, 3)
  if (installed) await fs.writeAtomic(target, incoming, 2)
  if (sealed) await fs.editInPlace(path, edit, 4)
  else if (recreated) await fs.writeAtomic(path, incoming, 4)
  await state.setMeta(
    'pull-write:file',
    JSON.stringify({
      fileId: 'file',
      versionId: 'new',
      wirePath: target,
      target,
      from: update ? null : path,
      base,
      size: 1,
      sha: pureMove ? base.sha : await sha256(incoming),
      mtime: 2,
      sourceIdentity,
      ...(stage ? { stageId: stage.id } : {}),
      ...(scenario === 'unproven case alias' ? { stageId: 'private-stage' } : {}),
      ...(update ? { receiptId: 'uninstalled' } : {}),
      ...(editedPublication || scenario === 'unproven edited buffered publication'
        ? { receiptId: 'changed', moveCompleted: true }
        : {}),
      ...(installed ? { receiptId: 'installed', moveCompleted: true } : {}),
    })
  )
  const replay = recoverPendingPullWrites(fs, state, ['file'], {
    getBlob: async () => incoming,
    openVersion: async () => ({
      size: incoming.length,
      read: async (offset, length) => incoming.slice(offset, offset + length),
      assertUnchanged: async () => {},
      close: async () => {},
    }),
  })
  if (
    (alias && !unproven) ||
    update ||
    recreated ||
    editedPublication ||
    editedMove ||
    distinctCaseNames ||
    scenario === 'unproven buffered case alias'
  ) {
    await replay
    expect(await state.metadataKeys('pull-write:')).toEqual([])
  } else {
    await expect(replay).rejects.toMatchObject({ reason: 'recovery-required' })
    if (scenario === 'unproven case alias') {
      expect(await state.metadataKeys('pull-write:')).toEqual(['pull-write:file'])
      expect(await state.byFileId('file')).toEqual(base)
    }
  }
  expect([...fs.snapshot()]).toEqual([
    ...(separateNames && !bothNames && !editedPublication
      ? []
      : [
          [
            unexecutedRename || editedMove ? path : target,
            installed ? incoming : unexecutedRename || bothNames ? old : edit,
          ],
        ]),
    ...(recreated ? [[path, sealed ? edit : incoming]] : []),
  ])
  if (installed) expect(await state.byFileId('file')).toEqual(base)
})

it.each(
  [false, true].flatMap((identity) =>
    [false, true].map((recreateSource) => ({ identity, recreateSource }))
  )
)(
  'scans the edited destination of a completed pure move (identity: $identity, source recreated: $recreateSource)',
  async ({ identity, recreateSource }) => {
    const fs = new MemoryFileSystem()
    if (!identity) Object.defineProperty(fs, 'fileIdentity', { value: undefined })
    const state = new MemoryStateStore()
    const old = Uint8Array.of(1)
    const edit = Uint8Array.of(2)
    const third = Uint8Array.of(3)
    const base = {
      path: 'old.bin',
      wirePath: 'old.bin',
      fileId: 'file',
      versionId: 'base',
      sha: await sha256(old),
      size: 1,
      mtime: 1,
    }
    const target = 'new.bin'
    await state.put(base)
    await fs.writeAtomic(base.path, old, base.mtime)
    const sourceIdentity = await fs.fileIdentity?.(base.path)
    await fs.move(base.path, target)
    await fs.editInPlace(target, edit, base.mtime)
    if (recreateSource) await fs.writeAtomic(base.path, third, base.mtime)
    await state.setMeta(
      'pull-write:file',
      JSON.stringify({
        fileId: base.fileId,
        versionId: 'new',
        wirePath: target,
        target,
        from: base.path,
        base,
        size: base.size,
        sha: base.sha,
        mtime: base.mtime,
        moveCompleted: true,
        sourceIdentity,
        seq: 2,
      })
    )

    await recoverPendingPullWrites(fs, state, [base.fileId], { getBlob: async () => old })

    expect(await state.metadataKeys('pull-write:')).toEqual([])
    expect([...fs.snapshot()]).toEqual([
      [target, edit],
      ...(recreateSource ? [[base.path, third]] : []),
    ])
    const found = await scan(fs, state, { excluded: () => false })
    expect(found.ops).toHaveLength(recreateSource ? 2 : 1)
    expect(found.ops).toEqual(
      expect.arrayContaining([
        expect.objectContaining({ op: 'modify', file_id: base.fileId, sha: await sha256(edit) }),
        ...(recreateSource ? [expect.objectContaining({ op: 'create', path: base.path })] : []),
      ])
    )
  }
)

it.each([false, true])(
  'keeps a newer recreated attachment at the destination of a staged case rename (identity=%s)',
  async (identity) => {
    const fs = MemoryStreamingFS.caseInsensitive(new SimScheduler(1))
    if (!identity) Object.defineProperty(fs, 'fileIdentity', { value: undefined })
    const state = new MemoryStateStore()
    const old = Uint8Array.of(1)
    const incoming = Uint8Array.of(2)
    const recreated = Uint8Array.of(3)
    const base = {
      path: 'Name.bin',
      wirePath: 'Name.bin',
      fileId: 'file',
      versionId: 'old',
      sha: await sha256(old),
      size: old.length,
      mtime: 1,
    }
    const target = 'name.bin'
    await fs.writeAtomic(base.path, old, base.mtime)
    await state.put(base)
    const sourceIdentity = await fs.fileIdentity?.(base.path)
    const stage = await fs.beginAtomicWrite(target, 2, base)
    await stage.append(0, incoming)
    const incomingSha = await sha256(incoming)
    await stage.seal({ sha: incomingSha, size: incoming.length })
    await fs.move(base.path, target)
    await fs.remove(target)
    await fs.writeAtomic(target, recreated, 3)
    await state.setMeta(
      'pull-write:file',
      JSON.stringify({
        fileId: base.fileId,
        versionId: 'incoming',
        wirePath: target,
        target,
        from: base.path,
        base,
        sourceIdentity,
        seq: 2,
        stageId: stage.id,
        size: incoming.length,
        sha: incomingSha,
        mtime: 2,
      })
    )

    await recoverPendingPullWrites(fs, state, [base.fileId], { getBlob: async () => incoming })

    expect(await state.metadataKeys('pull-write:')).toEqual([])
    expect(fs.stages.size).toBe(0)
    expect([...fs.snapshot()]).toEqual([[target, recreated]])
    expect((await scan(fs, state, { excluded: () => false })).ops).toEqual([
      expect.objectContaining({ op: 'modify', file_id: base.fileId, sha: await sha256(recreated) }),
    ])
  }
)

it.each([false, true])(
  'releases both spellings of a staged case-only move (name reached disk: %s)',
  async (moved) => {
    const fs = new MemoryStreamingFS(new SimScheduler(1))
    Object.defineProperty(fs, 'fileIdentity', { value: undefined })
    const state = new MemoryStateStore()
    const old = Uint8Array.of(1)
    const incoming = Uint8Array.of(2)
    const edit = Uint8Array.of(3)
    const base = {
      path: 'Name.bin',
      wirePath: 'Name.bin',
      fileId: 'file',
      versionId: 'old',
      sha: await sha256(old),
      size: 1,
      mtime: 1,
    }
    const target = 'name.bin'
    const sha = await sha256(incoming)
    await state.put(base)
    await fs.writeAtomic(base.path, old, 1)
    const stage = await fs.beginAtomicWrite(target, 2, base)
    await stage.append(0, incoming)
    await stage.seal({ sha, size: 1 })
    if (moved) await fs.move(base.path, target)
    await fs.writeAtomic(moved ? base.path : target, edit, 3)
    await state.setMeta(
      'pull-write:file',
      JSON.stringify({
        seq: 2,
        fileId: base.fileId,
        versionId: 'new',
        wirePath: target,
        target,
        from: base.path,
        base,
        size: 1,
        sha,
        mtime: 2,
        stageId: stage.id,
      })
    )
    await recoverPendingPullWrites(fs, state, [base.fileId], {
      getBlob: async () => incoming,
      openVersion: async () => ({
        size: 1,
        read: async () => incoming,
        assertUnchanged: async () => {},
        close: async () => {},
      }),
    })
    expect(await state.metadataKeys('pull-write:')).toEqual([])
    expect(await fs.read(base.path)).toEqual(moved ? edit : old)
    expect(await fs.read(target)).toEqual(moved ? incoming : edit)
    expect((await scan(fs, state, { excluded: () => false })).ops).not.toContainEqual(
      expect.objectContaining({ op: 'delete' })
    )
  }
)

it('keeps an edited published stage when the host cannot prove its identity', async () => {
  const fs = new MemoryStreamingFS(new SimScheduler(1))
  Object.defineProperty(fs, 'fileIdentity', { value: undefined })
  const state = new MemoryStateStore()
  const old = Uint8Array.of(1),
    winner = Uint8Array.of(2),
    edit = Uint8Array.of(3)
  const base = {
    path: 'old.bin',
    wirePath: 'old.bin',
    fileId: 'file',
    versionId: 'base',
    sha: await sha256(old),
    size: 1,
    mtime: 1,
  }
  const target = 'new.bin'
  await state.put(base)
  await fs.writeAtomic(base.path, old, 1)
  const stage = await fs.beginAtomicWrite(target, 2, base)
  const sha = await sha256(winner)
  await stage.append(0, winner)
  await stage.seal({ sha, size: 1 })
  await fs.move(base.path, target)
  await stage.commit()
  await fs.editInPlace(target, edit, 3)
  await state.setMeta(
    'pull-write:file',
    JSON.stringify({
      ...base,
      base,
      versionId: 'new',
      target,
      wirePath: target,
      from: base.path,
      sha,
      mtime: 2,
      stageId: stage.id,
      moveCompleted: true,
    })
  )
  await expect(
    recoverPendingPullWrites(fs, state, ['file'], {
      getBlob: async () => winner,
      openVersion: async () => ({
        size: winner.length,
        read: async (offset, length) => winner.slice(offset, offset + length),
        assertUnchanged: async () => {},
        close: async () => {},
      }),
    })
  ).rejects.toMatchObject({ reason: 'recovery-required' })
  expect([...fs.snapshot()]).toEqual([[target, edit]])
  expect(fs.stages.has(stage.id)).toBe(true)
})

it('offers a changed independent source while its private move stage is held', async () => {
  const fs = new MemoryFileSystem()
  const state = new MemoryStateStore()
  const base = {
    path: 'old.md',
    wirePath: 'old.md',
    fileId: 'file',
    versionId: 'old',
    sha: await sha256(Uint8Array.of(1)),
    size: 1,
    mtime: 1,
  }
  await state.put(base)
  await fs.writeAtomic(base.path, Uint8Array.of(2), 2)
  const target = 'new.md'
  await state.setMeta(sourceRecreationKey(base.fileId), JSON.stringify({ base, target }))
  await state.setMeta(
    'pull-write:file',
    JSON.stringify({
      base,
      from: base.path,
      target,
      wirePath: target,
      fileId: base.fileId,
      versionId: 'new',
      sha: base.sha,
      size: base.size,
      mtime: base.mtime,
      stageId: 'private-stage',
      heldOrder: 1,
    })
  )
  const found = await scan(fs, state, { excluded: () => false })
  expect(found.ops).toEqual([expect.objectContaining({ op: 'create', path: base.path })])
})

it.each(
  [true, false].flatMap((identity) =>
    [
      'staged before move',
      'staged unchanged note before move',
      'staged after move',
      'buffered after move',
      'staged missing source',
      ...(identity ? [] : ['staged unproven source']),
    ].map((point) => ({
      identity,
      point,
    }))
  )
)('settles $point with identity=$identity', async ({ point, identity }) => {
  const renamed = point.endsWith('after move')
  const fs = MemoryStreamingFS.caseInsensitive(new SimScheduler(1))
  const state = new MemoryStateStore()
  const unchangedNote = point === 'staged unchanged note before move'
  const old = Uint8Array.of(1),
    incoming = unchangedNote ? old : Uint8Array.of(2, 2),
    edit = Uint8Array.of(3, 3, 3)
  const base = {
    path: unchangedNote ? 'Name.md' : 'Name.bin',
    wirePath: unchangedNote ? 'Name.md' : 'Name.bin',
    fileId: 'file',
    versionId: 'old',
    sha: await sha256(old),
    size: old.length,
    mtime: 1,
  }
  const target = unchangedNote ? 'new.md' : renamed ? 'name.bin' : 'new.bin'
  await state.put(base)
  await fs.writeAtomic(base.path, old, 1)
  const sourceIdentity = identity ? await fs.fileIdentity(base.path) : undefined
  if (!identity) Object.defineProperty(fs, 'fileIdentity', { value: undefined })
  const version = { sha: await sha256(incoming), size: incoming.length }
  const stage = point.startsWith('staged') ? await fs.beginAtomicWrite(target, 4, base) : undefined
  if (stage) {
    await stage.append(0, incoming)
    await stage.seal(version)
  }
  await state.setMeta(
    'pull-write:file',
    JSON.stringify({
      ...version,
      fileId: 'file',
      versionId: 'new',
      wirePath: target,
      target,
      from: base.path,
      base,
      mtime: 4,
      sourceIdentity,
      stageId: stage?.id,
    })
  )
  if (renamed) await fs.move(base.path, target)
  else if (point !== 'staged unproven source') {
    await fs.remove(base.path)
    if (point !== 'staged missing source') await fs.writeAtomic(base.path, edit, 3)
  }
  const client = {
    getBlob: async () => incoming,
    openVersion: async () => ({
      size: incoming.length,
      read: async (at: number, length: number) => incoming.slice(at, at + length),
      assertUnchanged: async () => {},
      close: async () => {},
    }),
  }
  for (let start = 0; start < 2; start++) {
    const report = await recoverPendingPullWrites(fs, state, ['file'], client)
    expect(report.held).toEqual([])
    expect(await state.metadataKeys('pull-write:')).toEqual([])
    expect(await state.byFileId('file')).toMatchObject({ path: target, versionId: 'new' })
    expect(fs.snapshot().get(target)).toEqual(incoming)
    const found = await scan(fs, state, { excluded: () => false })
    expect(found.ops.some((op) => op.op === 'delete')).toBe(false)
    if (!renamed && point !== 'staged missing source') {
      expect(await fs.read(base.path)).toEqual(point === 'staged unproven source' ? old : edit)
      expect(found.ops).toContainEqual(expect.objectContaining({ op: 'create', path: base.path }))
    }
  }
})

it.each(table)('settles $source / $destination with identity=$identity at $cut', async (row) => {
  const fs =
    row.cut === 'before ledger'
      ? new MemoryStreamingFS(new SimScheduler(1))
      : new MemoryFileSystem()
  const state = new MemoryStateStore()
  const old = Uint8Array.of(1)
  const incoming = Uint8Array.of(2, 2)
  const localSource = Uint8Array.of(3, 3, 3)
  const localTarget = Uint8Array.of(4, 4, 4, 4)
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
  if (row.source !== 'absent')
    await fs.writeAtomic(base.path, row.source === 'old' ? old : localSource, 1)
  let sourceIdentity = row.identity
    ? row.cut === 'before write' && row.source === 'old'
      ? await fs.fileIdentity(base.path)
      : 'original-source-identity'
    : undefined
  if (!row.identity) Object.defineProperty(fs, 'fileIdentity', { value: undefined })
  Object.defineProperty(fs, 'installedFile', { value: async () => false })
  const target = 'new.bin'
  if (row.destination !== 'absent') {
    // These destination rows model the original moved object, including saves
    // in place. Replacement objects are exercised separately.
    await fs.writeAtomic(target, old, 1)
    if (row.identity && row.destination !== 'incoming')
      sourceIdentity = await fs.fileIdentity(target)
    await fs.editInPlace(target, { old, incoming, other: localTarget }[row.destination], 2)
  }
  const version = { sha: await sha256(incoming), size: incoming.length }
  const stage =
    fs instanceof MemoryStreamingFS && row.destination === 'incoming'
      ? await fs.beginAtomicWrite(target, 4, base)
      : undefined
  if (stage) {
    await stage.append(0, incoming)
    await stage.seal(version)
  }
  await state.setMeta(
    'pull-write:file',
    JSON.stringify({
      ...version,
      fileId: 'file',
      versionId: 'new',
      wirePath: target,
      target,
      from: base.path,
      base,
      mtime: 4,
      sourceIdentity,
      ...(row.cut === 'before write' || (!row.identity && row.destination === 'other')
        ? {}
        : { receiptId: 'attempted' }),
      ...(stage ? { stageId: stage.id } : {}),
      ...((row.cut === 'before ledger' && row.destination !== 'absent') ||
      (!row.identity && row.destination === 'other')
        ? { moveCompleted: true }
        : {}),
    })
  )
  const client = { getBlob: async () => incoming }
  for (let start = 0; start < 2; start++) {
    const report = await recoverPendingPullWrites(fs, state, ['file'], client)
    expect(report.held).toEqual([])
    const found = await scan(fs, state, { excluded: () => false })
    expect(found.ops.some((op) => op.op === 'delete')).toBe(false)
    expect(found.skipped).toEqual([])
    if (await fs.stat(base.path))
      expect(found.ops).toContainEqual(expect.objectContaining({ op: 'create', path: base.path }))
  }
  expect(await state.metadataKeys('pull-write:')).toEqual([])
  if (fs instanceof MemoryStreamingFS) expect(fs.stages.size).toBe(0)
  expect(await state.byFileId('file')).toMatchObject({ path: target, versionId: 'new' })
  expect(await fs.read(target)).toEqual(incoming)
  if (row.source === 'other') expect(await fs.read(base.path)).toEqual(localSource)
  if (row.source === 'old' && row.destination !== 'absent')
    expect(await fs.read(base.path)).toEqual(old)
  if (row.destination === 'other') expect([...fs.snapshot().values()]).toContainEqual(localTarget)
})
