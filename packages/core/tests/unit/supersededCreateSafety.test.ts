import { expect, it } from 'vitest'
import { mkdtemp, mkdir, writeFile, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { NodeFileSystem, SettlingFileSystem } from '@abele/sync-node'
import {
  MemoryFileSystem,
  MemoryStateStore,
  encodeText,
  sha256,
  type FileSystem,
  type Journal,
  type EngineClient,
} from '../../src/index.js'
import {
  fenceRestoredJournal,
  readReconciliation,
  requestReconciliation,
} from '../../src/reconciliation.js'

async function fixture(fs: FileSystem) {
  const state = new MemoryStateStore()
  const bytes = encodeText('unsent')
  const create = {
    op: 'create' as const,
    path: 'unsent.bin',
    sha: await sha256(bytes),
    size: bytes.length,
    mtime: 1,
  }
  await fs.writeAtomic('N.bin', encodeText('old'), 1)
  await state.put({
    path: 'N.bin',
    wirePath: 'N.bin',
    fileId: 'file',
    versionId: 'v1',
    sha: await sha256(encodeText('old')),
    size: 3,
    mtime: 1,
  })
  await state.setCursor(10)
  const journal: Journal = {
    origin: { cursor: 10, generation: null },
    commitAttempted: false,
    batchId: 'batch',
    idempotencyKey: 'key',
    startedAt: new Date().toISOString(),
    ops: [{ op: 'delete', file_id: 'file', base_version_id: 'v1' }, create],
    conflictSources: [
      {
        op: JSON.stringify(create),
        source: {
          path: create.path,
          sha: create.sha,
          size: create.size,
          mtime: 1,
          identity: 'captured',
        },
      },
    ],
  }
  await state.setJournal(journal)
  return { state, journal, bytes }
}
const client = { hasBlob: async () => false, versions: async () => [] } as unknown as EngineClient

it('recovers a deleted create through the production settling Node wrapper', async () => {
  await mkdir('.scratch', { recursive: true })
  const root = await mkdtemp(join(process.cwd(), '.scratch/recovery-wrapper-'))
  try {
    const raw = new NodeFileSystem(root),
      wrapped = new SettlingFileSystem(raw)
    for (const fs of [raw, wrapped]) {
      const { state } = await fixture(fs)
      await fenceRestoredJournal(state, 11, fs, undefined, client)
      expect(await state.getJournal()).toBeNull()
      expect(await fs.read('N.bin')).toEqual(encodeText('old'))
    }
  } finally {
    await rm(root, { recursive: true, force: true })
  }
})

it.each([
  '.abele-sync/lock',
  '.abele-sync/stages/11111111111111111111111111111111/meta.json',
  '.abele-sync/stages/11111111111111111111111111111111/foreign.md',
  '.abele-sync/journal.json',
  '.abele-sync/stages/11111111-1111-1111-1111-111111111111/meta.json',
  '.abele-sync/retained-removals/summary.json',
  '.abele-sync/foreign.bin',
  '.abele-sync/stages/foreign/notes.md',
  '.abele-sync/tmp/foreign',
  '.hidden/foreign.bin',
])(
  'distinguishes engine housekeeping from foreign recovery inventory changes (%s)',
  async (path) => {
    const fs = new MemoryFileSystem(),
      { state, journal } = await fixture(fs)
    const owned = !path.includes('foreign')
    // Keep the retained summary valid; payloads are still checked separately.
    await fs.writeAtomic(path, encodeText(path.endsWith('summary.json') ? '[]' : 'beat'), 1)
    const probing = {
      ...client,
      hasBlob: async () => {
        await fs.writeAtomic(
          path,
          encodeText(path.endsWith('summary.json') ? '[]' : 'next beat'),
          2
        )
        return false
      },
    } as EngineClient
    if (owned) {
      await fenceRestoredJournal(state, 11, fs, undefined, probing)
      expect(await state.getJournal()).toBeNull()
    } else {
      await expect(fenceRestoredJournal(state, 11, fs, undefined, probing)).rejects.toThrow(
        'unsent bytes'
      )
      expect(await state.getJournal()).toEqual(journal)
    }
    expect(await fs.read('N.bin')).toEqual(encodeText('old'))
  }
)

it('keeps a deleted-create journal when an engine-private payload still holds its bytes', async () => {
  const fs = new MemoryFileSystem(),
    { state, journal, bytes } = await fixture(fs)
  await fs.writeAtomic('.abele-sync/tmp/foreign-payload', bytes, 1)
  await expect(fenceRestoredJournal(state, 11, fs, undefined, client)).rejects.toThrow(
    'unsent bytes'
  )
  expect(await state.getJournal()).toEqual(journal)
  expect(await fs.read('.abele-sync/tmp/foreign-payload')).toEqual(bytes)
})

it.each(['later-edit', 'same-stat', 'submitted', 'uncaptured'] as const)(
  'handles a mixed edited/deleted-create journal conservatively (%s)',
  async (mode) => {
    const fs = new MemoryFileSystem(),
      { state, journal } = await fixture(fs)
    const edited = {
      ...journal.ops[1]!,
      path: 'edited.bin',
      sha: await sha256(encodeText('prior')),
      size: 5,
      mtime: 1,
      op: 'create' as const,
    }
    journal.ops.push(edited)
    journal.conflictSources!.push({
      op: JSON.stringify(edited),
      source: { path: edited.path, sha: edited.sha, size: 5, mtime: 1, identity: 'captured-edit' },
    })
    if (mode === 'submitted') journal.commitAttempted = true
    if (mode === 'uncaptured') journal.conflictSources = []
    await fs.writeAtomic(edited.path, encodeText('latest edit'), mode === 'same-stat' ? 1 : 2)
    await state.setJournal(journal)
    const recovery = fenceRestoredJournal(state, 11, fs, undefined, client)
    if (mode === 'later-edit') {
      await recovery
      expect(await state.getJournal()).toBeNull()
      expect((await readReconciliation(state))?.phase).toBe('requested')
      const archived = JSON.parse(
        (await state.getMeta((await state.metadataKeys('reconciliation-journal:'))[0]!))!
      )
      expect(archived.ops).toEqual([journal.ops[0], edited])
      expect(await fs.stat('unsent.bin')).toBeNull()
    } else {
      await expect(recovery).rejects.toThrow('unsent bytes')
      expect(await state.getJournal()).toEqual(journal)
    }
    expect(await fs.read(edited.path)).toEqual(encodeText('latest edit'))
    expect(await fs.read('N.bin')).toEqual(encodeText('old'))
  }
)

it.each([
  'local-copy',
  'server-copy',
  'unrecoverable',
  'cached-copy',
  'uncertain',
  'submitted',
  'probe-race',
  'later-edit',
] as const)(
  'reconciles an edited unsent create only with recoverable bytes or a later authored version (%s)',
  async (mode) => {
    const fs: FileSystem = new MemoryFileSystem(),
      { state, journal, bytes } = await fixture(fs)
    // Same-stat replacements remain ambiguous. A later edit has an advancing
    // source timestamp within this recent, never-submitted authored journal.
    await fs.writeAtomic('unsent.bin', encodeText('latest edit'), mode === 'later-edit' ? 2 : 1)
    if (mode === 'local-copy' || mode === 'probe-race') await fs.writeAtomic('copy.bin', bytes, 1)
    if (mode === 'uncertain') journal.conflictSources = undefined
    if (mode === 'submitted') journal.commitAttempted = true
    await state.setJournal(journal)
    if (mode === 'cached-copy') {
      await fs.writeAtomic('copy.bin', encodeText('other!'), 1)
      fs.fingerprint = async () => ({
        sha: await sha256(bytes),
        size: bytes.length,
        mtime: 1,
        generation: 'cached',
      })
    }
    const recoveryClient = {
      ...client,
      hasBlob: async () => ['server-copy', 'uncertain', 'submitted'].includes(mode),
      versions: async () => {
        if (mode === 'probe-race') await fs.writeAtomic('copy.bin', encodeText('other!'), 1)
        return []
      },
    } as EngineClient
    const recovery = fenceRestoredJournal(state, 11, fs, undefined, recoveryClient)
    if (mode === 'local-copy' || mode === 'server-copy' || mode === 'later-edit') {
      await recovery
      expect(await state.getJournal()).toBeNull()
      expect(await state.getMeta(`reconciliation-journal:${journal.idempotencyKey}`)).toBe(
        JSON.stringify(journal)
      )
    } else {
      await expect(recovery).rejects.toThrow('unsent bytes')
      expect(await state.getJournal()).toEqual(journal)
    }
    expect(await fs.read('unsent.bin')).toEqual(encodeText('latest edit'))
    expect(await fs.read('N.bin')).toEqual(encodeText('old'))
  }
)

it.each(['single', 'with-missing-create'] as const)(
  'preserves a journal whose present payload only matches a cached hash (%s)',
  async (mode) => {
    const fs: FileSystem = new MemoryFileSystem()
    const { state, journal, bytes } = await fixture(fs)
    const sha = await sha256(bytes)
    await fs.writeAtomic('unsent.bin', encodeText('other!'), 1)
    fs.fingerprint = async () => ({ sha, size: bytes.length, mtime: 1, generation: 'stale-index' })
    if (mode === 'with-missing-create') {
      const create = {
        op: 'create' as const,
        path: 'missing.bin',
        sha: await sha256(encodeText('missing')),
        size: 7,
        mtime: 1,
      }
      journal.ops.push(create)
      journal.conflictSources!.push({
        op: JSON.stringify(create),
        source: { path: create.path, sha: create.sha, size: 7, mtime: 1, identity: 'missing' },
      })
      await state.setJournal(journal)
    }
    await expect(fenceRestoredJournal(state, 11, fs, undefined, client)).rejects.toThrow(
      'unsent bytes'
    )
    expect(await state.getJournal()).toEqual(journal)
    expect(await fs.read('unsent.bin')).toEqual(encodeText('other!'))
  }
)

it.each(['buffered', 'streaming'] as const)(
  'rejects pruning when an indexed fingerprint hides a same-stat copy (%s)',
  async (mode) => {
    const fs: FileSystem = new MemoryFileSystem()
    const { state, journal, bytes } = await fixture(fs)
    await fs.writeAtomic('copy.bin', encodeText('other!'), 20)
    const cached = {
      sha: await sha256(encodeText('other!')),
      size: bytes.length,
      mtime: 20,
      generation: 'indexed',
    }
    fs.fingerprint = async (path) => {
      if (path === 'copy.bin') return cached
      const info = await fs.stat(path)
      if (!info) throw new Error('missing file')
      return {
        sha: await sha256(await fs.read(path)),
        size: info.size,
        mtime: info.mtime,
        generation: 'read',
      }
    }
    let closed = false
    if (mode === 'streaming')
      fs.openRead = async (path) => {
        const current = await fs.read(path)
        return {
          size: current.length,
          read: async (at, length) => current.slice(at, at + length),
          assertUnchanged: async () => {},
          close: async () => {
            closed = true
          },
        }
      }
    const before = await fs.stat('copy.bin')
    await fs.writeAtomic('copy.bin', bytes, 20)
    expect(await fs.stat('copy.bin')).toEqual(before)
    expect(await fs.fingerprint!('copy.bin')).toEqual(cached)
    await expect(fenceRestoredJournal(state, 11, fs, undefined, client)).rejects.toThrow(
      'unsent bytes'
    )
    expect(await state.getJournal()).toEqual(journal)
    expect(await fs.read('copy.bin')).toEqual(bytes)
    expect(closed).toBe(mode === 'streaming')
  }
)

it('revalidates all missing creates after the last server probe, including same-stat rewrites', async () => {
  const fs = new MemoryFileSystem(),
    { state, journal, bytes } = await fixture(fs)
  const second = {
    op: 'create' as const,
    path: 'second.bin',
    sha: await sha256(encodeText('second payload')),
    size: 14,
    mtime: 1,
  }
  journal.ops.push(second)
  journal.conflictSources!.push({
    op: JSON.stringify(second),
    source: { path: second.path, sha: second.sha, size: second.size, mtime: 1, identity: 'second' },
  })
  await state.setJournal(journal)
  await fs.writeAtomic('copy.bin', encodeText('other!'), 20)
  const before = await fs.stat('copy.bin')
  const probes: string[] = []
  const racing = {
    ...client,
    hasBlob: async (sha: string) => {
      probes.push(sha)
      if (sha === second.sha) await fs.writeAtomic('copy.bin', bytes, 20)
      return false
    },
  }
  await expect(fenceRestoredJournal(state, 11, fs, undefined, racing)).rejects.toThrow(
    'unsent bytes'
  )
  expect(probes).toEqual([journal.ops[1]!.op === 'create' ? journal.ops[1]!.sha : '', second.sha])
  expect(await fs.stat('copy.bin')).toEqual(before)
  expect(await fs.read('copy.bin')).toEqual(bytes)
  expect(await state.getJournal()).toEqual(journal)
})

for (const scenario of ['restored-delete', 'active-reconciliation'] as const) {
  it(`does not bypass remaining recovery checks: ${scenario}`, async () => {
    const fs = new MemoryFileSystem(),
      { state } = await fixture(fs)
    if (scenario === 'active-reconciliation') {
      await fs.remove('N.bin')
      await requestReconciliation(state, 'existing review')
    }
    await fenceRestoredJournal(state, 11, fs, undefined, client)
    expect(await state.getJournal()).toBeNull()
    expect((await readReconciliation(state))?.phase).toBe('requested')
    if (scenario === 'restored-delete') expect(await fs.read('N.bin')).toEqual(encodeText('old'))
  })
}

for (const folder of ['ignored', '.hidden']) {
  it(`does not drop a create whose bytes survive in ${folder} on Node`, async () => {
    const root = await mkdtemp(join(tmpdir(), 'superseded-'))
    try {
      const fs = new NodeFileSystem(root, { ignoreDirs: ['ignored'], skipHidden: true })
      const { state, journal, bytes } = await fixture(fs)
      await mkdir(join(root, folder))
      await writeFile(join(root, folder, 'copy.bin'), bytes)
      await expect(fenceRestoredJournal(state, 11, fs, undefined, client)).rejects.toThrow(
        'unsent bytes'
      )
      expect(await state.getJournal()).toEqual(journal)
      expect(await fs.read(`${folder}/copy.bin`)).toEqual(bytes)
    } finally {
      await rm(root, { recursive: true, force: true })
    }
  })
}

it('refuses when bytes appear elsewhere between inventory and the server probe', async () => {
  const fs = new MemoryFileSystem(),
    { state, journal, bytes } = await fixture(fs)
  const racing = {
    ...client,
    hasBlob: async () => {
      await fs.writeAtomic('elsewhere.bin', bytes, 20)
      return false
    },
  }
  await expect(fenceRestoredJournal(state, 11, fs, undefined, racing)).rejects.toThrow(
    'unsent bytes'
  )
  expect(await state.getJournal()).toEqual(journal)
  expect(await fs.read('elsewhere.bin')).toEqual(bytes)
})
