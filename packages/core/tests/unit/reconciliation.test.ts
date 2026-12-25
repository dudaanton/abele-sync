import { decorateStateTransactions } from '../helpers/stateTransactions.js'
import { expect, it } from 'vitest'
import { encodeAccessToken, validatePath, type V2CommitOp } from '@abele/sync-protocol'
import {
  encodeText,
  MemoryFileSystem,
  MemoryStateStore,
  ExpectedWrites,
  scan,
  push,
  sha256,
  type EngineClient,
  type FileSystem,
} from '../../src/index.js'
import { V2EngineClient } from '../../src/v2Client.js'
import {
  fenceRestoredJournal,
  preserveRestoredEdits,
  readReconciliation,
  reconciliationScan,
  requestReconciliation,
} from '../../src/reconciliation.js'

async function fixture() {
  const fs = new MemoryFileSystem()
  const state = new MemoryStateStore()
  const entry = {
    path: 'N.bin',
    wirePath: 'N.bin',
    fileId: 'file',
    versionId: 'old-version',
    sha: await sha256(encodeText('old')),
    size: 3,
    mtime: 10,
  }
  await state.put(entry)
  await state.setCursor(10)
  await fs.writeAtomic(entry.path, encodeText('old'), entry.mtime)
  return { fs, state, entry }
}
const all = { excluded: () => false }

for (const scenario of [
  'absent',
  'changed',
  'same-stat-change',
  'legacy',
  'attempted',
  'generation',
  'copy',
  'uploaded',
  'uncaptured',
  'old',
  'stage',
] as const) {
  it(`recovers only proven superseded unsubmitted creates: ${scenario}`, async () => {
    const { fs, state } = await fixture()
    const create = {
      op: 'create' as const,
      path: 'unsent.bin',
      sha: await sha256(encodeText('unsent')),
      size: 6,
      mtime: 1,
    }
    const journal = {
      origin: { cursor: 10, generation: scenario === 'generation' ? 'other' : null },
      batchId: 'batch',
      idempotencyKey: 'mixed',
      startedAt: new Date().toISOString(),
      commitAttempted: scenario === 'attempted',
      ops: [
        {
          op: 'move' as const,
          file_id: 'file',
          base_version_id: 'old-version',
          to_path: 'moved.bin',
        },
        create,
      ],
      conflictSources: [
        {
          op: JSON.stringify(create),
          source: { path: create.path, sha: create.sha, size: 6, mtime: 1, identity: 'captured' },
        },
      ],
    }
    if (scenario === 'legacy') delete (journal as { commitAttempted?: boolean }).commitAttempted
    if (scenario === 'uncaptured') journal.conflictSources = []
    if (scenario === 'old') journal.startedAt = new Date(Date.now() - 86400001).toISOString()
    if (scenario === 'stage')
      (fs as FileSystem).listStages = async function* () {
        yield { id: 'unknown', purpose: 'unknown' as const }
      }
    // Recreated source prevents the ordinary authored-journal shortcut.
    await fs.writeAtomic('moved.bin', encodeText('old'), 10)
    if (scenario === 'changed') await fs.writeAtomic(create.path, encodeText('edited'), 20)
    if (scenario === 'same-stat-change') await fs.writeAtomic(create.path, encodeText('edited'), 1)
    if (scenario === 'copy') await fs.writeAtomic('copy.bin', encodeText('unsent'), 20)
    await state.setJournal(journal)
    const client = { hasBlob: async () => scenario === 'uploaded' } as unknown as EngineClient
    if (scenario === 'absent' || scenario === 'changed') {
      await fenceRestoredJournal(state, 11, fs, undefined, client)
      const recovered = await state.getJournal()
      // Product rule: a later authored local edit supersedes an unsubmitted
      // create too. Archive/reconcile the recreated-source move, never replay it.
      expect(recovered).toBeNull()
      expect((await readReconciliation(state))?.phase).toBe('requested')
      // Restart after pruning/archival must not resurrect publication authority.
      await fenceRestoredJournal(state, 11, fs, undefined, client)
      expect(await state.getJournal()).toEqual(recovered)
    } else {
      await expect(fenceRestoredJournal(state, 11, fs, undefined, client)).rejects.toThrow(
        'unsent bytes'
      )
      expect(await state.getJournal()).toEqual(journal)
    }
    expect(await fs.read('N.bin')).toEqual(encodeText('old'))
    expect(await fs.read('moved.bin')).toEqual(encodeText('old'))
    if (scenario === 'changed' || scenario === 'same-stat-change')
      expect(await fs.read(create.path)).toEqual(encodeText('edited'))
  })
}

it('does not overwrite a save at the restored conflict destination during download', async () => {
  const { fs, state, entry } = await fixture()
  const sha = await sha256(encodeText('remote'))
  const path = `N (Conflicted copy remote ${sha.slice(0, 16)}).bin`
  const client = {
    versions: async () => [{ version_id: 'new', sha, size: 6, mtime: 20 }],
    versionBytes: async () => {
      await fs.writeAtomic(path, encodeText('saved'), 30)
      return encodeText('remote')
    },
  } as unknown as EngineClient
  await preserveRestoredEdits(client, fs, state, {
    ops: [
      {
        op: 'modify',
        file_id: entry.fileId,
        base_version_id: entry.versionId,
        sha: await sha256(encodeText('local')),
        size: 5,
        mtime: 30,
      },
    ],
  } as Parameters<typeof preserveRestoredEdits>[3])
  expect(await fs.read(path)).toEqual(encodeText('saved'))
  expect(await fs.read(`N (Conflicted copy remote ${sha.slice(0, 16)} 1).bin`)).toEqual(
    encodeText('remote')
  )
})

it.each([
  ['Café/'.normalize('NFD'), false],
  [('é'.repeat(100) + '/').repeat(4).normalize('NFD'), false],
  [('é'.repeat(100) + '/').repeat(5).normalize('NFD'), true],
] as const)(
  'keeps physical recovery parents and fits NFC wire lengths: %s',
  async (folder, rootFallback) => {
    for (const localMtime of [1, 30]) {
      const { fs, state, entry } = await fixture()
      await fs.remove(entry.path)
      await state.delete(entry.path)
      const path = folder + 'N.bin'
      await state.put({ ...entry, path, wirePath: path.normalize('NFC') })
      await fs.writeAtomic(path, encodeText('local'), localMtime)
      await requestReconciliation(state)
      const { found } = await reconciliationScan(fs, state, all, 11)
      const client = {
        versions: async () => [
          { version_id: 'remote', sha: await sha256(encodeText('remote')), size: 6, mtime: 20 },
        ],
        versionBytes: async () => encodeText('remote'),
      } as unknown as EngineClient
      await preserveRestoredEdits(client, fs, state, found)
      await preserveRestoredEdits(client, fs, state, found)
      const copies = []
      for await (const info of fs.list()) if (info.path !== path) copies.push(info.path)
      expect(copies).toHaveLength(1)
      const copy = copies[0]!
      expect(copy.slice(0, copy.lastIndexOf('/') + 1)).toBe(rootFallback ? '' : folder)
      expect(() => validatePath(copy.normalize('NFC'))).not.toThrow()
      expect(await fs.read(copy)).toEqual(encodeText(localMtime > 20 ? 'remote' : 'local'))
      expect(await fs.read(path)).toEqual(encodeText('local'))
    }
  }
)

it('accounts for proven committed deletes exactly once while archiving rather than replaying a stale journal', async () => {
  const { state, fs } = await fixture()
  const journal = {
    batchId: 'b',
    idempotencyKey: 'committed',
    startedAt: '2026-10-16T00:00:00Z',
    ops: [{ op: 'delete' as const, file_id: 'file', base_version_id: 'old-version' }],
  }
  await state.setJournal(journal)
  let reads = 0
  const client = {
    versions: async () => {
      reads++
      return [{ op: 'delete', version_id: 'deleted' }, { version_id: 'old-version' }]
    },
  } as unknown as EngineClient
  await fenceRestoredJournal(state, 11, fs, undefined, client)
  // A persisted recovery slot can be presented again with the same idempotency key.
  await state.setJournal(journal)
  await fenceRestoredJournal(state, 11, fs, undefined, client)
  expect(reads).toBe(1)
  expect(await state.getJournal()).toBeNull()
  expect(JSON.parse((await state.getMeta('reconciliation-journal:committed'))!)).toEqual(journal)
  const recent = JSON.parse((await state.getMeta('recent-deletes'))!) as [number, number][]
  expect(recent.reduce((sum, [, count]) => sum + count, 0)).toBe(1)
})

it('does not interpret a single backdated binary edit as a restored vault on restart', async () => {
  const { fs, state } = await fixture()
  await fs.writeAtomic('N.bin', encodeText('new'), 1)
  const result = await reconciliationScan(fs, state, all, 11)
  expect(result.reconciliation).toBeNull()
  expect(result.found.ops).toContainEqual(expect.objectContaining({ op: 'modify' }))
})

it('keeps an offline folder rename, new folder and file deletion out of review after only its own directory commits', async () => {
  const { fs, state, entry } = await fixture()
  await state.delete(entry.path)
  for (let index = 0; index < 32; index++) {
    const path = `old/child-${index}.md`
    await fs.writeAtomic(path, encodeText('same'), 10)
    await state.put({
      ...entry,
      path,
      wirePath: path,
      fileId: `child-${index}`,
      sha: await sha256(encodeText('same')),
      size: 4,
    })
  }
  const removed = encodeText('unique-deleted-bytes')
  await state.put({
    ...entry,
    path: 'deleted.bin',
    wirePath: 'deleted.bin',
    fileId: 'deleted',
    sha: await sha256(removed),
    size: removed.length,
  })
  await fs.writeAtomic('deleted.bin', removed, 10)
  await state.put({ ...entry, path: 'edited.md', wirePath: 'edited.md', fileId: 'edited' })
  await fs.writeAtomic('edited.md', encodeText('old'), 10)
  for (let index = 0; index < 32; index++)
    await fs.move(`old/child-${index}.md`, `renamed/child-${index}.md`)
  await fs.remove('deleted.bin')
  await fs.writeAtomic('created/inside.md', encodeText('new'), 11)
  await fs.writeAtomic('added.md', encodeText('new'), 11)
  await fs.writeAtomic('edited.md', encodeText('new'), 11)
  ;(fs as FileSystem).listDirectories = async function* () {
    yield { path: 'renamed', identity: 'old-inode', mtime: 10 }
    yield { path: 'created', identity: 'new-inode', mtime: 11 }
  }
  await state.setMeta(
    'v2-directories',
    JSON.stringify({
      directories: [
        {
          file_id: 'old-directory',
          version_id: 'old-version',
          path: 'old',
          kind: 'directory',
          mtime: 10,
          identity: 'old-inode',
          localPath: 'old',
        },
      ],
      removals: [],
    })
  )
  const directoryOps: V2CommitOp[] = []
  const scope = { kind: 'folder' as const, id: 'root', path: '/' }
  const token = encodeAccessToken({
    v: 1,
    address: 'https://local.test',
    key: 'k'.repeat(43),
    scope,
  })
  const directoryClient = new V2EngineClient(token, {
    fetch: async (input, init) => {
      const url = new URL(String(input))
      if (url.pathname === '/v2/connection')
        return Response.json({
          protocol: 2,
          token_id: 'local',
          space_id: 'space',
          scope,
          status: 'active',
          limits: { max_file_bytes: 10000000, quota_bytes: null },
        })
      if (url.pathname === '/v2/commit' && init?.method === 'POST') {
        const op = (JSON.parse(String(init.body)) as { ops: V2CommitOp[] }).ops[0]!
        directoryOps.push(op)
        const seq = 10 + directoryOps.length
        return Response.json(
          {
            cursor: seq,
            results: [
              {
                status: 'applied',
                file_id: 'file_id' in op ? op.file_id : 'new-directory',
                version_id: `directory-${seq}`,
                seq,
                path: op.op === 'mkdir' ? op.path : op.op === 'move_directory' ? op.to_path : 'old',
                sha: null,
                size: 0,
                mtime: 11,
              },
            ],
          },
          { headers: { 'abele-commit-base': String(seq - 1) } }
        )
      }
      throw new Error(`unexpected ${init?.method} ${url.pathname}`)
    },
  })
  await directoryClient.prepare(fs, state, undefined, undefined, true)
  await directoryClient.syncDirectories()
  expect(directoryOps.map((op) => op.op)).toEqual(['move_directory', 'mkdir'])
  const read = fs.read.bind(fs)
  let contentReads = 0
  fs.read = async (path) => {
    contentReads++
    return read(path)
  }
  const published: string[] = []
  const client = {
    locallyPublishedDirectorySeqs: () => directoryClient.locallyPublishedDirectorySeqs(),
    hasBlob: async () => true,
    commitRaw: async (
      ops: Array<{
        op: string
        file_id?: string
        path?: string
        to_path?: string
        sha?: string
        size?: number
        mtime?: number
      }>
    ) => {
      published.push(...ops.map((op) => op.op))
      return {
        replayed: false,
        body: {
          head_seq: 13,
          results: ops.map((op) => ({
            status: 'applied',
            file_id: op.file_id ?? op.path ?? '',
            version_id: 'sent',
            seq: 13,
            path: op.to_path ?? op.path ?? (op.file_id === 'edited' ? 'edited.md' : ''),
            sha: op.sha ?? null,
            size: op.size ?? 0,
            mtime: op.mtime ?? 10,
          })),
        },
      }
    },
  } as unknown as EngineClient
  const result = await reconciliationScan(fs, state, all, 12, undefined, undefined, true, client)
  expect(result.reconciliation).toBeNull()
  expect(result.found.hashes.size).toBeLessThan(32)
  expect(contentReads).toBeLessThan(32)
  const found = await scan(fs, state, all, { known: result.found })
  expect(found.ops).toContainEqual(expect.objectContaining({ op: 'delete', file_id: 'deleted' }))
  expect(found.ops).toContainEqual(expect.objectContaining({ op: 'modify', file_id: 'edited' }))
  expect(found.ops).toContainEqual(expect.objectContaining({ op: 'create', path: 'added.md' }))
  expect(found.ops).toContainEqual(
    expect.objectContaining({ op: 'create', path: 'created/inside.md' })
  )
  await push(client, fs, state, found, { expected: new ExpectedWrites() })
  expect(published).toContain('delete')
})

it('still requests review when another device advanced between local directory commits', async () => {
  const { fs, state } = await fixture()
  await fs.remove('N.bin')
  const client = {
    locallyPublishedDirectorySeqs: () => new Set([11, 13]),
    versions: async () => [{ version_id: 'old-version' }],
  } as unknown as EngineClient
  const result = await reconciliationScan(fs, state, all, 13, undefined, undefined, true, client)
  expect(result.reconciliation?.phase).toBe('requested')
})

it('still requests review for an old local profile without live publication receipts', async () => {
  const { fs, state } = await fixture()
  await fs.remove('N.bin')
  const client = {
    locallyPublishedDirectorySeqs: () => new Set<number>(),
    versions: async () => [{ version_id: 'old-version' }],
  } as unknown as EngineClient
  const result = await reconciliationScan(fs, state, all, 12, undefined, undefined, true, client)
  expect(result.reconciliation?.phase).toBe('requested')
})

it('protects a backdated binary divergence even beside unchanged files with backdated timestamps', async () => {
  const { fs, state, entry } = await fixture()
  await fs.writeAtomic(entry.path, encodeText('new'), 1)
  await state.put({ ...entry, path: 'Other.bin', wirePath: 'Other.bin', fileId: 'other' })
  await fs.writeAtomic('Other.bin', encodeText('old'), 1)
  const client = {
    versions: async () => [{ version_id: 'newer-version', sha: 'remote', mtime: 0 }],
  } as unknown as EngineClient
  const result = await reconciliationScan(fs, state, all, 11, undefined, undefined, true, client)
  expect(result.reconciliation?.phase).toBe('requested')
})

it('does not treat staged plugin sources or settled absence as evidence of a restore', async () => {
  const { fs, state, entry } = await fixture()
  const staged = []
  for (const [index, name] of ['main.js', 'manifest.json', 'styles.css'].entries()) {
    const path = `.obsidian/plugins/example/${name}`
    const file = { ...entry, path, wirePath: path, fileId: `plugin-${index}` }
    await state.put(file)
    await fs.writeAtomic(path, encodeText('new'), 1)
    staged.push({
      base: file.versionId,
      change: { file_id: file.fileId, path, version_id: 'remote', seq: 11 },
    })
  }
  await state.setMeta('deferred-changes', JSON.stringify({ staged }))
  expect((await reconciliationScan(fs, state, all, 11)).reconciliation).toBeNull()
  await fs.remove('.obsidian/plugins/example/main.js')
  expect((await reconciliationScan(fs, state, all, 11)).reconciliation).toBeNull()
})

it('does not mistake a backwards timestamp on unchanged bytes for restored edits', async () => {
  const { fs, state, entry } = await fixture()
  await fs.writeAtomic(entry.path, encodeText('old'), 1)
  await state.put({ ...entry, path: 'Other.bin', wirePath: 'Other.bin', fileId: 'other' })
  await fs.writeAtomic('Other.bin', encodeText('old'), 1)
  expect((await reconciliationScan(fs, state, all, 11)).reconciliation).toBeNull()
})

it('stops a restored destructive directory journal without changing its protocol document', async () => {
  const { fs, state } = await fixture()
  const raw = JSON.stringify({
    directories: [],
    pending: {
      key: 'old-key',
      op: { op: 'delete_directory', file_id: 'folder', base_version_id: 'old' },
    },
  })
  await state.setMeta('v2-directories', raw)
  await expect(reconciliationScan(fs, state, all, 11)).rejects.toThrow(
    'directory journal preserved'
  )
  expect(await state.getMeta('v2-directories')).toBe(raw)
  expect((await readReconciliation(state))?.phase).toBe('requested')
})

it('requires fresh review when a restored snapshot already contains an active reconciliation and confirmation', async () => {
  const { state, fs } = await fixture()
  await state.setMeta(
    'content-reconciliation',
    JSON.stringify({ phase: 'review', reason: 'old review' })
  )
  await state.setMeta(
    'delete-decision',
    JSON.stringify({ kind: 'confirm', fileIds: ['file'], at: 'old confirmation' })
  )
  await fs.remove('N.bin')
  await reconciliationScan(fs, state, all, 11)
  expect(await state.getMeta('delete-decision')).toBeNull()
})

it('preserves a mixed destructive journal and stops when its unsent bytes cannot be recovered from disk', async () => {
  const { state } = await fixture()
  const journal = {
    batchId: 'batch',
    idempotencyKey: 'mixed',
    startedAt: '2026-10-16T00:00:00Z',
    ops: [
      { op: 'delete' as const, file_id: 'file', base_version_id: 'old-version' },
      {
        op: 'create' as const,
        path: 'unsent.bin',
        sha: await sha256(encodeText('unsent')),
        size: 6,
        mtime: 1,
      },
    ],
  }
  await state.setJournal(journal)
  await expect(fenceRestoredJournal(state, 11)).rejects.toThrow('unsent bytes')
  expect(await state.getJournal()).toEqual(journal)
})

it('recognizes missing then reappearing tracked content even with unchanged metadata', async () => {
  const { fs, state } = await fixture()
  await fs.remove('N.bin')
  await reconciliationScan(fs, state, all, 10)
  expect(await readReconciliation(state)).toBeNull()
  await fs.writeAtomic('N.bin', encodeText('new'), 10)
  const result = await reconciliationScan(fs, state, all, 10)
  expect(result.reconciliation?.reason).toContain('reappeared')
  expect(result.found.ops).toContainEqual(
    expect.objectContaining({ op: 'modify', sha: await sha256(encodeText('new')) })
  )
})

it('preserves the exact destructive journal if archiving fails and retries without replay', async () => {
  const { state } = await fixture()
  const journal = {
    batchId: 'batch',
    idempotencyKey: 'receipt',
    startedAt: '2026-10-16T00:00:00Z',
    ops: [{ op: 'delete' as const, file_id: 'file', base_version_id: 'old-version' }],
  }
  await state.setJournal(journal)
  let inject = true
  decorateStateTransactions(state, (tx) => {
    const setMeta = tx.setMeta!.bind(tx)
    tx.setMeta = async (key, value) => {
      if (inject && key.startsWith('reconciliation-journal:')) throw new Error('disk full')
      await setMeta(key, value)
    }
  })
  await expect(fenceRestoredJournal(state, 11)).rejects.toThrow('disk full')
  expect(await state.getJournal()).toEqual(journal)
  inject = false
  await fenceRestoredJournal(state, 11)
  expect(await state.getJournal()).toBeNull()
  expect(JSON.parse((await state.getMeta('reconciliation-journal:receipt'))!)).toEqual(journal)
})

it('does not duplicate or overwrite recovery copies after a write succeeded before a crash', async () => {
  const { fs, state } = await fixture()
  await fs.writeAtomic('N.bin', encodeText('new'), 1)
  await requestReconciliation(state)
  const { found } = await reconciliationScan(fs, state, all, 11)
  const client = {
    versions: async () => [{ version_id: 'new-version', sha: 'different' }],
  } as unknown as EngineClient
  const write = fs.conditionalFile.bind(fs)
  fs.conditionalFile = async (op) => {
    await write(op)
    throw new Error('crash after write')
  }
  await expect(preserveRestoredEdits(client, fs, state, found)).rejects.toThrow('crash after write')
  fs.conditionalFile = write
  await preserveRestoredEdits(client, fs, state, found)
  const files = []
  for await (const info of fs.list()) files.push(info.path)
  expect(files).toHaveLength(2)
  for (const path of files) expect(await fs.read(path)).toEqual(encodeText('new'))
})

it('stops an incomplete full content reconciliation instead of calling unreadable content verified', async () => {
  const { fs, state } = await fixture()
  await requestReconciliation(state)
  fs.read = async () => {
    throw new Error('unreadable')
  }
  await expect(reconciliationScan(fs, state, all, 10)).rejects.toThrow('incomplete')
  expect((await readReconciliation(state))?.phase).toBe('requested')
})
