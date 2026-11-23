import { expect, it } from 'vitest'
import { mkdir, mkdtemp, rm } from 'node:fs/promises'
import { resolve } from 'node:path'
import type { ChangeItem } from '@abele/sync-protocol'
import { NodeFileSystem } from '@abele/sync-node'
import {
  ExpectedWrites,
  MemoryFileSystem,
  MemoryStateStore,
  pull,
  push,
  scan,
  sha256,
} from '../../src/index.js'
import type { EngineClient } from '../../src/engineClient.js'
import { captureConflictSource, markConflictResidue } from '../../src/conflictResidue.js'
import type { FileSystem } from '../../src/fs.js'

async function withHost(host: 'memory' | 'node', run: (fs: FileSystem) => Promise<void>) {
  if (host === 'memory') return run(new MemoryFileSystem())
  await mkdir(resolve('.scratch'), { recursive: true })
  const root = await mkdtemp(resolve('.scratch/conflict-residue-'))
  try {
    await run(new NodeFileSystem(root))
  } finally {
    await rm(root, { recursive: true, force: true })
  }
}

for (const host of ['memory', 'node'] as const)
  it.each(['receipt', 'no-receipt', 'new-source', 'changed-copy'] as const)(
    `retires only proven untracked conflict residue before publishing a fresh create (${host}, %s)`,
    async (scenario) =>
      withHost(host, async (fs) => {
        const state = new MemoryStateStore(),
          bytes = new TextEncoder().encode('unsent edit'),
          sha = await sha256(bytes),
          copy = 'f4 (Conflicted copy Test).md'
        await fs.writeAtomic('f4.md', bytes, 2)
        await fs.writeAtomic(copy, bytes, 2)
        const source = await captureConflictSource(fs, 'f4.md', sha, bytes.length, sha256)
        if (scenario !== 'no-receipt')
          await markConflictResidue(fs, state, source!, copy, 'copy', sha256)
        // Installation/ownership arrives after the destructive feed event has
        // passed. There will be no further delete/move to trigger pull cleanup.
        await state.put({
          path: copy,
          wirePath: copy,
          fileId: 'copy',
          versionId: 'v1',
          sha,
          size: bytes.length,
          mtime: 2,
        })
        await state.setCursor(6)
        if (scenario === 'new-source') {
          await fs.remove('f4.md')
          await fs.writeAtomic('f4.md', bytes, 2)
        }
        if (scenario === 'changed-copy')
          await fs.writeAtomic(copy, new TextEncoder().encode('newer bytes'), 3)
        const found = await scan(fs, state, { excluded: () => false })
        let creates = 0
        const client = {
          hasBlob: async () => true,
          commitRaw: async (ops: Array<{ op: string; path?: string }>) => {
            creates += ops.filter((op) => op.op === 'create').length
            return {
              replayed: false,
              body: {
                head_seq: 6,
                results: ops.map(() => ({
                  status: 'rejected',
                  code: 'not_found',
                  message: 'existing conflict outcome unavailable',
                })),
              },
            }
          },
        } as unknown as EngineClient
        await push(client, fs, state, found, { expected: new ExpectedWrites() })
        expect(creates).toBe(scenario === 'receipt' ? 0 : 1)
        if (scenario === 'receipt') expect(await fs.stat('f4.md')).toBeNull()
        else expect(await fs.read('f4.md')).toEqual(bytes)
        expect(await fs.read(copy)).toEqual(
          scenario === 'changed-copy' ? new TextEncoder().encode('newer bytes') : bytes
        )
      })
  )

for (const host of ['memory', 'node'] as const)
  it(`settles a deleted untracked path whose bytes are already an owned conflict copy (${host})`, async () =>
    withHost(host, async (fs) => {
      const state = new MemoryStateStore()
      const bytes = new TextEncoder().encode('unsent edit')
      const sha = await sha256(bytes)
      const copy = 'f7 (Conflicted copy Test).md'
      await fs.writeAtomic('f7.md', bytes, 2)
      await fs.writeAtomic(copy, bytes, 2)
      await state.put({
        path: copy,
        wirePath: copy,
        fileId: 'copy',
        versionId: 'copy-v1',
        sha,
        size: bytes.length,
        mtime: 2,
      })
      const source = await captureConflictSource(fs, 'f7.md', sha, bytes.length, sha256)
      expect(source).not.toBeNull()
      await markConflictResidue(fs, state, source!, copy, 'copy', sha256)
      await state.setCursor(1)
      const change: ChangeItem = {
        seq: 2,
        file_id: 'old',
        version_id: 'deleted',
        path: 'f7.md',
        prev_path: null,
        op: 'delete',
        sha: null,
        size: null,
        mtime: null,
        kind: 'note',
        actor: { kind: 'key', id: 'other', name: 'other' },
        at: '',
      }
      const client = {
        changes: async () => ({ items: [change], head_seq: 2, next_since: 2 }),
        manifest: async () => ({ items: [], head_seq: 2, next: null, generation: 'g' }),
      } as unknown as EngineClient
      await pull(client, fs, state, {
        dirty: new Set(['f7.md']),
        noted: new Set(),
        filter: { excluded: () => false },
        expected: new ExpectedWrites(),
      })
      expect(await state.getCursor()).toBe(2)
      expect(await fs.stat('f7.md')).toBeNull()
      expect(await fs.read(copy)).toEqual(bytes)
    }))

for (const host of ['memory', 'node'] as const)
  it(`settles a moved untracked path whose bytes are already an owned conflict copy (${host})`, async () =>
    withHost(host, async (fs) => {
      const state = new MemoryStateStore()
      const bytes = new TextEncoder().encode('unsent edit')
      const remote = new TextEncoder().encode('remote base')
      const sha = await sha256(bytes)
      const copy = 'f7 (Conflicted copy Test).md'
      await fs.writeAtomic('f7.md', bytes, 2)
      await fs.writeAtomic(copy, bytes, 2)
      await state.put({
        path: copy,
        wirePath: copy,
        fileId: 'copy',
        versionId: 'copy-v1',
        sha,
        size: bytes.length,
        mtime: 2,
      })
      const source = await captureConflictSource(fs, 'f7.md', sha, bytes.length, sha256)
      expect(source).not.toBeNull()
      await markConflictResidue(fs, state, source!, copy, 'copy', sha256)
      await state.setCursor(1)
      const change: ChangeItem = {
        seq: 2,
        file_id: 'old',
        version_id: 'moved',
        path: 'm19.md',
        prev_path: 'f7.md',
        op: 'move',
        sha: await sha256(remote),
        size: remote.length,
        mtime: 1,
        kind: 'note',
        actor: { kind: 'key', id: 'other', name: 'other' },
        at: '',
      }
      const client = {
        changes: async () => ({ items: [change], head_seq: 2, next_since: 2 }),
        manifest: async () => ({ items: [], head_seq: 2, next: null, generation: 'g' }),
        getBlob: async () => remote,
      } as unknown as EngineClient
      await pull(client, fs, state, {
        dirty: new Set(['f7.md']),
        noted: new Set(),
        filter: { excluded: () => false },
        expected: new ExpectedWrites(),
      })
      expect(await state.getCursor()).toBe(2)
      expect(await fs.stat('f7.md')).toBeNull()
      expect(await fs.read(copy)).toEqual(bytes)
      expect(await fs.read('m19.md')).toEqual(remote)
    }))

it('keeps an unrelated untracked draft even when tracked template bytes match', async () => {
  const fs = new MemoryFileSystem()
  const state = new MemoryStateStore()
  const bytes = new TextEncoder().encode('shared template')
  const sha = await sha256(bytes)
  await fs.writeAtomic('template.md', bytes, 2)
  await fs.writeAtomic('draft.md', bytes, 2)
  await state.put({
    path: 'template.md',
    wirePath: 'template.md',
    fileId: 'template',
    versionId: 'v1',
    sha,
    size: bytes.length,
    mtime: 2,
  })
  await state.setCursor(1)
  const change: ChangeItem = {
    seq: 2,
    file_id: 'old-draft',
    version_id: 'deleted',
    path: 'draft.md',
    prev_path: null,
    op: 'delete',
    sha: null,
    size: null,
    mtime: null,
    kind: 'note',
    actor: { kind: 'key', id: 'other', name: 'other' },
    at: '',
  }
  const client = {
    changes: async () => ({ items: [change], head_seq: 2, next_since: 2 }),
    manifest: async () => ({ items: [], head_seq: 2, next: null, generation: 'g' }),
  } as unknown as EngineClient
  await pull(client, fs, state, {
    dirty: new Set(['draft.md']),
    noted: new Set(),
    filter: { excluded: () => false },
    expected: new ExpectedWrites(),
  })
  expect(await fs.read('draft.md')).toEqual(bytes)
  expect(await state.getCursor()).toBe(1)
})

it('does not attribute a replacement file with identical bytes to an old conflict receipt', async () => {
  const fs = new MemoryFileSystem()
  const state = new MemoryStateStore()
  const bytes = new TextEncoder().encode('same bytes')
  const sha = await sha256(bytes)
  await fs.writeAtomic('draft.md', bytes, 2)
  const source = await captureConflictSource(fs, 'draft.md', sha, bytes.length, sha256)
  expect(source).not.toBeNull()
  await fs.remove('draft.md')
  await fs.writeAtomic('draft.md', bytes, 2)
  await markConflictResidue(fs, state, source!, 'draft (Conflicted copy).md', 'copy', sha256)
  expect(await state.getMeta('conflict-residue:draft.md')).toBeNull()
  expect(await fs.read('draft.md')).toEqual(bytes)
})
