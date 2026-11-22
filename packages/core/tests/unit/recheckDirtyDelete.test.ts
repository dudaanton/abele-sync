import { expect, it } from 'vitest'
import {
  ExpectedWrites,
  MemoryFileSystem,
  MemoryStateStore,
  pull,
  sha256,
} from '../../src/index.js'
import type { EngineClient } from '../../src/engineClient.js'

it.each([false, true])(
  'retains a manifest deletion until local work settles (edited=%s)',
  async (edited) => {
    const fs = new MemoryFileSystem()
    const state = new MemoryStateStore()
    const bytes = new TextEncoder().encode('published before pause')
    const entry = {
      path: 'note.md',
      wirePath: 'note.md',
      fileId: 'file',
      versionId: 'v1',
      sha: await sha256(bytes),
      size: bytes.length,
      mtime: 1,
    }
    await fs.writeAtomic(entry.path, bytes, 1)
    await state.put(entry)
    const current = edited ? new TextEncoder().encode('new unsent edit') : bytes
    if (edited) await fs.writeAtomic(entry.path, current, 2)
    // A resumed first pull has already recorded publication but not a cursor.
    await state.setCursor(0)
    const client = {
      manifest: async () => ({ items: [], head_seq: 2, next: null }),
      changes: async () => ({ items: [], head_seq: 2, next_since: 2 }),
    } as unknown as EngineClient
    const options = { expected: new ExpectedWrites(), filter: { excluded: () => false } }
    await pull(client, fs, state, {
      ...options,
      dirty: new Set([entry.path]),
      recheck: new Set([entry.fileId]),
    })
    expect(await fs.read(entry.path)).toEqual(current)
    // A fresh pull owner no longer receives the one-shot scope recheck set.
    await pull(client, fs, state, { ...options, dirty: new Set() })
    if (edited) {
      expect(await fs.read(entry.path)).toEqual(current)
      expect(await state.byFileId(entry.fileId)).toEqual(entry)
    } else {
      expect(await fs.stat(entry.path)).toBeNull()
      expect(await state.byFileId(entry.fileId)).toBeNull()
    }
  }
)
