import { expect, it } from 'vitest'
import {
  ExpectedWrites,
  MemoryFileSystem,
  MemoryStateStore,
  pull,
  sha256,
  type EngineClient,
} from '../../src/index.js'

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

it('keeps an equal-byte replacement absent from the old identity manifest', async () => {
  const fs = new MemoryFileSystem()
  const state = new MemoryStateStore()
  await fs.writeAtomic('x.bin', bytes, 1)
  await state.put(await row())
  const client = {
    manifest: async () => ({ items: [], head_seq: 2, next: null }),
    changes: async () => ({ items: [], next_since: 2, head_seq: 2 }),
  } as unknown as EngineClient
  const report = await pull(client, fs, state, {
    expected: new ExpectedWrites(),
    dirty: new Set(),
    filter: { excluded: () => false },
    recheck: new Set(['f']),
    peerPublications: { lookup: async () => ({ status: 'unavailable' }) },
  })
  expect(await fs.stat('x.bin')).not.toBeNull()
  expect(report.held).toEqual([expect.objectContaining({ file_id: 'f' })])
})
