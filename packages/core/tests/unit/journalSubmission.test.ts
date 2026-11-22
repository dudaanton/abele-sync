import { expect, it } from 'vitest'
import {
  MemoryFileSystem,
  MemoryStateStore,
  ExpectedWrites,
  push,
  scan,
  resumeJournal,
  type EngineClient,
} from '../../src/index.js'

it('durably distinguishes an interrupted upload from an uncertain commit, including replay', async () => {
  const fs = new MemoryFileSystem(),
    state = new MemoryStateStore()
  await fs.writeAtomic('new.bin', new Uint8Array([1]), 1)
  const found = await scan(fs, state, { excluded: () => false })
  const interrupted = new Error('interrupted upload'),
    uncertain = new Error('lost response')
  let phase: 'upload' | 'commit' | 'replay' = 'upload'
  const client = {
    hasBlob: async () => {
      expect((await state.getJournal())?.commitAttempted).toBe(phase === 'replay')
      if (phase === 'upload') throw interrupted
      return true
    },
    commitRaw: async () => {
      expect((await state.getJournal())?.commitAttempted).toBe(true)
      throw uncertain
    },
  } as unknown as EngineClient
  const opts = { expected: new ExpectedWrites() }
  await expect(push(client, fs, state, found, opts)).rejects.toBe(interrupted)
  const initial = await state.getJournal()
  expect(initial?.commitAttempted).toBe(false)
  phase = 'commit'
  await expect(resumeJournal(client, fs, state, opts)).rejects.toBe(uncertain)
  expect((await state.getJournal())?.commitAttempted).toBe(true)
  phase = 'replay'
  await expect(resumeJournal(client, fs, state, opts)).rejects.toBe(uncertain)
  expect((await state.getJournal())?.idempotencyKey).toBe(initial?.idempotencyKey)
  expect((await state.getJournal())?.ops).toEqual(initial?.ops)
})
