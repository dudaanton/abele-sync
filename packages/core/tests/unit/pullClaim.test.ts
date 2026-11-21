import { expect, it } from 'vitest'
import { MemoryFileSystem } from '../../src/fs.js'
import { MemoryStateStore } from '../../src/state.js'
import { ExpectedWrites } from '../../src/echo.js'
import { pull } from '../../src/puller.js'
import type { EngineClient } from '../../src/engineClient.js'

it('checks the host claim during a long manifest request before accepting its page', async () => {
  const fs = new MemoryFileSystem(),
    state = new MemoryStateStore()
  let held = true
  const client = {
    manifest: async (
      _cursor: string | null,
      _limit?: number,
      _signal?: AbortSignal,
      pulse?: () => void
    ) => {
      held = false
      pulse?.()
      return { items: [], next: null, head_seq: 1 }
    },
    changes: async () => ({ items: [], next_since: 1, head_seq: 1 }),
  } as unknown as EngineClient
  await expect(
    pull(client, fs, state, {
      expected: new ExpectedWrites(),
      dirty: new Set(),
      filter: { excluded: () => false },
      stillHeld: () => held,
    })
  ).rejects.toMatchObject({ code: 'lost' })
  expect(await state.getCursor()).toBe(0)
})
