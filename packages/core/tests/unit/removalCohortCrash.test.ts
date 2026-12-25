import { expect, it } from 'vitest'
import { MemoryFileSystem, MemoryStateStore, sha256 } from '../../src/index.js'
import * as retention from '../../src/removalRetention.js'
import { transact } from '../../src/stateTransaction.js'
import { recoverRemovals as hostRecover } from '@abele/sync-core'

const SUMMARY = '.abele-sync/retained-removals/summary.json'
async function fixture() {
  const fs = new MemoryFileSystem(),
    state = new MemoryStateStore()
  const bytes = new Uint8Array([1, 2, 3]),
    sha = await sha256(bytes)
  const bases = []
  for (let i = 0; i < 3; i++) {
    const path = `folder/${i}.md`
    await fs.writeAtomic(path, bytes, 1)
    const base = { path, wirePath: path, fileId: `f${i}`, versionId: 'v', size: 3, mtime: 1, sha }
    await state.put(base)
    bases.push(base)
  }
  return { fs, state, bytes, bases }
}

it.each([0, 1, 3])(
  'recovers every durable boundary with %i committed ledger decisions',
  async (committed) => {
    const run = async (cut: number) => {
      const { fs, state, bases, bytes } = await fixture()
      let event = 0,
        poweredOff = false
      const boundary = () => {
        if (poweredOff || ++event === cut) {
          poweredOff = true
          throw new Error('power cut')
        }
      }
      const write = fs.writeAtomic.bind(fs),
        conditional = fs.conditionalFile.bind(fs),
        transaction = state.transaction.bind(state)
      fs.writeAtomic = async (path, bytes, mtime) => {
        if (path === SUMMARY) boundary()
        await write(path, bytes, mtime)
        if (path === SUMMARY) boundary()
      }
      fs.conditionalFile = async (op) => {
        boundary()
        const result = await conditional(op)
        boundary()
        return result
      }
      state.transaction = async (fn) => {
        boundary()
        const result = await transaction(fn)
        boundary()
        return result
      }
      let cohort: retention.RemovalCohort | undefined
      try {
        cohort = await retention.prepareCaptureCohort(fs, state, bases, { now: () => 1000 })
        for (const [at, base] of bases.entries()) {
          expect(
            await retention.captureRemoval(
              fs,
              state,
              base,
              async () => true,
              1000,
              undefined,
              base,
              undefined,
              cohort
            )
          ).toBe(true)
          if (at < committed)
            await transact(state, async (tx) => {
              await tx.delete(base.path)
              await retention.commitRemoval(tx, base, fs)
            })
        }
        await cohort.close()
        await retention.recoverRemovals(fs, state, { now: () => 2000 })
      } catch (error) {
        if (!(error instanceof Error) || error.message !== 'power cut') throw error
      } finally {
        // Power remains off during close: no new publication can occur. This
        // only releases the live-process reservation, as process death would.
        await cohort?.close().catch(() => {})
        fs.writeAtomic = write
        fs.conditionalFile = conditional
        state.transaction = transaction
      }
      await retention.recoverRemovals(fs, state, { now: () => 2000 })
      await retention.recoverRemovals(fs, state, { now: () => 2000 })
      const rows = await retention.retentionSnapshot(fs)
      for (const base of bases) {
        const entry = await state.byFileId(base.fileId)
        if (entry) expect(await fs.read(base.path)).toEqual(bytes)
        else {
          expect(await fs.stat(base.path)).toBeNull()
          const owner = rows.find((row) => row.path === base.path)
          expect(owner?.phase).toBe('committed')
          expect(await fs.read(owner!.victim)).toEqual(bytes)
        }
      }
      expect(await state.metadataKeys('removal-decision:')).toEqual([])
      expect(await state.metadataKeys('removal-source:')).toEqual([])
      return event
    }
    const events = await run(Infinity)
    expect(events).toBeGreaterThan(20)
    for (let cut = 1; cut <= events; cut++) await run(cut)
    console.log('cohort durable crash boundaries', events)
  }
)

it('preserves a racing public save and refuses to reuse an owner after rollback', async () => {
  const { fs, bases, bytes } = await fixture()
  const cohort = await retention.prepareRemovalCohort(
    fs,
    bases.map((base) => ({
      operation: {
        path: base.path,
        expected: base,
        effect: { kind: 'remove' as const },
      },
    }))
  )
  const first = bases[0]!
  const owner = cohort.owner(first)!
  try {
    expect(
      await cohort.retain({
        path: first.path,
        expected: first,
        effect: { kind: 'remove' },
        authorize: async () => {
          await fs.writeAtomic(first.path, new Uint8Array([9]), 2)
          return false
        },
      })
    ).toBe(false)
    expect(await fs.read(first.path)).toEqual(new Uint8Array([9]))
    expect(
      await cohort.retain({ path: first.path, expected: first, effect: { kind: 'remove' } })
    ).toBe(false)
  } finally {
    await cohort.close()
  }
  await retention.recoverRemovals(fs)
  expect(await fs.read(`${first.path}.sync-conflict-${owner}`)).toEqual(bytes)
  expect(await fs.read(first.path)).toEqual(new Uint8Array([9]))
})

it('bounds issued captures to four and stops starting files after cancellation', async () => {
  const { fs, bases, bytes } = await fixture()
  // More than one lane's worth, without a timing assertion.
  for (let i = 3; i < 12; i++) {
    const path = `folder/${i}.md`
    await fs.writeAtomic(path, bytes, 1)
    bases.push({ ...bases[0]!, path, wirePath: path, fileId: `f${i}` })
  }
  const stop = new AbortController()
  let release!: () => void, ready!: () => void
  const gate = new Promise<void>((resolve) => {
    release = resolve
  })
  const full = new Promise<void>((resolve) => {
    ready = resolve
  })
  let issued = 0,
    active = 0,
    peak = 0
  const conditional = fs.conditionalFile.bind(fs)
  fs.conditionalFile = async (op) => {
    if (op.effect.kind === 'remove' && op.effect.retainAt) {
      issued++
      peak = Math.max(peak, ++active)
      if (issued === 4) ready()
      await gate
      try {
        return await conditional(op)
      } finally {
        active--
      }
    }
    return conditional(op)
  }
  const pending = retention.retainRemovals(
    fs,
    bases.map((base) => ({ path: base.path, expected: base, effect: { kind: 'remove' as const } })),
    { signal: stop.signal }
  )
  await full
  stop.abort()
  release()
  await expect(pending).rejects.toThrow()
  expect(peak).toBe(4)
  expect(issued).toBe(4)
  await retention.recoverRemovals(fs)
  expect(await retention.retentionSnapshot(fs)).toHaveLength(4)
  for (const base of bases.slice(4)) expect(await fs.read(base.path)).toEqual(bytes)
})

it('protects live owners across module copies and equal IDs in independent vaults', async () => {
  const a = await fixture(),
    b = await fixture()
  const operation = (base: (typeof a.bases)[number]) => ({
    path: base.path,
    expected: base,
    effect: { kind: 'remove' as const },
  })
  const ca = await retention.prepareRemovalCohort(a.fs, [
    { id: 'shared-id', operation: operation(a.bases[0]!) },
  ])
  const cb = await retention.prepareRemovalCohort(b.fs, [
    { id: 'shared-id', operation: operation(b.bases[0]!) },
  ])
  try {
    expect(await ca.retain(operation(a.bases[0]!))).toBe(true)
    expect(await cb.retain(operation(b.bases[0]!))).toBe(true)
    await ca.close()
    await hostRecover(b.fs)
    expect(await b.fs.stat(b.bases[0]!.path)).toBeNull()
    expect((await retention.retentionSnapshot(b.fs))[0]?.phase).toBe('prepared')
  } finally {
    await ca.close()
    await cb.close()
  }
  expect((await retention.retentionSnapshot(b.fs))[0]?.phase).toBe('committed')
})

it('never downgrades a durable handover published by another summary reader', async () => {
  const { fs, state, bases, bytes } = await fixture()
  const base = bases[0]!
  const cohort = await retention.prepareCaptureCohort(fs, state, [base])
  try {
    expect(
      await retention.captureRemoval(
        fs,
        state,
        base,
        async () => true,
        undefined,
        undefined,
        base,
        undefined,
        cohort
      )
    ).toBe(true)
    await transact(state, async (tx) => {
      await tx.delete(base.path)
      await retention.commitRemoval(tx, base, fs)
    })
    // A prior SDK reader knows the same disk format, but not this process's
    // live-cohort reservation. Model its already durable phase/decision transfer.
    const rows = await retention.retentionSnapshot(fs)
    const row = rows[0]!
    await fs.writeAtomic(
      SUMMARY,
      new TextEncoder().encode(
        JSON.stringify([{ ...row, phase: 'committed', decision: undefined }])
      ),
      1
    )
    await state.setMeta(row.decision!, null)
  } finally {
    await cohort.close()
  }
  await retention.recoverRemovals(fs, state)
  expect(await fs.stat(base.path)).toBeNull()
  const row = (await retention.retentionSnapshot(fs))[0]!
  expect(row.phase).toBe('committed')
  expect(await fs.read(row.victim)).toEqual(bytes)
})

it.each([false, true])(
  'publishes an edited legacy orphan capture with public replacement: %s',
  async (replacement) => {
    const { fs, state, bases } = await fixture()
    const base = bases[0]!
    // Released captures wrote a decision key without a rollback owner.
    expect(
      await retention.retainRemoval(
        fs,
        {
          path: base.path,
          expected: base,
          effect: { kind: 'remove' },
        },
        { id: 'legacy', decision: 'removal-decision:legacy' }
      )
    ).toBe(true)
    const [row] = await retention.retentionSnapshot(fs)
    const edited = new Uint8Array([8])
    await fs.writeAtomic(row!.victim, edited, 2)
    if (replacement) await fs.writeAtomic(base.path, new Uint8Array([9]), 3)
    const peers = { lookup: async () => ({ status: 'none' as const }) }
    await retention.recoverRemovals(fs, state, { peerPublications: peers })
    expect(await fs.read(base.path + '.sync-conflict-legacy')).toEqual(edited)
    expect(await retention.retentionSnapshot(fs)).toEqual([])
    if (replacement) expect(await fs.read(base.path)).toEqual(new Uint8Array([9]))
    else expect(await fs.stat(base.path)).toBeNull()
  }
)
