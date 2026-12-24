import { expect, it } from 'vitest'
import { MemoryFileSystem } from '../../src/fs.js'
import { encodeText, sha256 } from '../../src/hash.js'
import { MemoryStateStore, type StateEntry } from '../../src/state.js'
import { scan, type ScanResult } from '../../src/scanner.js'
import { sourcesFromScan } from '../../src/pushSources.js'
import { batches, preferring } from '../../src/pushBatches.js'
import { judgeDeletes } from '../../src/deletes.js'
import { foldPush } from '../../src/engineTypes.js'
import { ScanWork, bindScanScheduling } from '../../src/scanWork.js'
import type { CommitOp } from '@abele/sync-protocol'

const N = 33000

it('bounds upload-source indexing and invalidation slices at 33k entries', async () => {
  let slice = 0,
    peak = 0,
    visits = 0,
    yields = 0
  const visit = () => {
    visits++
    peak = Math.max(peak, ++slice)
  }
  class ObservedMap extends Map<string, string> {
    override *[Symbol.iterator](): Generator<[string, string], undefined> {
      for (const row of super[Symbol.iterator]()) {
        visit()
        yield row
      }
      return undefined
    }
  }
  const hashes = new ObservedMap()
  for (let i = 0; i < N; i++) hashes.set(`p${i}`, `sha${i}`)
  const state = new MemoryStateStore()
  bindScanScheduling(state, () => ({
    yieldTask: async () => {
      slice = 0
      yields++
    },
  }))
  const fs = new MemoryFileSystem()
  await fs.writeAtomic('p0', new Uint8Array([1]), 1)
  const found: ScanResult = {
    hashes,
    diskPaths: new Map(),
    infos: new Map(),
    dirty: new Set(),
    ops: [],
    skipped: [],
    collisions: [],
  }
  const sources = sourcesFromScan(fs, found, state)
  await sources.bytes('sha0')
  // Repeated failures must use a reverse index, not visit all 33k paths per sha.
  for (let i = 0; i < 50; i++) await sources.invalidate?.(`sha${i}`)
  expect(peak).toBeLessThanOrEqual(256)
  expect(visits).toBeLessThanOrEqual(N)
  expect(yields).toBeGreaterThan(0)
  console.log('source budget', { peak, visits, yields })
})

it('budgets batch and preference construction without splitting move/modify pairs', async () => {
  let slice = 0,
    peak = 0,
    yields = 0
  const ops: CommitOp[] = Array.from({ length: N }, (_, i) => ({
    get op() {
      peak = Math.max(peak, ++slice)
      return 'create' as const
    },
    path: `p${i}`,
    sha: 'sha',
    size: 1,
    mtime: 1,
  }))
  const work = new ScanWork({
    yieldTask: async () => {
      slice = 0
      yields++
    },
  })
  const result = await batches(ops, work)
  expect(result.flat()).toEqual(ops)
  // A visit may inspect the operation kind several times; at most eight reads
  // per item, with 256 items in a slice, including pairing and byte accounting.
  expect(peak).toBeLessThanOrEqual(8 * 256)
  expect(yields).toBeGreaterThan(0)
  console.log('batch budget', { peak, yields })
})

it('pairs 33k renamed files in linear work and budgets the scan tail', async () => {
  const fs = new MemoryFileSystem(),
    state = new MemoryStateStore()
  const known = { hashes: new Map<string, string>(), infos: new Map(), verified: new Set<string>() }
  let slice = 0,
    peak = 0,
    comparisons = 0,
    yields = 0
  for (let i = 0; i < N; i++) {
    const old = `old/${i}.bin`,
      path = `new/${i}.bin`,
      bytes = encodeText(String(i).padStart(5, '0')),
      // The bytes' own digest: the scan reads a file before it sends a move decided by it.
      sha = await sha256(bytes)
    await fs.writeAtomic(path, bytes, 1)
    known.hashes.set(path, sha)
    known.infos.set(path, await fs.stat(path))
    await state.put({
      path: old,
      wirePath: old,
      fileId: `f${i}`,
      versionId: 'v',
      size: 5,
      mtime: 1,
      sha,
    })
  }
  const all = state.all.bind(state)
  state.all = async function* () {
    for await (const entry of all())
      yield {
        ...entry,
        get sha() {
          comparisons++
          peak = Math.max(peak, ++slice)
          return entry.sha
        },
      } as StateEntry
  }
  const found = await scan(
    fs,
    state,
    { excluded: () => false },
    {
      known,
      yieldTask: async () => {
        slice = 0
        yields++
      },
    }
  )
  expect(found.ops).toHaveLength(N)
  expect(found.ops.every((op) => op.op === 'move')).toBe(true)
  expect(comparisons).toBeLessThanOrEqual(4 * N)
  expect(peak).toBeLessThanOrEqual(256)
  expect(yields).toBeGreaterThan(0)
  console.log('rename budget', { peak, comparisons, yields })
}, 120000)

it('budgets preference, result merging and delete judgement at 33k entries', async () => {
  let slice = 0,
    peak = 0,
    yields = 0
  const visit = () => {
    peak = Math.max(peak, ++slice)
  }
  const work = new ScanWork({
    yieldTask: async () => {
      slice = 0
      yields++
    },
  })
  const ops: CommitOp[] = Array.from({ length: N }, (_, i) => ({
    get op() {
      visit()
      return 'create' as const
    },
    path: `p${i}`,
    sha: 'sha',
    size: 1,
    mtime: 1,
  }))
  const preferred = await preferring(ops, 'mine', work)
  expect(preferred).toHaveLength(N)
  const judged = await judgeDeletes(ops, [], { excluded: () => false }, new Set(), false, {}, work)
  expect(judged.send).toBe(ops)
  const paths = Array.from({ length: N }, (_, i) => `p${i}`)
  const observed = paths[Symbol.iterator].bind(paths)
  paths[Symbol.iterator] = function* (): Generator<string, undefined> {
    for (const path of { [Symbol.iterator]: observed }) {
      visit()
      yield path
    }
    return undefined
  }
  const report = {
    committed: null,
    applied: 0,
    merged: 0,
    conflicts: 0,
    rejected: [],
    replayed: false,
    kept: paths,
  }
  const merged = await foldPush(report, report, work)
  expect(merged.kept).toHaveLength(2 * N)
  expect(peak).toBeLessThanOrEqual(2 * 256)
  expect(yields).toBeGreaterThan(0)
  console.log('merge/preference/delete budget', { peak, yields })
})

it('sorts stably in bounded slices and stops at the next cancellation checkpoint', async () => {
  let slice = 0,
    peak = 0,
    yields = 0
  const items = Array.from({ length: N }, (_, i) => ({ key: i % 7, at: i }))
  const work = new ScanWork({
    yieldTask: async () => {
      slice = 0
      yields++
    },
  })
  await work.sort(items, (a, b) => {
    peak = Math.max(peak, ++slice)
    return a.key - b.key
  })
  expect(peak).toBeLessThanOrEqual(256)
  expect(yields).toBeGreaterThan(0)
  for (let i = 1; i < items.length; i++) {
    const a = items[i - 1]!,
      b = items[i]!
    expect(a.key < b.key || (a.key === b.key && a.at < b.at)).toBe(true)
  }
  const controller = new AbortController()
  let visited = 0
  const cancelled = new ScanWork({
    signal: controller.signal,
    yieldTask: async () => {
      controller.abort()
    },
  })
  await expect(
    cancelled.collect(items, () => {
      visited++
      return true
    })
  ).rejects.toThrow()
  expect(visited).toBeLessThanOrEqual(256)
  console.log('sort budget', { peak, yields, cancellationVisits: visited })
})
