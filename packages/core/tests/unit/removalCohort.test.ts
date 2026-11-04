import { expect, it } from 'vitest'
import { MemoryFileSystem, MemoryStateStore, sha256 } from '../../src/index.js'
import * as retention from '../../src/removalRetention.js'
import type { ConditionalFileOperation, FileSystem } from '../../src/fs.js'
import { encodeAccessToken } from '@abele/sync-protocol'
import { V2EngineClient } from '../../src/v2Client.js'
import { captureDepartures, dispatchDepartures } from '../../src/departureSettlement.js'
import { FileOperationError } from '../../src/fileRetry.js'

const SUMMARY = '.abele-sync/retained-removals/summary.json'
type Cohort = { retain(op: ConditionalFileOperation): Promise<boolean>; close(): Promise<void> }
// Exercise the old lifecycle before the additive API exists, so the baseline
// failure measures summary I/O rather than a missing export.
const prepare =
  (
    retention as unknown as {
      prepareRemovalCohort?: (
        fs: FileSystem,
        items: { operation: ConditionalFileOperation }[]
      ) => Promise<Cohort>
    }
  ).prepareRemovalCohort ??
  (async (fs: FileSystem) => ({
    retain: (op: ConditionalFileOperation) => retention.retainRemoval(fs, op),
    close: async () => {},
  }))

async function fixture(count: number) {
  const fs = new MemoryFileSystem(),
    state = new MemoryStateStore()
  const bytes = new Uint8Array([1, 2, 3]),
    sha = await sha256(bytes)
  const operations: ConditionalFileOperation[] = []
  for (let i = 0; i < count; i++) {
    const path = `folder/${i}.md`
    await fs.writeAtomic(path, bytes, 1)
    operations.push({
      path,
      expected: { size: bytes.length, mtime: 1, sha },
      effect: { kind: 'remove' },
    })
  }
  return { fs, state, bytes, operations }
}

it('defers a per-file preparation failure without blocking another owner', async () => {
  const { fs, operations } = await fixture(2)
  const identity = fs.fileIdentity.bind(fs)
  const failure = new FileOperationError(operations[0]!.path, new Error('locked source'))
  fs.fileIdentity = async (path) => {
    if (path === operations[0]!.path) throw failure
    return identity(path)
  }
  const cohort = await retention.prepareRemovalCohort(
    fs,
    operations.map((operation) => ({ operation }))
  )
  try {
    await expect(cohort.retain(operations[0]!)).rejects.toBe(failure)
    expect(await cohort.retain(operations[1]!)).toBe(true)
  } finally {
    await cohort.close()
  }
  expect(await fs.stat(operations[0]!.path)).not.toBeNull()
})

it('dispatches an untracked removal to a native cohort handler with no file owners', async () => {
  const { fs, state } = await fixture(0)
  const scope = { kind: 'folder' as const, id: 'root', path: '/' }
  const client = new V2EngineClient(
    encodeAccessToken({ v: 1, address: 'https://example.test', key: 'k'.repeat(43), scope }),
    {
      fetch: async (url) =>
        new URL(String(url)).pathname === '/v2/connection'
          ? Response.json({
              protocol: 2,
              token_id: 'token',
              space_id: 'space',
              scope,
              status: 'active',
              limits: { max_file_bytes: 10000, quota_bytes: null },
            })
          : Response.json({ items: [], next: null, cursor: 0 }),
    }
  )
  await client.prepare(fs, state, () => false, undefined, true)
  let calls = 0
  client.onRemovalCohort = async (row) => {
    expect(row.base).toBeNull()
    calls++
    return true
  }
  await captureDepartures(
    state,
    [
      {
        connection: 'token',
        generation: null,
        event: {
          type: 'removal',
          file_id: 'missing',
          path: 'missing.md',
          cursor: 1,
          at: '2026-01-01T00:00:00.000Z',
        },
      },
    ],
    fs
  )
  await dispatchDepartures(state, client)
  expect(calls).toBe(1)
})

it.each([60, 1000])(
  'publishes %i owners before capture and uses constant summary saves',
  async (count) => {
    const { fs, operations } = await fixture(count)
    const write = fs.writeAtomic.bind(fs),
      conditional = fs.conditionalFile.bind(fs)
    let saves = 0,
      captures = 0
    fs.writeAtomic = async (path, bytes, mtime) => {
      if (path === SUMMARY) saves++
      return write(path, bytes, mtime)
    }
    fs.conditionalFile = async (op) => {
      if (
        (op.effect.kind === 'move' && op.effect.to.endsWith('/victim')) ||
        (op.effect.kind === 'remove' && op.effect.retainAt?.endsWith('/victim'))
      ) {
        captures++
        expect(await retention.retentionSnapshot(fs)).toHaveLength(count)
      }
      return conditional(op)
    }
    const cohort = await prepare(
      fs,
      operations.map((operation) => ({ operation }))
    )
    try {
      for (const op of operations) expect(await cohort.retain(op)).toBe(true)
    } finally {
      await cohort.close()
    }
    expect(captures).toBe(count)
    expect(saves).toBeLessThanOrEqual(3)
    expect((await retention.retentionSnapshot(fs)).every((row) => row.phase === 'committed')).toBe(
      true
    )
    console.log('removal cohort', { count, saves, captures })
  }
)

it('settles committed core decisions with constant recovery summary saves', async () => {
  const { fs, state, operations } = await fixture(60)
  for (const [i, op] of operations.entries()) {
    const base = {
      ...op.expected!,
      path: op.path,
      wirePath: op.path,
      fileId: `f${i}`,
      versionId: 'v',
    }
    await state.put(base)
    expect(await retention.captureRemoval(fs, state, base, async () => true)).toBe(true)
    await retention.commitRemoval(state, base, fs)
    await state.delete(base.path)
  }
  const write = fs.writeAtomic.bind(fs)
  let saves = 0
  fs.writeAtomic = async (path, bytes, mtime) => {
    if (path === SUMMARY) saves++
    return write(path, bytes, mtime)
  }
  await retention.recoverRemovals(fs, state)
  expect(saves).toBeLessThanOrEqual(2)
  expect(
    (await retention.retentionSnapshot(fs)).every(
      (row) => row.phase === 'committed' && !row.decision
    )
  ).toBe(true)
  expect(await state.metadataKeys('removal-decision:')).toEqual([])
})

it.each([false, true])(
  'batches a real 60-file V2 departure lifecycle (native callback=%s)',
  async (host) => {
    const { fs, state, operations, bytes } = await fixture(60)
    const scope = { kind: 'folder' as const, id: 'root', path: '/' }
    for (const [i, op] of operations.entries())
      await state.put({
        ...op.expected!,
        path: op.path,
        wirePath: op.path,
        fileId: `f${i}`,
        versionId: 'v',
      })
    const client = new V2EngineClient(
      encodeAccessToken({ v: 1, address: 'https://example.test', key: 'k'.repeat(43), scope }),
      {
        fetch: async (url) =>
          new URL(String(url)).pathname === '/v2/connection'
            ? Response.json({
                protocol: 2,
                token_id: 'token',
                space_id: 'space',
                scope,
                status: 'active',
                limits: { max_file_bytes: 10000, quota_bytes: null },
              })
            : Response.json({
                items: operations.map((op, i) => ({
                  type: 'removal',
                  file_id: `f${i}`,
                  path: op.path,
                  cursor: i + 1,
                  at: '2026-01-01T00:00:00.000Z',
                })),
                next: null,
                cursor: 60,
              }),
      }
    )
    await client.prepare(fs, state, () => false, undefined, true)
    if (host)
      client.onRemovalCohort = async (row, cohort) =>
        cohort.retain({
          path: row.base!.path,
          expected: row.base!,
          effect: { kind: 'remove' },
        })
    const page = await client.changes(0)
    await captureDepartures(state, page.departures, fs)
    const write = fs.writeAtomic.bind(fs)
    let saves = 0
    fs.writeAtomic = async (path, bytes, mtime) => {
      if (path === SUMMARY) saves++
      return write(path, bytes, mtime)
    }
    await dispatchDepartures(state, client)
    await retention.recoverRemovals(fs, state)
    expect(saves).toBeLessThanOrEqual(4)
    const rows = await retention.retentionSnapshot(fs)
    expect(rows).toHaveLength(60)
    for (const [i, op] of operations.entries()) {
      expect(await state.byFileId(`f${i}`)).toBeNull()
      expect(await fs.stat(op.path)).toBeNull()
    }
    for (const row of rows) expect(await fs.read(row.victim)).toEqual(bytes)
    expect(await state.metadataKeys('removal-decision:')).toEqual([])
    console.log('V2 removal lifecycle', { host, saves })
  }
)
