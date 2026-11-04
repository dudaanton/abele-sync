import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { expect, it } from 'vitest'
import * as retention from '@abele/sync-core'
import type { ConditionalFileOperation, FileSystem } from '@abele/sync-core'
import { NodeFileSystem } from '../../src/nodeFs.js'

type Cohort = { retain(op: ConditionalFileOperation): Promise<boolean>; close(): Promise<void> }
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

it('refuses an equal-content inode substituted after cohort preparation', async () => {
  const root = await mkdtemp(join(tmpdir(), 'removal-cohort-substitution-'))
  try {
    const fs = new NodeFileSystem(root),
      bytes = new Uint8Array([1, 2, 3])
    await fs.writeAtomic('a.md', bytes, 1)
    const expected = { ...(await fs.stat('a.md'))!, sha: await retention.sha256(bytes) }
    const op: ConditionalFileOperation = { path: 'a.md', expected, effect: { kind: 'remove' } }
    const cohort = await retention.prepareRemovalCohort(fs, [{ operation: op }])
    try {
      const original = await fs.fileIdentity('a.md')
      await fs.writeAtomic('a.md', bytes, expected.mtime)
      const replacement = await fs.fileIdentity('a.md')
      expect(replacement).not.toBe(original)
      expect(await cohort.retain(op)).toBe(false)
      expect(await fs.fileIdentity('a.md')).toBe(replacement)
      expect(await fs.read('a.md')).toEqual(bytes)
    } finally {
      await cohort.close()
    }
    expect(await retention.retentionSnapshot(fs)).toEqual([])
  } finally {
    await rm(root, { recursive: true, force: true })
  }
})

it.each([60, 1000])(
  'measures %i native retained removals with durable owners',
  async (count) => {
    const root = await mkdtemp(join(tmpdir(), 'removal-cohort-cost-'))
    try {
      const fs = new NodeFileSystem(root),
        bytes = new Uint8Array(128).fill(42)
      const sha = await retention.sha256(bytes),
        operations: ConditionalFileOperation[] = []
      for (let i = 0; i < count; i++) {
        const path = `folder/${i}.bin`
        await fs.writeAtomic(path, bytes, 1)
        const info = (await fs.stat(path))!
        operations.push({
          path,
          expected: { size: info.size, mtime: info.mtime, sha },
          effect: { kind: 'remove' },
        })
      }
      const write = fs.writeAtomic.bind(fs)
      let saves = 0
      fs.writeAtomic = async (path, bytes, mtime) => {
        if (path === '.abele-sync/retained-removals/summary.json') saves++
        return write(path, bytes, mtime)
      }
      const start = performance.now()
      const bulk = (
        retention as unknown as {
          retainRemovals?: (
            fs: FileSystem,
            operations: ConditionalFileOperation[]
          ) => Promise<boolean[]>
        }
      ).retainRemovals
      if (bulk) expect((await bulk(fs, operations)).every(Boolean)).toBe(true)
      else {
        const cohort = await prepare(
          fs,
          operations.map((operation) => ({ operation }))
        )
        try {
          for (const op of operations) expect(await cohort.retain(op)).toBe(true)
        } finally {
          await cohort.close()
        }
      }
      const elapsedMs = performance.now() - start
      const rows = await retention.retentionSnapshot(fs)
      expect(rows).toHaveLength(count)
      for (const row of rows) expect(await fs.read(row.victim)).toEqual(bytes)
      console.log('native removal benchmark', JSON.stringify({ count, saves, elapsedMs }))
    } finally {
      await rm(root, { recursive: true, force: true })
    }
  },
  1200000
)
