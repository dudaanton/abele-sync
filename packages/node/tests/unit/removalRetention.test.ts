import { mkdtemp, rm, open, mkdir, writeFile, readFile, symlink, readdir } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import { randomUUID } from 'node:crypto'
import { expect, it, vi } from 'vitest'
import { sha256, retentionSnapshot, recoverRemovals } from '@abele/sync-core'
import { NodeFileSystem } from '../../src/nodeFs.js'
import { retentionHandedOver } from '../../src/removalSafety.js'

it('D-233 exposes an ownerless modern capture as a visible conflict when its summary is unreadable', async () => {
  const root = await mkdtemp(join(tmpdir(), 'removal-modern-summary-'))
  try {
    const fs = new NodeFileSystem(root),
      bytes = new Uint8Array([7])
    await fs.writeAtomic('a.md', bytes, 1)
    await fs.conditionalFile({
      path: 'a.md',
      expected: { ...(await fs.stat('a.md'))!, sha: await sha256(bytes) },
      effect: { kind: 'remove' },
    })
    const [owner] = await retentionSnapshot(fs)
    await writeFile(join(root, '.abele-sync/retained-removals/summary.json'), '{')
    await fs.recoverConditionalFiles()
    expect(await fs.read(`Recovered.sync-conflict-${owner!.id}`)).toEqual(bytes)
    expect(await fs.stat('victim')).toBeNull()
    expect(await retentionSnapshot(fs)).toEqual([])
  } finally {
    await rm(root, { recursive: true, force: true })
  }
})

it.each([false, true])(
  'D-233 rebuilds an interrupted summary even with a migration marker (marker=%s)',
  async (marker) => {
    const root = await mkdtemp(join(tmpdir(), 'removal-summary-cut-'))
    try {
      const retained = join(root, '.abele-sync/retained-removals')
      await mkdir(join(root, 'docs'))
      await mkdir(join(retained, 'legacy/docs'), { recursive: true })
      await writeFile(join(retained, 'legacy/docs/a.md'), 'unique retained bytes')
      await writeFile(join(retained, 'summary.json'), marker ? '[{"id":' : '')
      await writeFile(join(retained, `summary.json-${'a'.repeat(32)}.tmp`), '')
      if (marker) await writeFile(join(retained, 'legacy-migrated'), '1')
      for (let restart = 0; restart < 3; restart++)
        await new NodeFileSystem(root).recoverConditionalFiles()
      expect(await readFile(join(root, 'docs/a.md'), 'utf8')).toBe('unique retained bytes')
      expect(JSON.parse(await readFile(join(retained, 'summary.json'), 'utf8'))).toEqual([])
      expect(await readFile(join(retained, 'legacy-migrated'), 'utf8')).toBe('1')
      expect(retentionHandedOver(retained)).toBe(true)
    } finally {
      await rm(root, { recursive: true, force: true })
    }
  }
)

it('D-234 recovers around a symlink parent without touching its target or blocking another item', async () => {
  const base = await mkdtemp(join(tmpdir(), 'removal-parent-link-'))
  const root = join(base, 'vault'),
    outside = join(base, 'outside')
  try {
    await mkdir(outside)
    const retained = join(root, '.abele-sync/retained-removals')
    await mkdir(join(retained, 'legacy/docs'), { recursive: true })
    await mkdir(join(retained, 'other'), { recursive: true })
    await writeFile(join(retained, 'legacy/docs/a.md'), 'unique retained bytes')
    await writeFile(join(retained, 'other/b.md'), 'other retained bytes')
    await symlink(outside, join(root, 'docs'))
    for (let restart = 0; restart < 3; restart++)
      await new NodeFileSystem(root).recoverConditionalFiles()
    expect(await readFile(join(root, 'Recovered.sync-conflict-legacy'), 'utf8')).toBe(
      'unique retained bytes'
    )
    expect(await readFile(join(root, 'b.md'), 'utf8')).toBe('other retained bytes')
    expect(await readdir(outside)).toEqual([])
    expect(retentionHandedOver(retained)).toBe(true)
  } finally {
    await rm(base, { recursive: true, force: true })
  }
})

it('refuses an expected-absent removal of an occupied name without recursive capture', async () => {
  const root = await mkdtemp(join(tmpdir(), 'removal-absence-'))
  try {
    const fs = new NodeFileSystem(root)
    await fs.writeAtomic('a.md', new Uint8Array([1]), 1)
    expect(
      await fs.conditionalFile({ path: 'a.md', expected: null, effect: { kind: 'remove' } })
    ).toBe(false)
    expect(await fs.read('a.md')).toEqual(new Uint8Array([1]))
  } finally {
    await rm(root, { recursive: true, force: true })
  }
})

it.each(['write', 'stage'] as const)(
  'retains a displaced %s victim until owner acknowledgement and protects late writes',
  async (kind) => {
    const root = await mkdtemp(join(tmpdir(), 'publication-retention-'))
    try {
      const fs = new NodeFileSystem(root),
        original = new Uint8Array([1]),
        next = new Uint8Array([3])
      await fs.writeAtomic('a.md', original, 1)
      const expected = { ...(await fs.stat('a.md'))!, sha: await sha256(original) }
      const writer = await open(join(root, 'a.md'), 'r+')
      try {
        let acknowledge: () => Promise<void>
        if (kind === 'write') {
          expect(
            await fs.conditionalFile({
              path: 'a.md',
              expected,
              effect: { kind: 'write', bytes: next, mtime: 2, receipt: 'receipt' },
            })
          ).toBe(true)
          acknowledge = () => fs.discardInstallation('receipt')
        } else {
          const stage = await fs.beginAtomicWrite('a.md', 2, expected)
          await stage.append(0, next)
          await stage.seal({ size: 1, sha: await sha256(next) })
          await stage.commit()
          acknowledge = () => stage.discard()
        }
        const [row] = await retentionSnapshot(fs)
        expect(row).toBeDefined()
        await recoverRemovals(fs, undefined, { now: () => row!.capturedAt + 8 * 86400000 })
        expect(await retentionSnapshot(fs)).toHaveLength(1)
        await writer.write(new Uint8Array([2]), 0, 1, 0)
        await acknowledge()
        await recoverRemovals(fs, undefined, { now: () => row!.capturedAt + 8 * 86400000 })
        expect(await fs.read('a.md')).toEqual(next)
        expect(await fs.read(`a.md.sync-conflict-${row!.id}`)).toEqual(new Uint8Array([2]))
        expect(await retentionSnapshot(fs)).toEqual([])
      } finally {
        await writer.close()
      }
    } finally {
      await rm(root, { recursive: true, force: true })
    }
  }
)

it('retains the captured inode and preserves an open-descriptor write after authorization', async () => {
  const root = await mkdtemp(join(tmpdir(), 'removal-retention-'))
  try {
    const fs = new NodeFileSystem(root),
      bytes = new Uint8Array([1])
    await fs.writeAtomic('a.md', bytes, 1)
    const expected = {
      ...(await fs.stat('a.md'))!,
      sha: await sha256(bytes),
      identity: (await fs.fileIdentity('a.md'))!,
    }
    const writer = await open(join(root, 'a.md'), 'r+')
    try {
      expect(
        await fs.conditionalFile({
          path: 'a.md',
          expected,
          effect: { kind: 'remove' },
          authorize: async () => true,
        })
      ).toBe(true)
      const [row] = await retentionSnapshot(fs)
      expect(row).toBeDefined()
      await writer.write(new Uint8Array([2]), 0, 1, 0)
      await recoverRemovals(fs, undefined, { now: () => row!.capturedAt + 8 * 86400000 })
      expect(await fs.read('a.md')).toEqual(new Uint8Array([2]))
      expect(await retentionSnapshot(fs)).toEqual([])
    } finally {
      await writer.close()
    }
  } finally {
    await rm(root, { recursive: true, force: true })
  }
})

it('hands committed retention to a local owner without permitting unknown artifacts', async () => {
  const root = await mkdtemp(join(tmpdir(), 'removal-handover-'))
  try {
    const fs = new NodeFileSystem(root)
    await fs.writeAtomic('a.md', new Uint8Array([1]), 1)
    await fs.conditionalFile({
      path: 'a.md',
      expected: { ...(await fs.stat('a.md'))!, sha: await sha256(new Uint8Array([1])) },
      effect: { kind: 'remove' },
    })
    expect(retentionHandedOver(join(root, '.abele-sync/retained-removals'))).toBe(true)
    await fs.writeAtomic('.abele-sync/retained-removals/unknown/data', new Uint8Array([9]), 1)
    expect(retentionHandedOver(join(root, '.abele-sync/retained-removals'))).toBe(false)
  } finally {
    await rm(root, { recursive: true, force: true })
  }
})

it('adopts legacy unowned retained bytes by restoring or exposing a conflict copy', async () => {
  const root = await mkdtemp(join(tmpdir(), 'removal-legacy-'))
  try {
    await mkdir(join(root, '.abele-sync/retained-removals/legacy'), { recursive: true })
    await writeFile(join(root, '.abele-sync/retained-removals/legacy/a.md'), new Uint8Array([2]))
    await writeFile(join(root, 'a.md'), new Uint8Array([1]))
    const fs = new NodeFileSystem(root)
    await fs.recoverConditionalFiles()
    expect(new Uint8Array(await readFile(join(root, 'a.md.sync-conflict-legacy')))).toEqual(
      new Uint8Array([2])
    )
    expect(await fs.read('a.md')).toEqual(new Uint8Array([1]))
    await fs.recoverConditionalFiles()
    expect(await retentionSnapshot(fs)).toEqual([])
    expect(retentionHandedOver(join(root, '.abele-sync/retained-removals'))).toBe(true)
  } finally {
    await rm(root, { recursive: true, force: true })
  }
})

/** Files replaced through the host, so their old bytes are captured and handed over. */
async function replaced(root: string, count: number) {
  const fs = new NodeFileSystem(root)
  for (let n = 0; n < count; n++) {
    const path = `Notes/${n}.md`
    await fs.writeAtomic(path, new TextEncoder().encode(`old ${n}`), 1000)
    const receipt = randomUUID()
    const applied = await fs.conditionalFile({
      path,
      expected: {
        ...(await fs.stat(path))!,
        sha: await sha256(new TextEncoder().encode(`old ${n}`)),
      },
      effect: { kind: 'write', bytes: new TextEncoder().encode(`new ${n}`), mtime: 2000, receipt },
    })
    expect(applied).toBe(true)
    await fs.discardInstallation(receipt)
  }
  return fs
}

it('hands over the old bytes of replaced files recorded beside the summary', async () => {
  const root = await mkdtemp(join(tmpdir(), 'removal-recent-'))
  try {
    const folder = join(root, '.abele-sync/retained-removals')
    const fs = await replaced(root, 4)
    expect(JSON.parse(await readFile(join(folder, 'recent.json'), 'utf8')).owners).toHaveLength(4)
    expect((await retentionSnapshot(fs)).map((row) => row.phase)).toEqual(
      new Array(4).fill('committed')
    )
    expect(retentionHandedOver(folder)).toBe(true)
    // A start adopts nothing: every capture has its owner, in one file or the other.
    await new NodeFileSystem(root).recoverConditionalFiles()
    expect((await readdir(root)).filter((name) => name.startsWith('Recovered'))).toEqual([])
    expect(await retentionSnapshot(new NodeFileSystem(root))).toHaveLength(4)
  } finally {
    await rm(root, { recursive: true, force: true })
  }
})

it('keeps the captured bytes and goes on when the recent owners cannot be read', async () => {
  const root = await mkdtemp(join(tmpdir(), 'removal-recent-torn-'))
  const warn = vi.spyOn(console, 'warn').mockImplementation(() => {})
  try {
    const folder = join(root, '.abele-sync/retained-removals')
    await replaced(root, 3)
    await writeFile(join(folder, 'recent.json'), '{"summary":')
    const fs = new NodeFileSystem(root)
    await fs.recoverConditionalFiles()
    const recovered = (await readdir(root)).filter((name) => name.startsWith('Recovered'))
    const texts = await Promise.all(recovered.map((name) => readFile(join(root, name), 'utf8')))
    expect(texts.sort()).toEqual(['old 0', 'old 1', 'old 2'])
    expect(await retentionSnapshot(fs)).toEqual([])
    expect(await readdir(folder)).not.toContain('recent.json')
    for (let n = 0; n < 3; n++)
      expect(await readFile(join(root, `Notes/${n}.md`), 'utf8')).toBe(`new ${n}`)
    await new NodeFileSystem(root).recoverConditionalFiles()
    expect(retentionHandedOver(folder)).toBe(true)
  } finally {
    warn.mockRestore()
    await rm(root, { recursive: true, force: true })
  }
})
