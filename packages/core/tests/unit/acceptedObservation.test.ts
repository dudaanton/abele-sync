import { expect, it } from 'vitest'
import { MemoryFileSystem, type FileSystem, type FileInfo } from '../../src/fs.js'
import { MemoryStateStore } from '../../src/state.js'
import { push, resumeJournal } from '../../src/pusher.js'
import { scan } from '../../src/scanner.js'
import { ExpectedWrites } from '../../src/echo.js'
import { sha256, encodeText } from '../../src/hash.js'
import type { EngineClient } from '../../src/engineClient.js'

type ProofFileSystem = FileSystem & {
  fingerprintAfterAcceptance?: (
    path: string,
    expected: { sha: string; size: number }
  ) => Promise<(FileInfo & { sha: string }) | null>
}

async function fixture(count = 1, tracked = false) {
  const fs: ProofFileSystem = new MemoryFileSystem(),
    state = new MemoryStateStore()
  Object.defineProperty(fs, 'trustedIndexIdentities', { value: true })
  const stat = fs.stat.bind(fs),
    list = fs.list.bind(fs)
  fs.stat = async (path) => {
    const info = await stat(path)
    return info && { ...info, ctime: 10 }
  }
  fs.list = async function* () {
    for await (const info of list()) yield { ...info, ctime: 10 }
  }
  for (let i = 0; i < count; i++) {
    await fs.writeAtomic(`${i}.md`, encodeText('old'), 10)
    if (tracked)
      await state.put({
        path: `${i}.md`,
        wirePath: `${i}.md`,
        fileId: `f${i}`,
        versionId: 'v0',
        sha: await sha256(encodeText('base')),
        size: 4,
        mtime: 9,
        ctime: 9,
      })
  }
  const found = await scan(fs, state, { excluded: () => false })
  let accepted = false,
    proofs = 0,
    physical = 0
  const read = fs.read.bind(fs)
  fs.read = async (path) => {
    if (accepted) physical++
    return read(path)
  }
  const client = {
    hasBlob: async () => true,
    commitRaw: async (ops: Array<{ path: string; sha: string; size: number; mtime: number }>) => {
      accepted = true
      return {
        replayed: false,
        body: {
          head_seq: ops.length,
          results: ops.map((op, i) => ({
            status: 'applied',
            file_id: `f${i}`,
            version_id: 'v1',
            path: op.path ?? `${i}.md`,
            sha: op.sha,
            size: op.size,
            mtime: op.mtime,
            seq: i + 1,
          })),
        },
      }
    },
  } as unknown as EngineClient
  const run = () => push(client, fs, state, found, { expected: new ExpectedWrites() })
  fs.fingerprintAfterAcceptance = async (path, expected) => {
    expect(accepted).toBe(true)
    proofs++
    return { ...(await fs.stat(path))!, sha: expected.sha }
  }
  return { fs, state, found, client, run, counts: () => ({ proofs, physical }), read }
}

it('proves each accepted upload once and reuses its ctime observation without content readback', async () => {
  const f = await fixture(16)
  expect((await f.run()).applied).toBe(16)
  expect(f.counts()).toEqual({ proofs: 16, physical: 0 })
  for (let i = 0; i < 16; i++) expect((await f.state.get(`${i}.md`))?.ctime).toBe(10)
})

it('does not certify a same-stat racing edit with the pre-publication ctime', async () => {
  const f = await fixture(1, true)
  const commit = f.client.commitRaw.bind(f.client)
  f.client.commitRaw = async (...args) => {
    await f.fs.writeAtomic('0.md', encodeText('new'), 10)
    return commit(...args)
  }
  f.fs.fingerprintAfterAcceptance = async (path) => ({
    ...(await f.fs.stat(path))!,
    sha: await sha256(await f.read(path)),
  })
  await f.run()
  expect((await f.state.get('0.md'))?.ctime).toBeUndefined()
  const next = await scan(f.fs, f.state, { excluded: () => false })
  expect(next.ops).toContainEqual(
    expect.objectContaining({ op: 'modify', sha: await sha256(encodeText('new')) })
  )
})

it('uses one fresh bounded proof when no post-acceptance host proof is available, ignoring cached hashes', async () => {
  const f = await fixture()
  f.fs.fingerprintAfterAcceptance = async () => null
  f.fs.fingerprint = async () => {
    throw new Error('index cache is not publication proof')
  }
  await f.run()
  expect(f.counts().physical).toBe(1)
  expect((await f.state.get('0.md'))?.ctime).toBe(10)
})

it('records the verified post-acceptance metadata rather than the old scan metadata', async () => {
  const f = await fixture(),
    commit = f.client.commitRaw.bind(f.client),
    stat = f.fs.stat.bind(f.fs)
  f.client.commitRaw = async (...args) => {
    await f.fs.writeAtomic('0.md', encodeText('old'), 20)
    f.fs.stat = async (path) => {
      const info = await stat(path)
      return info && { ...info, ctime: 21 }
    }
    return commit(...args)
  }
  await f.run()
  expect(await f.state.get('0.md')).toMatchObject({ mtime: 20, ctime: 21 })
  expect(f.counts()).toEqual({ proofs: 1, physical: 0 })
})

it('accepts a still-bound installation proof after acceptance without content IO', async () => {
  const f = await fixture()
  f.fs.fingerprintAfterAcceptance = undefined
  let attestations = 0
  f.fs.verifiedInstallation = async () => {
    attestations++
    return true
  }
  await f.run()
  expect(attestations).toBe(1)
  expect(f.counts().physical).toBe(0)
  expect((await f.state.get('0.md'))?.ctime).toBe(10)
})

it('commits settled receipts when cancellation interrupts the next post-acceptance proof', async () => {
  const f = await fixture(2),
    controller = new AbortController()
  f.fs.fingerprintAfterAcceptance = undefined
  f.fs.read = async (path) => {
    const bytes = await f.read(path)
    if (path === '1.md') controller.abort()
    return bytes
  }
  await expect(
    push(f.client, f.fs, f.state, f.found, {
      expected: new ExpectedWrites(),
      signal: controller.signal,
    })
  ).rejects.toThrow('sync stopped')
  const settled = await f.state.get('0.md')
  expect(settled).toMatchObject({ fileId: 'f0', versionId: 'v1', ctime: 10 })
  expect(await f.state.get('1.md')).toBeNull()
  expect(await f.state.getJournal()).not.toBeNull()
  for (const path of ['0.md', '1.md']) expect(await f.read(path)).toEqual(encodeText('old'))

  f.fs.read = f.read
  f.client.versions = async () => []
  await resumeJournal(f.client, f.fs, f.state, { expected: new ExpectedWrites() })
  expect(await f.state.get('0.md')).toEqual(settled)
  expect(await f.state.get('1.md')).toMatchObject({ fileId: 'f1', versionId: 'v1' })
  expect(await f.state.getJournal()).toBeNull()
})
