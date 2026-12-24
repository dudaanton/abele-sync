import { expect, it } from 'vitest'
import { MemoryFileSystem, type FileSystem, type FileInfo } from '../../src/fs.js'
import { MemoryStateStore } from '../../src/state.js'
import { push, resumeJournal } from '../../src/pusher.js'
import { scan } from '../../src/scanner.js'
import { ExpectedWrites } from '../../src/echo.js'
import { sha256, encodeText } from '../../src/hash.js'
import { EngineError } from '../../src/errors.js'
import type { EngineClient } from '../../src/engineClient.js'

type ProofFileSystem = FileSystem & {
  fingerprintAfterAcceptance?: (
    path: string,
    expected: { sha: string; size: number },
    signal?: AbortSignal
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

/** A push of `count` new files that a stop meets at the point named, over a disk whose reads
 * end only when they are told to. */
async function stoppedPush(count: number, when: 'answer' | 'proof', changed = false) {
  const f = await fixture(count),
    controller = new AbortController()
  let reads = 0
  f.fs.fingerprintAfterAcceptance = (_path, _expected, signal?: AbortSignal) => {
    reads++
    return new Promise((_resolve, reject) => {
      const end = () => reject(signal!.reason as Error)
      if (signal?.aborted) end()
      signal?.addEventListener('abort', end, { once: true })
      if (when === 'proof') controller.abort()
    })
  }
  const commit = f.client.commitRaw.bind(f.client)
  f.client.commitRaw = async (...args) => {
    const answer = await commit(...args)
    if (changed) await f.fs.writeAtomic('0.md', encodeText('new'), 10)
    if (when === 'answer') controller.abort()
    return answer
  }
  const running = push(f.client, f.fs, f.state, f.found, {
    expected: new ExpectedWrites(),
    signal: controller.signal,
  }).then(
    () => 'settled',
    (error: Error) => error.message
  )
  const ended = await Promise.race([
    running,
    new Promise<string>((resolve) => setTimeout(resolve, 2000, 'still reading')),
  ])
  return { ...f, ended, reads: () => reads }
}

it.each([
  [1, 'answer'],
  [1, 'proof'],
  [3, 'answer'],
  [3, 'proof'],
] as const)(
  'a stop records the first of %i accepted files without waiting for its reading (at the %s)',
  async (count, when) => {
    const f = await stoppedPush(count, when)
    expect(f.ended).toBe(count === 1 ? 'settled' : 'sync stopped')
    expect(f.reads()).toBeLessThanOrEqual(1)
    const sha = await sha256(encodeText('old'))
    expect(await f.state.get('0.md')).toMatchObject({ fileId: 'f0', versionId: 'v1', sha })
    for (let n = 1; n < count; n++) expect(await f.state.get(`${n}.md`)).toBeNull()
    expect((await f.state.getJournal()) === null).toBe(count === 1)

    f.fs.fingerprintAfterAcceptance = undefined
    f.client.versions = async () => []
    if (count > 1) await resumeJournal(f.client, f.fs, f.state, { expected: new ExpectedWrites() })
    expect(await f.state.getJournal()).toBeNull()
    for (let n = 0; n < count; n++)
      expect(await f.state.get(`${n}.md`)).toMatchObject({ fileId: `f${n}`, versionId: 'v1', sha })
    expect((await scan(f.fs, f.state, { excluded: () => false })).ops).toEqual([])
  }
)

it('a stop does not take the first accepted file for proved: an edit under it is still sent', async () => {
  const f = await stoppedPush(1, 'answer', true)
  expect(f.ended).toBe('settled')
  expect(await f.state.get('0.md')).toMatchObject({
    versionId: 'v1',
    sha: await sha256(encodeText('old')),
  })
  // The edit has the size and the times of the file that was sent.
  expect((await scan(f.fs, f.state, { excluded: () => false })).ops).toEqual([
    expect.objectContaining({
      op: 'modify',
      base_version_id: 'v1',
      sha: await sha256(encodeText('new')),
    }),
  ])
})

it('a claim lost with the stop still ends the run without a record', async () => {
  const f = await fixture(),
    controller = new AbortController()
  f.fs.fingerprintAfterAcceptance = async () => {
    controller.abort()
    throw new EngineError('lost', 'claim revoked')
  }
  await expect(
    push(f.client, f.fs, f.state, f.found, {
      expected: new ExpectedWrites(),
      signal: controller.signal,
    })
  ).rejects.toThrow()
  expect(await f.state.get('0.md')).toBeNull()
  expect(await f.state.getJournal()).not.toBeNull()
})

it('a stop leaves an answer it did not plan to the replay, whatever that answer calls for', async () => {
  const f = await fixture(3),
    controller = new AbortController(),
    merged = encodeText('merged'),
    commit = f.client.commitRaw.bind(f.client)
  f.client.commitRaw = async (...args) => {
    const answer = await commit(...args),
      second = answer.body.results[1]!
    // The server merged the second file: its own bytes have to come down.
    Object.assign(second, { status: 'merged', sha: await sha256(merged), size: merged.length })
    controller.abort()
    return answer
  }
  f.client.versions = async () => []
  f.client.getBlob = async () => merged
  await expect(
    push(f.client, f.fs, f.state, f.found, {
      expected: new ExpectedWrites(),
      signal: controller.signal,
    })
  ).rejects.toThrow('sync stopped')
  expect(await f.state.get('0.md')).toMatchObject({ versionId: 'v1' })
  expect(await f.state.get('1.md')).toBeNull()
  expect(await f.read('1.md')).toEqual(encodeText('old'))
  expect(await f.state.getJournal()).not.toBeNull()

  const again = new AbortController()
  f.client.commitRaw = async (...args) => {
    const answer = await commit(...args)
    Object.assign(answer.body.results[1]!, {
      status: 'merged',
      sha: await sha256(merged),
      size: merged.length,
    })
    return { ...answer, replayed: true }
  }
  await resumeJournal(f.client, f.fs, f.state, {
    expected: new ExpectedWrites(),
    signal: again.signal,
  })
  expect(await f.state.getJournal()).toBeNull()
  expect(await f.read('1.md')).toEqual(merged)
  expect(await f.state.get('1.md')).toMatchObject({ versionId: 'v1', sha: await sha256(merged) })
  expect(await f.state.get('2.md')).toMatchObject({ versionId: 'v1' })
})
