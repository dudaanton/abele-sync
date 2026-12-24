import { afterEach, expect, it, vi } from 'vitest'
import { V2SyncClient } from '@abele/sync-server/tests/helpers/v2SyncClient.js'
import { AccessClient, V2EngineClient, type EngineOptions } from '../../src/index.js'
import { acceptanceFixture, type AcceptanceDevice, type AcceptanceFixture } from './fixture.js'

/**
 * An edit the server kept as a conflict copy, whose answer was lost and whose copy changed
 * before the edit was sent again: the server has nothing left to answer with, and says so.
 */

const S = 'server-1'
let f: AcceptanceFixture
let a: AcceptanceDevice
let b: AcceptanceDevice

// Real servers and disks: a loaded machine takes longer than a unit test may.
vi.setConfig({ testTimeout: 90_000 })
afterEach(async () => {
  vi.useRealTimers()
  await f.close()
}, 90_000)

/** What a server that knows the code says to a client that announces it. */
const naming =
  (transport: typeof fetch): typeof fetch =>
  async (input, init) => {
    const response = await transport(input, init)
    const known = new Headers(init?.headers).get('abele-client-capabilities') ?? ''
    if (!known.split(',').some((name) => name.trim() === 'conflict-outcome')) return response
    const text = await response.text()
    const named = text.replace(
      /"code":"not_found",("message":"(?:existing|recorded) conflict outcome unavailable")/g,
      '"code":"conflict_outcome_unavailable",$1'
    )
    return new Response(named, { status: response.status, headers: response.headers })
  }

async function start(named = false): Promise<void> {
  f = await acceptanceFixture(
    undefined,
    (token, _connection, transport) =>
      new V2EngineClient(token, { fetch: named ? naming(transport) : transport }),
    undefined,
    { connectRoots: false }
  )
  ;[a, b] = f.devices as [AcceptanceDevice, AcceptanceDevice]
  const root = f.roots[0]!
  const owner = AccessClient.fromToken(root.token, { fetch })
  for (const one of [a, b]) {
    const scope = { kind: root.info.scope.kind, id: root.info.scope.id }
    await one.paste((await owner.issue({ scope, label: one.name })).token, S)
  }
}

const isCommit = (url: string, method: string) => method === 'POST' && url.endsWith('/v2/commit')
const commits = () => a.network.requests.filter((one) => isCommit(one.url, one.method)).length
const files = async (d: AcceptanceDevice) => {
  const all: Record<string, string> = {}
  for await (const file of d.fs.list())
    if (!file.path.startsWith('.abele-sync')) all[file.path] = await d.text(file.path)
  return all
}
const onServer = async () => {
  const { items } = await new V2SyncClient(f.roots[0]!.token).manifest()
  return items.map((item) => item.path).filter((path) => path.endsWith('.md'))
}

/** A's edit became a copy, A never heard, and B has changed that copy since. */
async function lose(path: string, how: 'edited' | 'deleted', setUp: () => Promise<void>) {
  await setUp()
  a.network.dropNextResponse(isCommit)
  await expect(a.sync(S)).rejects.toThrow()
  await b.sync(S)
  const copy = Object.keys(await files(b)).find((name) => name !== path)!
  expect(await b.text(copy)).toBe('mine\n')
  if (how === 'edited') await b.write(copy, 'mine, edited by B\n')
  else await b.delete(copy)
  await b.sync(S)
}

/** The first refusal is reported and changes nothing; the wait before the next one passes. */
async function refusedOnce(path: string): Promise<void> {
  expect((await a.sync(S)).push.rejected.length).toBeGreaterThan(0)
  expect(await a.text(path)).toBe('mine\n')
  vi.useFakeTimers({ toFake: ['Date'], now: Date.now() + 10_000 })
}

async function settled(path: string, head: string, copyEdited: boolean): Promise<void> {
  await refusedOnce(path)
  for (const d of [a, b, a, b]) await d.sync(S)
  const mine = await files(a)
  expect(mine).toEqual(await files(b))
  expect(mine[path]).toBe(head)
  expect(Object.values(mine).sort()).toEqual(
    [head, 'mine\n', ...(copyEdited ? ['mine, edited by B\n'] : [])].sort()
  )
  expect((await onServer()).sort()).toEqual(Object.keys(mine).sort())
  await quiet()
}

/** Nothing is left to say, now or later. */
async function quiet(): Promise<void> {
  const before = commits()
  const last = await a.sync(S)
  expect(last.push.rejected).toEqual([])
  expect(commits()).toBe(before)
  expect(a.connection(S).binding.engine.status.pending).toBe(0)
  expect(await a.connection(S).binding.engine.waitingFiles()).toEqual([])
}

it.each([
  ['a note', 'N.md', 'edited', false],
  ['a note', 'N.md', 'deleted', true],
  ['a note in a folder', 'F/N.md', 'edited', true],
  ['a note in a folder', 'F/N.md', 'deleted', false],
] as const)(
  'takes the head and keeps its own text for %s (%s) whose copy was %s, code named: %s',
  async (_what, path, how, named) => {
    await start(named)
    await lose(path, how, async () => {
      await a.write(path, 'base\n')
      await a.sync(S)
      await b.sync(S)
      await b.write(path, 'theirs\n')
      await b.sync(S)
      await a.write(path, 'mine\n')
    })
    await settled(path, 'theirs\n', how === 'edited')
  }
)

it.each(['edited', 'deleted'] as const)(
  'takes the head for a new file whose copy was %s, after a restart',
  async (how) => {
    await start(true)
    await lose('N.md', how, async () => {
      await b.write('N.md', 'theirs\n')
      await b.sync(S)
      await a.write('N.md', 'mine\n')
    })
    await a.restart()
    await settled('N.md', 'theirs\n', how === 'edited')
  }
)

it('leaves text typed since alone, and sends it', async () => {
  await start()
  await lose('N.md', 'edited', async () => {
    await a.write('N.md', 'base\n')
    await a.sync(S)
    await b.sync(S)
    await b.write('N.md', 'theirs\n')
    await b.sync(S)
    await a.write('N.md', 'mine\n')
  })
  await a.write('N.md', 'typed since\n')
  for (const d of [a, b, a, b]) await d.sync(S)
  const mine = await files(a)
  expect(mine).toEqual(await files(b))
  expect(Object.values(mine).sort()).toEqual(['mine, edited by B\n', 'theirs\n', 'typed since\n'])
})

it('keeps its own text as a copy when the head is more than this device syncs', async () => {
  await start(true)
  const { engine } = a.connection(S).binding
  const { selective } = (engine as unknown as { opts: EngineOptions }).opts
  selective.maxFileBytes = 20
  const long = 'theirs, and a good deal longer\n'
  await lose('N.md', 'deleted', async () => {
    await a.write('N.md', 'base\n')
    await a.sync(S)
    await b.sync(S)
    await b.write('N.md', long)
    await b.sync(S)
    await a.write('N.md', 'mine\n')
  })
  await refusedOnce('N.md')
  for (const d of [a, b, a, b]) await d.sync(S)
  expect(Object.values(await files(a))).toEqual(['mine\n'])
  expect(Object.values(await files(b)).sort()).toEqual(['mine\n', long])
  expect(await b.text('N.md')).toBe(long)
  await quiet()
})

const LONG = 'theirs, and a good deal longer\n'
/** The same, up to the moment the text here is about to become the copy. */
async function beforeTheCopy(): Promise<string> {
  await start(true)
  const { engine, state } = a.connection(S).binding
  ;(engine as unknown as { opts: EngineOptions }).opts.selective.maxFileBytes = 20
  await lose('N.md', 'deleted', async () => {
    await a.write('N.md', 'base\n')
    await a.sync(S)
    await b.sync(S)
    await b.write('N.md', LONG)
    await b.sync(S)
    await a.write('N.md', 'mine\n')
  })
  await refusedOnce('N.md')
  return (await state.get('N.md'))!.fileId
}

it('keeps the history of a file whose move to its copy is turned down', async () => {
  const fileId = await beforeTheCopy()
  const { fs } = a
  const { state } = a.connection(S).binding
  const conditional = fs.conditionalFile.bind(fs)
  let refused = 0
  fs.conditionalFile = async (op) => {
    if (op.path !== 'N.md' || op.effect.kind !== 'move') return conditional(op)
    refused++
    return false
  }
  const report = await a.sync(S)
  expect(refused).toBe(1)
  expect(report.push.rejected.length).toBeGreaterThan(0)
  expect(await a.text('N.md')).toBe('mine\n')
  expect((await state.get('N.md'))?.fileId).toBe(fileId)

  fs.conditionalFile = conditional
  vi.setSystemTime(Date.now() + 60_000)
  for (const d of [a, b, a, b]) await d.sync(S)
  expect(Object.values(await files(a))).toEqual(['mine\n'])
  expect(await b.text('N.md')).toBe(LONG)
  await quiet()
})

it.each(['before', 'after'] as const)(
  'finishes the copy after a stop just %s the file is moved',
  async (when) => {
    await beforeTheCopy()
    const { fs } = a
    const conditional = fs.conditionalFile.bind(fs)
    fs.conditionalFile = async (op) => {
      if (op.path !== 'N.md' || op.effect.kind !== 'move') return conditional(op)
      if (when === 'after') expect(await conditional(op)).toBe(true)
      throw new Error('the app closed')
    }
    await expect(a.sync(S)).rejects.toThrow('the app closed')
    fs.conditionalFile = conditional
    await a.restart()
    const { engine } = a.connection(S).binding
    ;(engine as unknown as { opts: EngineOptions }).opts.selective.maxFileBytes = 20
    vi.setSystemTime(Date.now() + 60_000)
    for (const d of [a, b, a, b]) await d.sync(S)
    expect(Object.values(await files(a))).toEqual(['mine\n'])
    expect(Object.values(await files(b)).sort()).toEqual(['mine\n', LONG])
    expect(await b.text('N.md')).toBe(LONG)
    await quiet()
  }
)
