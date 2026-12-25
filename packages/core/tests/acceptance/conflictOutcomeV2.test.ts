import { rm } from 'node:fs/promises'
import { join } from 'node:path'
import { afterEach, expect, it, vi } from 'vitest'
import { V2SyncClient } from '@abele/sync-server/tests/helpers/v2SyncClient.js'
import { AccessClient, V2EngineClient, type EngineOptions } from '../../src/index.js'
import { requestReconciliation } from '../../src/reconciliation.js'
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
  const copy = Object.keys(await files(b)).find((name) => name.includes('(Conflicted copy'))!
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
async function beforeTheCopy(path = 'N.md', rest?: () => Promise<void>): Promise<string> {
  await start(true)
  const { engine, state } = a.connection(S).binding
  ;(engine as unknown as { opts: EngineOptions }).opts.selective.maxFileBytes = 20
  await lose(path, 'deleted', async () => {
    await rest?.()
    await a.write(path, 'base\n')
    await a.sync(S)
    await b.sync(S)
    await b.write(path, LONG)
    await b.sync(S)
    await a.write(path, 'mine\n')
  })
  await refusedOnce(path)
  return (await state.get(path))!.fileId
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

/** The app closes just after the file has moved to its copy, before the entry is let go. */
async function stoppedAfterTheMove(path: string): Promise<void> {
  const { fs } = a
  const conditional = fs.conditionalFile.bind(fs)
  fs.conditionalFile = async (op) => {
    if (op.path !== path || op.effect.kind !== 'move') return conditional(op)
    expect(await conditional(op)).toBe(true)
    throw new Error('the app closed')
  }
  await expect(a.sync(S)).rejects.toThrow('the app closed')
  fs.conditionalFile = conditional
  await reopened()
}

async function reopened(): Promise<void> {
  await a.restart()
  const { engine } = a.connection(S).binding
  ;(engine as unknown as { opts: EngineOptions }).opts.selective.maxFileBytes = 20
  vi.setSystemTime(Date.now() + 60_000)
}

type Trouble = 'no answer' | 'neither name'
/**
 * The disk will not say whether a file became its copy, though the other files are fine: it does
 * not answer for the file, or shows it at neither name. Ends when called.
 */
function unanswered(path: string, how: Trouble): () => void {
  const { fs } = a
  const { stat, list } = fs
  const folder = path.slice(0, path.lastIndexOf('/') + 1)
  const copy = (name: string) => name.startsWith(`${folder}N (Conflicted copy`)
  fs.stat = async (name) => {
    if (how === 'neither name' && (name === path || copy(name))) return null
    if (how === 'no answer' && name === path)
      throw Object.assign(new Error(`cannot stat ${name}`), { code: 'EACCES' })
    return stat.call(fs, name)
  }
  fs.list = async function* () {
    for await (const file of list.call(fs))
      if (how === 'no answer' || !(file.path === path || copy(file.path))) yield file
  }
  return () => {
    fs.stat = stat
    fs.list = list
  }
}

/** The same trouble, from the moment the file has moved to its copy; the sync itself goes on. */
async function unansweredByTheMove(path: string, how: Trouble): Promise<() => void> {
  const { fs } = a
  const conditional = fs.conditionalFile.bind(fs)
  let end: (() => void) | undefined
  fs.conditionalFile = async (op) => {
    if (op.path !== path || op.effect.kind !== 'move') return conditional(op)
    expect(await conditional(op)).toBe(true)
    end = unanswered(path, how)
    return true
  }
  await a.sync(S)
  fs.conditionalFile = conditional
  return end!
}

/** The app closes before it hears the second refusal, which leaves its edit in the journal. */
async function stoppedBeforeTheAnswer(): Promise<void> {
  a.network.dropNextResponse(isCommit)
  await expect(a.sync(S)).rejects.toThrow()
  expect(await a.connection(S).binding.state.getJournal()).not.toBeNull()
  await reopened()
}

it.each([
  ['no answer', 'after a stop'],
  ['no answer', 'in the same sync'],
  ['no answer', 'while the journal is replayed'],
  ['neither name', 'after a stop'],
  ['neither name', 'in the same sync'],
  ['neither name', 'while the journal is replayed'],
  ['no answer, then neither name', 'after a stop'],
] as const)(
  'goes on syncing the rest while the disk cannot say whether a copy was made (%s, %s)',
  async (trouble, when) => {
    const path = 'F/N.md'
    const fileId = await beforeTheCopy(path, async () => {
      for (let n = 0; n < 5; n++) await a.write(`gone ${n}.md`, `gone ${n}\n`)
      await a.write('edited.md', 'edited\n')
      await a.write('renamed 0.md', 'renamed\n')
    })
    const first = trouble === 'neither name' ? trouble : 'no answer'
    let answer: () => void
    if (when === 'after a stop') {
      await stoppedAfterTheMove(path)
      answer = unanswered(path, first)
    } else {
      if (when === 'while the journal is replayed') await stoppedBeforeTheAnswer()
      answer = await unansweredByTheMove(path, first)
    }
    const ends = [answer]
    // More rounds than a recovery has attempts, with the app opened again between them.
    for (let round = 0; round < 5; round++) {
      if (round === 2 && trouble === 'no answer, then neither name') {
        ends.pop()!()
        ends.push(unanswered(path, 'neither name'))
      }
      await a.write(`other ${round}.md`, `other ${round}\n`)
      await a.write('edited.md', `edited ${round}\n`)
      await a.move(`renamed ${round}.md`, `renamed ${round + 1}.md`)
      await a.delete(`gone ${round}.md`)
      const report = await a.sync(S)
      expect(report.push.rejected.filter((one) => one.path !== path)).toEqual([])
      // The file is not deleted there, and its copy is not sent as a new one yet.
      const rest = [
        'edited.md',
        `renamed ${round + 1}.md`,
        ...Array.from({ length: round + 1 }, (_, n) => `other ${n}.md`),
        ...[0, 1, 2, 3, 4].filter((n) => n > round).map((n) => `gone ${n}.md`),
      ]
      expect((await onServer()).sort()).toEqual([path, ...rest].sort())
      if (round === 4) {
        await b.sync(S)
        expect(await b.text('edited.md')).toBe('edited 4\n')
      }
      expect((await a.connection(S).binding.state.get(path))?.fileId).toBe(fileId)
      const waiting = await a.connection(S).binding.engine.waitingFiles()
      expect(waiting.map((one) => one.path)).toContain(path)
      if (round % 2 === 1) await reopened()
      else vi.setSystemTime(Date.now() + 600_000)
    }

    ends.pop()!()
    for (const d of [a, b, a, b]) await d.sync(S)
    const others = [...[0, 1, 2, 3, 4].map((n) => `other ${n}\n`), 'edited 4\n', 'renamed\n']
    expect(Object.values(await files(a)).sort()).toEqual(['mine\n', ...others].sort())
    expect(Object.values(await files(b)).sort()).toEqual(['mine\n', LONG, ...others].sort())
    expect(await b.text(path)).toBe(LONG)
    await quiet()
  }
)

it('leaves a copy that waits alone, whatever else is asked for meanwhile', async () => {
  const path = 'F/N.md'
  const fileId = await beforeTheCopy(path, async () => {
    for (const name of ['D/1.md', 'D/2.md']) await a.write(name, `${name}\n`)
  })
  await stoppedAfterTheMove(path)
  const answer = unanswered(path, 'no answer')
  await a.sync(S)
  const { engine, state } = a.connection(S).binding
  const waits = async (there = path) => {
    expect((await state.get(path))?.fileId).toBe(fileId)
    expect((await onServer()).filter((name) => name.startsWith('F/'))).toEqual([there])
  }
  // The person asks for it at once.
  await engine.retryNow()
  await waits()
  // Another folder is deleted here.
  await rm(join(a.root, 'D'), { recursive: true })
  await a.sync(S)
  expect((await onServer()).filter((name) => name.startsWith('D/'))).toEqual([])
  await waits()
  // The file is renamed elsewhere.
  await b.sync(S)
  await b.move(path, 'F/M.md')
  await b.sync(S)
  await a.sync(S)
  await waits('F/M.md')
  // The whole content is gone over, which no longer waits for these two names.
  await requestReconciliation(state)
  await a.write('new.md', 'new\n')
  await a.sync(S)
  expect(await onServer()).toContain('new.md')
  await waits('F/M.md')

  answer()
  for (const d of [a, b, a, b]) await d.sync(S)
  expect(Object.values(await files(a)).sort()).toEqual(['mine\n', 'new\n'])
  expect(Object.values(await files(b)).sort()).toEqual(['mine\n', 'new\n', LONG])
  expect(await b.text('F/M.md')).toBe(LONG)
  await quiet()
})

it.each([
  ['removed', 'after a stop'],
  ['removed with its folder', 'after a stop'],
  ['renamed', 'after a stop'],
  ['renamed', 'in one run'],
] as const)(
  'gives up a copy somebody %s before its move was settled, and takes the version of the vault, %s',
  async (how, when) => {
    const path = 'F/N.md'
    await beforeTheCopy(path, () => a.write('other.md', 'other\n'))
    if (when === 'after a stop') await stoppedAfterTheMove(path)
    else (await unansweredByTheMove(path, 'no answer'))()
    const copy = Object.keys(await files(a)).find((name) => name.includes('(Conflicted copy'))!
    if (how === 'removed') await a.delete(copy)
    else if (how === 'renamed') await a.move(copy, 'F/Mine.md')
    else await rm(join(a.root, 'F'), { recursive: true })
    const own = how === 'renamed' ? { 'F/Mine.md': 'mine\n' } : {}

    await a.sync(S)
    // Changed elsewhere meanwhile, to something this device syncs.
    await b.write(path, 'theirs\n')
    await b.sync(S)
    expect(await onServer()).toContain(path)
    if (when === 'in one run') {
      await a.sync(S)
      expect((await files(a))[path]).toBeUndefined()
      expect((await a.connection(S).binding.engine.waitingFiles()).length).toBeGreaterThan(0)
      vi.setSystemTime(Date.now() + 600_000)
    }
    await a.sync(S)
    expect(await a.connection(S).binding.engine.waitingFiles()).toEqual([])
    for (const d of [a, b, a, b]) await d.sync(S)
    const all = { 'other.md': 'other\n', [path]: 'theirs\n', ...own }
    expect(await files(a)).toEqual(all)
    expect(await files(b)).toEqual(all)
    expect((await onServer()).sort()).toEqual(Object.keys(all).sort())
    await quiet()
  }
)

it('finishes going over the whole content while a copy waits', async () => {
  const path = 'F/N.md'
  const fileId = await beforeTheCopy(path, async () => {
    for (const name of ['gone.md', 'old.md', 'D/1.md']) await a.write(name, `${name}\n`)
  })
  await stoppedAfterTheMove(path)
  const answer = unanswered(path, 'no answer')
  const { engine, state } = a.connection(S).binding
  // What the file waits for elsewhere is held here too, under a name of its own.
  await b.sync(S)
  await b.move(path, 'F/M.md')
  await b.sync(S)
  await requestReconciliation(state)
  await a.sync(S)
  await a.sync(S)
  expect(engine.status.reconciliation?.phase).toBe('complete')
  expect((await state.get(path))?.fileId).toBe(fileId)

  const history = async (name: string) => {
    const { items } = await new V2SyncClient(f.roots[0]!.token).manifest()
    return items.find((item) => item.path === name)?.file_id
  }
  const renamed = await history('old.md')
  await a.move('old.md', 'new.md')
  await a.fs.moveDirectory('D', 'E')
  await a.delete('gone.md')
  await a.sync(S)
  expect((await onServer()).sort()).toEqual(['E/1.md', 'F/M.md', 'new.md'])
  expect(await history('new.md')).toBe(renamed)
  expect((await state.get(path))?.fileId).toBe(fileId)

  // Reusing the old path creates a different file that must keep reconciliation open.
  await b.sync(S)
  await b.write(path, 'another\n')
  await b.sync(S)
  const replacement = await history(path)
  expect(replacement).toBeDefined()
  expect(replacement).not.toBe(fileId)
  await requestReconciliation(state)
  for (let n = 0; n < 2; n++) {
    await a.sync(S)
    expect(engine.status.reconciliation?.phase).toBe('review')
    expect(Object.values(await files(a))).not.toContain('another\n')
    expect((await state.get(path))?.fileId).toBe(fileId)
  }

  answer()
  for (const d of [a, b, a, b]) await d.sync(S)
  expect(engine.status.reconciliation?.phase).toBe('complete')
  expect(await a.text(path)).toBe('another\n')
  expect((await state.get(path))?.fileId).toBe(replacement)
  expect(Object.values(await files(a)).sort()).toEqual([
    'D/1.md\n',
    'another\n',
    'mine\n',
    'old.md\n',
  ])
  expect(await b.text('F/M.md')).toBe(LONG)
  await quiet()
})

it('keeps a content check open for anything but the copy that waits', async () => {
  const path = 'F/N.md'
  await beforeTheCopy(path, () => a.write('other.md', 'other\n'))
  await stoppedAfterTheMove(path)
  const answer = unanswered(path, 'no answer')
  const { engine, state } = a.connection(S).binding
  await engine.sync()
  await engine['cycle'].retries.failed('other.md', 'scan', new Error('unreadable'), true)
  await requestReconciliation(state)
  await a.sync(S).catch(() => undefined)
  expect(engine.status.reconciliation?.phase).not.toBe('complete')
  answer()
})

it('goes on syncing the rest when the folder of a copy that waits comes back into scope', async () => {
  const path = 'F/N.md'
  const fileId = await beforeTheCopy(path)
  await stoppedAfterTheMove(path)
  const answer = unanswered(path, 'no answer')
  const { engine, state } = a.connection(S).binding
  const { selective } = (engine as unknown as { opts: EngineOptions }).opts
  selective.excludedFolders = ['F']
  await a.sync(S)
  selective.excludedFolders = []
  for (let n = 0; n < 2; n++) {
    await a.write(`other ${n}.md`, `other ${n}\n`)
    await a.sync(S)
    expect((await onServer()).sort()).toEqual(
      [path, ...Array.from({ length: n + 1 }, (_, m) => `other ${m}.md`)].sort()
    )
    expect((await state.get(path))?.fileId).toBe(fileId)
  }

  answer()
  for (const d of [a, b, a, b]) await d.sync(S)
  expect(Object.values(await files(a)).sort()).toEqual(['mine\n', 'other 0\n', 'other 1\n'])
  expect(await b.text(path)).toBe(LONG)
  await quiet()
})

/** A small seeded generator: the same seed makes the same run. */
function random(seed: number): (below: number) => number {
  return (below) => {
    seed = (seed + 0x6d2b79f5) | 0
    let t = Math.imul(seed ^ (seed >>> 15), 1 | seed)
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t
    return ((t ^ (t >>> 14)) >>> 0) % below
  }
}

it.each([1, 2, 3, 4])(
  'loses and sends nothing twice wherever the making of the copies is stopped, seed %i',
  async (seed) => {
    const pick = random(seed)
    const names = ['F0/N.md', 'F1/N.md', 'F2/N.md']
    const mine = (n: number) => `mine ${n}\n`
    await start(true)
    const { fs } = a
    const real = { stat: fs.stat, list: fs.list, conditionalFile: fs.conditionalFile }
    const { engine } = a.connection(S).binding
    ;(engine as unknown as { opts: EngineOptions }).opts.selective.maxFileBytes = 20
    for (const path of [...names, 'edited.md']) await a.write(path, 'base\n')
    for (let n = 0; n < 3; n++) await a.write(`gone ${n}.md`, `gone ${n}\n`)
    for (const d of [a, b]) await d.sync(S)
    for (const path of names) await b.write(path, LONG)
    await b.sync(S)
    for (const [n, path] of names.entries()) await a.write(path, mine(n))
    a.network.dropNextResponse(isCommit)
    await expect(a.sync(S)).rejects.toThrow()
    await b.sync(S)
    const copies = Object.keys(await files(b)).filter((name) => name.includes('(Conflicted copy'))
    expect(copies).toHaveLength(names.length)
    for (const copy of copies) await b.delete(copy)
    await b.sync(S)
    expect((await a.sync(S)).push.rejected.length).toBeGreaterThan(0)
    vi.useFakeTimers({ toFake: ['Date'], now: Date.now() + 10_000 })
    const ids = new Map<string, string>()
    for (const path of names) ids.set(path, (await a.connection(S).binding.state.get(path))!.fileId)

    // Each round stops one sync or none, and changes the other files once the app is open again:
    // a stop on top of their own commit is not what this is about.
    const rounds = 3
    for (let turn = 0; turn < rounds * 3; turn++) {
      const round = Math.floor(turn / 3)
      const stops = turn % 3 === 0
      const { state } = a.connection(S).binding
      const record = state.getMeta.bind(state)
      const waits = (path: string) => record(`conflict-copy-move:${ids.get(path)}`) !== null
      // The app closes just before or just after one of the steps from the first copy on.
      let steps = stops && pick(4) > 0 ? pick(50) : Infinity
      let begun = turn > 0
      let closed = false
      const step = <A extends unknown[], R>(work: (...args: A) => R) => {
        return async (...args: A): Promise<Awaited<R>> => {
          if (closed) throw new Error('the app closed')
          if (!begun || steps-- > 0) return await work(...args)
          closed = true
          if (pick(2)) await work(...args)
          throw new Error('the app closed')
        }
      }
      // What is on record as under way is what the disk may be unable to tell about.
      const trouble = new Map(names.map((path) => [path, pick(4)]))
      const about = (path: string) => names.find((name) => path.startsWith(name.slice(0, 3)))
      const hidden = (path: string) => {
        const name = about(path)
        return name !== undefined && trouble.get(name) === 1 && waits(name)
      }
      const stat = step(real.stat.bind(fs))
      fs.stat = async (path) => {
        const name = about(path)
        const kind = name === undefined || closed || !waits(name) ? 0 : trouble.get(name)
        if (kind === 1) return null
        if (kind === (path === name ? 2 : 3))
          throw Object.assign(new Error(`cannot stat ${path}`), { code: 'EACCES' })
        return stat(path)
      }
      fs.list = async function* () {
        for await (const file of real.list.call(fs)) if (!hidden(file.path)) yield file
      }
      fs.conditionalFile = step(real.conditionalFile.bind(fs))
      const { setMeta, setJournal, transaction } = state
      const patched = state as unknown as Record<string, unknown>
      const filing = step(setMeta.bind(state))
      patched.setMeta = (key: string, value: string | null) => {
        begun ||= key.startsWith('conflict-copy-move:')
        return filing(key, value)
      }
      patched.setJournal = step(setJournal.bind(state))
      patched.transaction = step(transaction.bind(state) as typeof state.transaction)

      if (turn % 3 === 2) {
        await a.write(`other ${round}.md`, `other ${round}\n`)
        await a.write('edited.md', `edited ${round}\n`)
        await a.delete(`gone ${round}.md`)
      }
      const report = await a.sync(S).catch((error: unknown) => {
        if (!closed) throw error
        return null
      })
      Object.assign(fs, real)
      for (const name of ['setMeta', 'setJournal', 'transaction']) delete patched[name]

      const there = await onServer()
      for (const path of names) {
        expect(there).toContain(path)
        if (!waits(path)) continue
        expect((await state.get(path))?.fileId).toBe(ids.get(path))
        expect(there.filter((name) => about(name) === path)).toEqual([path])
      }
      expect(report === null).toBe(closed)
      if (turn % 3 === 2) {
        expect(there).toContain(`other ${round}.md`)
        for (let n = 0; n <= round; n++) expect(there).not.toContain(`gone ${n}.md`)
        await b.sync(S)
        expect(await b.text('edited.md')).toBe(`edited ${round}\n`)
      }
      if (closed || (turn % 3 === 2 && pick(2))) await reopened()
      else vi.setSystemTime(Date.now() + 600_000)
    }

    for (const d of [a, b, a, b]) await d.sync(S)
    const rest = [0, 1, 2].map((n) => `other ${n}\n`).concat('edited 2\n')
    const own = names.map((_, n) => mine(n))
    expect(Object.values(await files(a)).sort()).toEqual([...own, ...rest].sort())
    expect(Object.values(await files(b)).sort()).toEqual(
      [...own, ...names.map(() => LONG), ...rest].sort()
    )
    for (const path of names) expect(await b.text(path)).toBe(LONG)
    await quiet()
  }
)
